"""Activation and retry across fresh operators, with disposable fake units only."""

import json
from dataclasses import replace

import pytest
from test_release_activation import C
from test_web_lifecycle import A, B, FakeUnits, release

from halo_server.configuration import ConfigurationStore, ServerConfiguration, ServerMode
from halo_server.release_activation import (
    READER_VERSION,
    ActivationConflict,
    ActivationError,
    PolicyStore,
    ReleaseActivator,
    SelectionStore,
)
from halo_server.release_guard import ReleaseGuard
from halo_server.release_modes import ManagedModeStore
from halo_server.release_operator import _run, parser
from halo_server.release_service import UNIT_NAME, WEB_UNIT_NAME
from halo_server.release_services import intent_store, startup_store


class Interrupted(BaseException):
    """Bypass ordinary exception recovery to simulate losing the operator."""


@pytest.fixture
def units(tmp_path):
    units = FakeUnits(tmp_path)
    ConfigurationStore(units.paths.configuration_file).save(
        ServerConfiguration(mode=ServerMode.RING_ONLY)
    )
    SelectionStore(units.prefix).activate(A, expected_revision=0)
    PolicyStore(units.paths.state_directory).advance(14)
    return units


def operator(units, *, web=True, reader=14):
    def verify(root, digest, floor):
        reference = next(r for r in (A, B, C) if root.name == r.release_id)
        assert digest == reference.manifest_sha256
        artifact = release(reference, web=web or reference == A)
        if reference in (B, C):
            artifact.reader_version = reader
        if artifact.reader_version < floor:
            raise ActivationError(code="reader_too_old")
        return artifact

    op = ReleaseActivator(
        units.prefix, units.paths.state_directory, units.controller(), verify=verify
    )
    save = op.selection.activate

    def select(*args, **kwargs):
        actual = save(*args, **kwargs)
        units.reference = actual.active
        return actual

    op.selection.activate = select
    return op


def mask(units):
    return tuple((row["active"], row["enabled"]) for row in units.rows.values())


async def interrupt_rollback(units, *, after_select, automatic=False):
    op = operator(units)
    if not automatic:
        assert (await op.activate(B, expected_revision=1)).status == "active"
        op = operator(units)
    select = op.selection.activate

    def interrupted(reference, **kwargs):
        if reference == B:
            return select(reference, **kwargs)
        assert reference == A
        if after_select:
            select(reference, **kwargs)
        raise Interrupted

    op.selection.activate = interrupted
    if automatic:

        async def unhealthy(_reference):
            return False

        op.service.healthy = unhealthy
    with pytest.raises(Interrupted):
        if automatic:
            await op.activate(B, expected_revision=1)
        else:
            await op.rollback(expected_revision=2)
    selected = op.selection.load()
    assert selected.active == (A if after_select else B)
    assert selected.revision == (3 if after_select else 2)
    assert op.service.intent.load().phase == "selecting"
    return selected


@pytest.mark.asyncio
@pytest.mark.parametrize("after_select", [False, True])
@pytest.mark.parametrize("resume", [False, True])
@pytest.mark.parametrize("automatic", [False, True])
async def test_interrupted_rollback_pins_original_target_across_selector_write(
    units, after_select, resume, automatic
):
    units.rows[UNIT_NAME]["enabled"] = False
    desired = mask(units)
    selected = await interrupt_rollback(units, after_select=after_select, automatic=automatic)
    retry = operator(units)
    current = selected.revision
    pending = retry.service.intent.load()
    assert pending.rollback_from.active == B and pending.rollback_from.previous == A
    assert pending.rollback_from.revision == 2
    calls = units.calls.copy()
    with pytest.raises(ActivationConflict):
        await retry.rollback(expected_revision=current - 1, resume=resume)
    assert units.calls == calls

    args = parser().parse_args(
        [
            "--prefix",
            str(units.prefix),
            "rollback",
            "--expected-revision",
            str(current),
            *(["--resume"] if resume else []),
        ]
    )
    result = await _run(args, units.paths, factory=lambda *a, **kw: retry, service=retry.service)
    assert result["status"] == "active"
    restored = retry.selection.load()
    assert restored.active == A and restored.previous == B and restored.revision == 3
    assert mask(units) == desired
    assert retry.service.intent.load().phase == "idle"
    assert "rollback_from" not in json.loads(retry.service.intent.path.read_text())

    # A lost success response must not make a resume a new rollback.
    calls = units.calls.copy()
    with pytest.raises(ActivationError) as error:
        await operator(units).rollback(expected_revision=3, resume=True)
    assert error.value.code == "no_rollback_pending" and units.calls == calls
    other = await operator(units).rollback(expected_revision=3)
    assert other.selection.active == B and other.selection.revision == 4


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["floor", "manifest", "revision"])
async def test_rollback_retry_rechecks_floor_and_both_selection_references(units, change):
    selected = await interrupt_rollback(units, after_select=True)
    retry = operator(units)
    calls = units.calls.copy()
    if change == "floor":
        retry.policy.advance(READER_VERSION)
    elif change == "manifest":
        # A different manifest for the same release ID is not the pinned pair.
        altered = replace(selected, previous=replace(B, manifest_sha256="3" * 64))
        retry.selection.path.write_text(json.dumps(altered.as_dict()))
    else:
        retry.selection.activate(B, expected_revision=selected.revision)
    actual = retry.selection.load()
    with pytest.raises(ActivationError) as error:
        await retry.rollback(expected_revision=actual.revision, resume=True)
    assert error.value.code == ("reader_too_old" if change == "floor" else "conflict")
    assert retry.selection.load() == actual and units.calls == calls
    assert retry.service.intent.load().phase == "selecting"


@pytest.mark.asyncio
async def test_legacy_pending_mask_requires_explicit_activation_and_survives_upgrade(units):
    await interrupt_rollback(units, after_select=True)
    retry = operator(units)
    saved = retry.service.intent
    saved.save(replace(saved.load(), version=1, rollback_from=None))
    calls = units.calls.copy()
    for resume in [True, False]:
        with pytest.raises(ActivationError) as error:
            await retry.rollback(expected_revision=3, resume=resume)
        assert error.value.code == "explicit_activation_required" and units.calls == calls
    result = await retry.activate(A, expected_revision=3)
    assert result.selection.active == A and mask(units) == ((True, True), (True, True))
    assert saved.load().phase == "idle"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "point,phase",
    [
        ("drain", "stopping"),
        ("web-stop", "stopping"),
        ("daemon-stop", "stopping"),
        ("guard", "stopped"),
        ("before-select", "selecting"),
        ("policy", "selecting"),
        ("selector", "selecting"),
        ("daemon-start", "starting"),
        ("web-start", "starting"),
        ("health", "checking"),
    ],
)
async def test_interruption_retries_the_original_masks_at_each_phase(units, point, phase):
    units.rows[UNIT_NAME]["enabled"] = False
    desired = mask(units)
    op = operator(units)
    service = op.service

    def interrupt(name):
        if point == name:
            raise Interrupted

    async def command(unit, *args):
        result = await units.command(unit, *args)
        interrupt(("daemon-" if unit == UNIT_NAME else "web-") + args[0])
        return result

    def after(target, name, point):
        original = getattr(target, name)

        def call(*args, **kwargs):
            result = original(*args, **kwargs)
            interrupt(point)
            return result

        setattr(target, name, call)

    async def drain(method):
        assert method == "drain"
        interrupt("drain")
        return {"drained": True}

    guard = op.guard

    def acquire():
        interrupt("guard")
        return guard()

    phase_change = service._phase

    async def record(value):
        await phase_change(value)
        if value == "selecting":
            interrupt("before-select")
        elif value == "checking":
            interrupt("health")

    op.guard = acquire
    service.command = command
    service.web_client.request = drain
    service._phase = record
    after(op.policy, "advance", "policy")
    after(op.selection, "activate", "selector")
    with pytest.raises(Interrupted):
        await op.activate(B, expected_revision=1)
    pending = intent_store(units.paths.state_directory).load()
    assert pending.phase == phase
    assert pending.daemon_active and not pending.daemon_enabled
    assert pending.web_active and pending.web_enabled
    # A new controller must never infer intent from the partially stopped pair.
    retry = operator(units)
    result = await retry.activate(B, expected_revision=retry.selection.load().revision)
    assert result.status == "active" and result.selection.active == B
    assert mask(units) == desired
    assert retry.service.intent.load().phase == "idle"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "daemon,web",
    [
        ((True, False), (False, True)),
        ((False, True), (True, False)),
        ((False, False), (False, True)),
    ],
)
async def test_intentionally_inactive_units_and_enablement_survive_reconstruction(
    units, daemon, web
):
    for unit, (active, enabled) in ((UNIT_NAME, daemon), (WEB_UNIT_NAME, web)):
        units.rows[unit].update(active=active, enabled=enabled)
    old = units.controller()
    await old.configure(release())
    await old.stop()
    for row in units.rows.values():
        row["enabled"] = not row["enabled"]
    retry = units.controller()
    await retry.configure(release())
    await retry.stop()
    await retry.before_select(release())
    await retry.start(A)
    assert await retry.healthy(A)
    assert mask(units) == ((daemon[0] or daemon[1], daemon[1]), web)
    assert retry.intent.load().phase == "idle"
    assert await retry.healthy(A)


@pytest.mark.asyncio
@pytest.mark.parametrize("point", ["prepare", "policy", "selector", "after-replace"])
async def test_post_stop_errors_restore_the_verified_selector_and_preserve_error(
    units, point, monkeypatch
):
    op = operator(units, web=False)
    save = op.selection.activate

    def failed(*args, **kwargs):
        if point == "after-replace":
            save(*args, **kwargs)
        raise ActivationError("injected", code="fixture", possibly_saved=point == "after-replace")

    if point == "prepare":
        monkeypatch.setattr(ManagedModeStore, "prepare", failed)
    elif point == "policy":
        op.policy.advance = failed
    else:
        op.selection.activate = failed
    with pytest.raises(ActivationError) as raised:
        await op.activate(B, expected_revision=1)
    assert raised.value.code == "fixture"
    replaced = point == "after-replace"
    assert raised.value.possibly_saved == replaced
    assert op.selection.load().active == (B if replaced else A)
    assert mask(units) == ((True, True), (not replaced, not replaced))
    assert startup_store(units.paths.state_directory).load().suppressed == replaced
    assert op.service.intent.load().phase == "idle"


@pytest.mark.asyncio
async def test_failed_reader_handoff_restores_original_before_compatible_retry(units):
    op = operator(units, reader=READER_VERSION)

    def failed(*args, **kwargs):
        raise ActivationError("injected selector failure", code="fixture")

    op.selection.save = failed
    with pytest.raises(ActivationError) as raised:
        await op.activate(B, expected_revision=1, recovery=C)
    assert raised.value.code == "fixture"
    assert op.policy.load().minimum_reader == 14
    assert op.selection.load().active == A
    assert op.service.intent.load().phase == "idle"
    assert mask(units) == ((True, True), (True, True))
    retry = operator(units, reader=READER_VERSION)
    start = retry.service.start

    async def launch(reference):
        units.reference = retry.selection.load().active
        assert reference == units.reference
        await start(reference)

    retry.service.start = launch
    result = await retry.activate(B, expected_revision=1, recovery=C)
    assert result.status == "active" and result.selection.previous == C
    assert retry.policy.load().minimum_reader == READER_VERSION
    assert mask(units) == ((True, True), (True, True))
    assert retry.service.intent.load().phase == "idle"


@pytest.mark.asyncio
async def test_failed_intent_persistence_prevents_drain_or_stop(units):
    op = operator(units)

    def failed(*args, **kwargs):
        raise ActivationError("storage unavailable")

    op.service.intent.save = failed
    with pytest.raises(ActivationError, match="storage unavailable"):
        await op.activate(B, expected_revision=1)
    assert not units.calls and mask(units) == ((True, True), (True, True))
    assert op.selection.load().active == A


@pytest.mark.asyncio
async def test_immediate_post_stop_storage_fault_restores_original_units_before_retry(units):
    op = operator(units)
    save = op.service.intent.save

    def failed(snapshot):
        if snapshot.phase == "stopped":
            raise ActivationError("storage unavailable")
        return save(snapshot)

    op.service.intent.save = failed
    with pytest.raises(ActivationError) as failure:
        await op.activate(B, expected_revision=1)
    assert failure.value.code == "activation_pending"
    assert op.service.intent.load().phase == "idle"
    assert mask(units) == ((True, True), (True, True))
    assert op.selection.load().active == A
    retry = operator(units)
    assert (await retry.activate(B, expected_revision=1)).status == "active"
    assert mask(units) == ((True, True), (True, True))


@pytest.mark.asyncio
async def test_daemon_exit_while_waiting_for_web_health_never_commits_intent(units):
    controller = units.controller()
    await controller.configure(release())
    await controller.stop()
    await controller.before_select(release())
    await controller.start(A)
    status = controller.web_client.status

    async def web_status():
        units.rows[UNIT_NAME]["active"] = False
        return await status()

    controller.web_client.status = web_status
    assert not await controller.healthy(A)
    assert controller.intent.load().phase == "checking"


@pytest.mark.asyncio
async def test_failed_health_retains_intent_until_successful_rollback(units):
    op = operator(units)
    poll = op.service._poll

    async def unhealthy(client, reference, predicate):
        if (
            reference == B
            and client is op.service.client
            and op.service.intent.load().phase == "checking"
        ):
            assert op.service.intent.load().phase == "checking"
            return False
        return await poll(client, reference, predicate)

    op.service._poll = unhealthy
    result = await op.activate(B, expected_revision=1)
    assert result.status == "rolled_back" and result.selection.active == A
    assert mask(units) == ((True, True), (True, True))
    assert op.service.intent.load().phase == "idle"


@pytest.mark.asyncio
async def test_completion_write_failure_does_not_stop_a_verified_healthy_pair(units):
    op = operator(units)
    save = op.service.intent.save

    def fail_completion(snapshot):
        if snapshot.phase == "idle":
            raise ActivationError("storage unavailable")
        return save(snapshot)

    op.service.intent.save = fail_completion
    with pytest.raises(ActivationError) as raised:
        await op.activate(B, expected_revision=1)
    assert raised.value.code == "intent_completion_failed"
    assert op.service.intent.load().phase == "checking"
    assert mask(units) == ((True, True), (True, True))
    assert op.selection.load().active == B
    assert units.calls.count((UNIT_NAME, "stop")) == 1


@pytest.mark.asyncio
async def test_uninstall_cancels_pending_startup_intent(units):
    first = units.controller()
    await first.configure(release())
    await first.stop()
    assert first.intent.load().phase == "stopped"
    uninstall = operator(units)
    assert (await uninstall.uninstall(expected_revision=1))["status"] == "uninstalled"
    assert mask(units) == ((False, False), (False, False))
    assert uninstall.service.intent.load().phase == "idle"


@pytest.mark.asyncio
@pytest.mark.parametrize("uninstall", [False, True])
@pytest.mark.parametrize("late", [False, True], ids=["client-open", "racing-client"])
async def test_busy_client_leaves_original_services_running(units, uninstall, late):
    op = operator(units)
    original_stop = op.service.stop
    state = units.paths.state_directory
    before = op.selection.load(), op.policy.load(), mask(units)
    client = None

    async def stop():
        nonlocal client
        await original_stop()
        if late:
            client = ReleaseGuard.acquire(state, create=True)

    op.service.stop = stop
    try:
        if not late:
            client = ReleaseGuard.acquire(state, create=True)
        with pytest.raises(ActivationError, match="client") as caught:
            if uninstall:
                await op.uninstall(expected_revision=1)
            else:
                await op.activate(B, expected_revision=1)
        assert caught.value.code == "busy"
        assert (op.selection.load(), op.policy.load(), mask(units)) == before
        assert op.service.intent.load().phase == "idle"
        if late:
            assert (UNIT_NAME, "stop") in units.calls
            assert (UNIT_NAME, "start") in units.calls
        else:
            assert units.calls == []
    finally:
        if client:
            client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("point", ["disable", "remove"])
async def test_failed_uninstall_restores_both_units(units, point):
    op = operator(units)
    before = op.selection.load(), op.policy.load(), mask(units)
    original_disable = op.service.disable

    async def disable():
        await original_disable()
        if point == "disable":
            raise ActivationError("failed disable", code="fixture")

    def remove(**_):
        raise ActivationError("failed removal", code="fixture")

    op.service.disable = disable
    op.selection.remove = remove
    with pytest.raises(ActivationError) as caught:
        await op.uninstall(expected_revision=1)
    assert caught.value.code == "fixture"
    assert (op.selection.load(), op.policy.load(), mask(units)) == before
    assert op.service.intent.load().phase == "idle"


@pytest.mark.asyncio
@pytest.mark.parametrize("enabled", [False, True])
async def test_activation_reports_daemon_startup_intent(units, enabled):
    units.rows[UNIT_NAME].update(active=False, enabled=enabled)
    units.rows[WEB_UNIT_NAME].update(active=False, enabled=False)
    op = operator(units)
    result = await op.activate(B, expected_revision=1)
    assert result.selection.active == B
    assert result.status == ("active" if enabled else "selected_not_running")
    assert result.code == ("ok" if enabled else "daemon_inactive")
    assert mask(units) == ((enabled, enabled), (False, False))
    assert ((UNIT_NAME, "start") in units.calls) == enabled
    assert op.service.intent.load().phase == "idle"
