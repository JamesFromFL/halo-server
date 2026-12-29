"""Activation and retry across fresh operators, with disposable fake units only."""

import pytest
from test_web_lifecycle import A, B, FakeUnits, release

from halo_server.configuration import ConfigurationStore, ServerConfiguration, ServerMode
from halo_server.release_activation import (
    READER_VERSION,
    ActivationError,
    PolicyStore,
    ReleaseActivator,
    SelectionStore,
)
from halo_server.release_modes import ManagedModeStore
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
        reference = A if root.name == A.release_id else B
        assert digest == reference.manifest_sha256
        artifact = release(reference, web=web or reference == A)
        if reference == B:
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
    assert mask(units) == (daemon, web)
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
async def test_new_floor_forbids_old_service_recovery_and_later_compatible_retry_works(units):
    op = operator(units, reader=READER_VERSION)

    def failed(*args, **kwargs):
        raise ActivationError("injected")

    op.selection.activate = failed
    with pytest.raises(ActivationError) as raised:
        await op.activate(B, expected_revision=1)
    assert raised.value.code == "rollback_incompatible"
    assert op.policy.load().minimum_reader == READER_VERSION
    assert op.selection.load().active == A
    assert op.service.intent.load().phase == "selecting"
    assert all(action != "start" for _, action in units.calls)
    retry = operator(units, reader=READER_VERSION)
    assert (await retry.activate(B, expected_revision=1)).status == "active"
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
async def test_immediate_post_stop_storage_fault_keeps_original_intent_for_retry(units):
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
    assert op.service.intent.load().phase == "stopping"
    assert mask(units) == ((False, True), (False, True))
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
        if reference == B and client is op.service.web_client:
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
