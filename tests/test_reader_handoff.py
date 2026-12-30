"""Power loss and failed reader transitions on disposable verified artifacts."""

import json
import os

import pytest
from test_release import make_release, writable_fixture_directories  # noqa: F401
from test_web_lifecycle import FakeUnits

from halo_server.configuration import ConfigurationStore, ServerConfiguration, ServerMode
from halo_server.private_json import PrivateJsonStore
from halo_server.release import ReleaseError, selected_release
from halo_server.release_activation import (
    ActivationError,
    PolicyStore,
    ReleaseActivator,
    ReleaseReference,
    SelectionStore,
)
from halo_server.release_guard import ReleaseGuard
from halo_server.release_operator import main
from halo_server.release_service import UNIT_NAME, WEB_UNIT_NAME


class PowerCut(BaseException):
    """Simulate loss of the operator without running ordinary exception recovery."""


@pytest.fixture
def transition(tmp_path):
    return make_transition(tmp_path)


def make_transition(tmp_path):
    units = FakeUnits(tmp_path)
    for row in units.rows.values():
        row.update(active=True, enabled=True)
    state = units.paths.state_directory
    ConfigurationStore(units.paths.configuration_file).save(
        ServerConfiguration(mode=ServerMode.RING_ONLY)
    )
    PolicyStore(state).advance(18)
    units.prefix.mkdir(mode=0o700, exist_ok=True)

    def build(tag, reader):
        path, digest = make_release(
            units.prefix,
            reader=reader,
            extra_files={
                "tag": tag.encode(),
                "python/site-packages/halo_server/web/__init__.py": b"",
                "python/site-packages/halo_server/web/server.py": b"",
            },
        )
        return ReleaseReference(path.name, digest)

    old, target, rescue = build("old", 18), build("target", 19), build("recovery", 19)
    SelectionStore(units.prefix).activate(old, expected_revision=0)
    units.reference = old
    return units, old, target, rescue


def operator(units, *, fail=None):
    service = units.controller()
    start = service.start
    state = units.paths.state_directory

    async def check(reference):
        boot = selected_release(units.prefix, state)
        assert boot.release_id == reference.release_id
        assert boot.reader_version >= PolicyStore(state).load().minimum_reader
        units.reference = reference
        if reference == fail:
            # The candidate can publish new durable state before failing health.
            assert PolicyStore(state).load().minimum_reader == 19
            (state / "revocation").write_text("revoked")
            raise ActivationError("crashed before health")
        await start(reference)

    service.start = check
    return ReleaseActivator(units.prefix, state, service, install=lambda _release: None)


@pytest.mark.asyncio
async def test_reader_raise_without_verified_recovery_leaves_old_daemon_running(transition):
    units, old, target, _ = transition
    op = operator(units, fail=target)
    with pytest.raises(ActivationError) as err:
        await op.activate(target, expected_revision=1)
    assert err.value.code == "recovery_required"
    assert not units.calls
    assert units.reference == old and units.rows[UNIT_NAME]["active"]
    assert op.policy.load().minimum_reader == 18 and op.selection.load().active == old


@pytest.mark.asyncio
@pytest.mark.parametrize("bad", ["same", "old", "digest"])
async def test_reject_invalid_recovery_before_stop(transition, bad):
    units, old, target, rescue = transition
    recovery = {
        "same": target,
        "old": old,
        "digest": ReleaseReference(rescue.release_id, "f" * 64),
    }[bad]
    with pytest.raises(ActivationError):
        await operator(units).activate(target, expected_revision=1, recovery=recovery)
    assert not units.calls
    assert PolicyStore(units.paths.state_directory).load().minimum_reader == 18


@pytest.mark.asyncio
async def test_early_write_then_crash_runs_verified_recovery_and_preserves_revocation(transition):
    units, old, target, rescue = transition
    op = operator(units, fail=target)
    result = await op.activate(target, expected_revision=1, recovery=rescue)
    assert result.status == "rolled_back" and result.selection.active == rescue
    assert units.reference == rescue and units.rows[UNIT_NAME]["active"]
    assert result.policy.minimum_reader == 19
    with pytest.raises(ActivationError) as err:
        await operator(units).activate(old, expected_revision=result.selection.revision)
    assert err.value.code == "reader_too_old"
    assert (units.paths.state_directory / "revocation").read_text() == "revoked"


@pytest.mark.asyncio
@pytest.mark.parametrize("crash", [True, False])
async def test_power_cut_at_every_durable_reader_transition_write(tmp_path, monkeypatch, crash):
    completed = False
    written = []
    for cut in range(1, 24):
        units, old, target, rescue = make_transition(tmp_path / str(cut))
        op = operator(units, fail=target if crash else None)
        state = units.paths.state_directory
        writes = []
        original = PrivateJsonStore._write_locked

        def after_write(store, directory, snapshot, original=original, writes=writes, cut=cut):
            original(store, directory, snapshot)
            writes.append(store.path.name)
            if len(writes) == cut:
                raise PowerCut

        with monkeypatch.context() as patch:
            patch.setattr(PrivateJsonStore, "_write_locked", after_write)
            try:
                result = await op.activate(target, expected_revision=1, recovery=rescue)
            except PowerCut:
                written.append(writes[-1])
            else:
                assert result.selection.active == (rescue if crash else target)
                assert result.status == ("rolled_back" if crash else "active")
                assert written == writes
                completed = True
                break
        # The durable selector and floor alone determine the next boot.
        boot = selected_release(units.prefix, state)
        floor = PolicyStore(state).load().minimum_reader
        assert boot.reader_version == floor
        if floor == 18:
            assert boot.release_id == old.release_id
        elif crash or writes[-1] != "selection.json" or writes.count("selection.json") < 2:
            assert boot.release_id == rescue.release_id
        else:
            assert boot.release_id == target.release_id
        retry = operator(units)
        sel = retry.selection.load()
        assert sel.active.release_id == boot.release_id
        if (state / "revocation").exists():
            assert floor == 19 and (state / "revocation").read_text() == "revoked"
        if retry.service.intent.load().rollback_from is not None:
            resumed = await retry.rollback(expected_revision=sel.revision, resume=True)
            assert resumed.selection.active == rescue
        else:
            assert (
                await retry.activate(sel.active, expected_revision=sel.revision)
            ).status == "active"
        assert units.rows[UNIT_NAME]["active"] and units.rows[WEB_UNIT_NAME]["active"]
    assert completed and "release-policy.json" in written and written.count("selection.json") >= 2


def test_preflight_checks_distinct_new_reader_recovery(transition, capsys):
    units, _, target, rescue = transition
    args = [
        "--prefix",
        str(units.prefix),
        "--state-directory",
        str(units.paths.state_directory),
        "preflight",
        "--release-id",
        target.release_id,
        "--manifest-sha256",
        target.manifest_sha256,
    ]
    assert main(args) == 1
    assert json.loads(capsys.readouterr().out)["reader_recovery_required"]
    assert (
        main(
            [
                *args,
                "--recovery-release-id",
                rescue.release_id,
                "--recovery-manifest-sha256",
                rescue.manifest_sha256,
            ]
        )
        == 0
    )
    assert json.loads(capsys.readouterr().out)["reader_recovery"]["compatible"]
    assert not units.calls


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["intent", "commit", "commit_uncertain"])
async def test_final_reader_commit_keeps_running_and_boot_identity_consistent(transition, failure):
    units, _, target, rescue = transition
    op = operator(units)
    commit = op.selection.save
    intent = op.service.intent.save

    def fail_commit(snapshot):
        if not hasattr(snapshot, "target_reader") and failure != "intent":
            if failure == "commit_uncertain":
                commit(snapshot)
            raise ActivationError("cannot finalize", possibly_saved=failure == "commit_uncertain")
        return commit(snapshot)

    def fail_intent(snapshot):
        if snapshot.phase == "idle" and failure == "intent":
            raise ActivationError("completion uncertain")
        return intent(snapshot)

    op.service.intent.save = fail_intent
    op.selection.save = fail_commit
    if failure == "commit":
        result = await op.activate(target, expected_revision=1, recovery=rescue)
        assert result.status == "rolled_back" and result.selection.active == rescue
    else:
        with pytest.raises(ActivationError) as caught:
            await op.activate(target, expected_revision=1, recovery=rescue)
        if failure == "intent":
            assert caught.value.code == "intent_completion_failed"
        else:
            assert caught.value.possibly_saved
        assert units.reference == target
    assert units.rows[UNIT_NAME]["active"]
    assert (
        selected_release(units.prefix, units.paths.state_directory).release_id
        == units.reference.release_id
    )
    assert op.selection.load().active == units.reference


@pytest.mark.asyncio
async def test_client_during_failed_trial_does_not_strand_recovery(transition):
    units, _, target, rescue = transition
    op = operator(units, fail=target)
    start = op.service.start
    client = None

    async def open_on_trial(reference):
        nonlocal client
        if reference == target:
            client = ReleaseGuard.acquire(units.paths.state_directory, nonblocking=True)
        await start(reference)

    op.service.start = open_on_trial
    try:
        with pytest.raises(ActivationError) as caught:
            await op.activate(target, expected_revision=1, recovery=rescue)
        assert caught.value.code == "busy"
        assert op.selection.load().active == rescue
        assert units.reference == rescue and all(row["active"] for row in units.rows.values())
    finally:
        if client is not None:
            client.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("replaced", [False, True])
async def test_recovery_selector_write_error_still_restores_compatible_daemon(transition, replaced):
    units, _, target, rescue = transition
    op = operator(units, fail=target)
    swap = op.selection.activate

    def fail(reference, **kwargs):
        assert reference == rescue
        if replaced:
            swap(reference, **kwargs)
        raise ActivationError("storage fault", code="fixture", possibly_saved=replaced)

    op.selection.activate = fail
    with pytest.raises(ActivationError) as caught:
        await op.activate(target, expected_revision=1, recovery=rescue)
    assert caught.value.code == "fixture" and caught.value.possibly_saved == replaced
    assert op.selection.load().active == rescue
    assert units.reference == rescue and all(row["active"] for row in units.rows.values())
    assert op.service.intent.load().phase == "idle"


@pytest.mark.asyncio
async def test_interrupted_floor_replace_requires_directory_sync_before_recovery(
    transition, monkeypatch
):
    units, _, target, rescue = transition
    op = operator(units)
    state = units.paths.state_directory
    sync = os.fsync
    directory = state.stat()

    def cut(fd):
        if (
            os.path.samestat(directory, os.fstat(fd))
            and json.loads(op.policy.path.read_text())["minimum_reader"] == 19
        ):
            raise PowerCut
        sync(fd)

    def storage_error(fd):
        if os.path.samestat(directory, os.fstat(fd)):
            raise OSError("directory sync unavailable")
        sync(fd)

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", cut)
        with pytest.raises(PowerCut):
            await op.activate(target, expected_revision=1, recovery=rescue)
        patch.setattr(os, "fsync", storage_error)
        with pytest.raises(ReleaseError):
            selected_release(units.prefix, state)
        with pytest.raises(ActivationError):
            op.selection.load()
    assert selected_release(units.prefix, state).release_id == rescue.release_id
    assert op.selection.load().active == rescue
