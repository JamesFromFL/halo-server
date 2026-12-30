"""Release maintenance with disposable, independently hashed payloads and fake units."""

import asyncio
import contextlib
import errno
import os
import time
from types import SimpleNamespace

import pytest
from test_release import make_release, writable_fixture_directories  # noqa: F401
from test_web_lifecycle import FakeUnits

from halo_server.configuration import ConfigurationStore, ServerConfiguration, ServerMode
from halo_server.private_json import PrivateJsonStore
from halo_server.release_activation import (
    ActivationError,
    PolicyStore,
    ReleaseActivator,
    ReleaseReference,
    SelectionStore,
)
from halo_server.release_service import UNIT_NAME


def build(units, tag, *, reader=19):
    root, digest = make_release(
        units.prefix,
        reader=reader,
        extra_files={
            "tag": tag.encode(),
            "python/site-packages/halo_server/web/__init__.py": b"",
            "python/site-packages/halo_server/web/server.py": b"",
        },
    )
    return ReleaseReference(root.name, digest)


def initial(root, reader=19):
    units = FakeUnits(root)
    state = units.paths.state_directory
    ConfigurationStore(units.paths.configuration_file).save(
        ServerConfiguration(mode=ServerMode.RING_ONLY)
    )
    PolicyStore(state).advance(reader)
    units.prefix.mkdir(mode=0o700, exist_ok=True)
    units.reference = build(units, "original", reader=reader)
    SelectionStore(units.prefix).activate(units.reference, expected_revision=0)
    return units


def operator(units, *, crash=None):
    service = units.controller()
    command = service.command
    op = ReleaseActivator(
        units.prefix, units.paths.state_directory, service, install=lambda _verified: None
    )

    async def start_checked(unit, *args):
        if unit == UNIT_NAME and args[0] == "start":
            units.reference = op.selection.load().active
            if units.reference == crash:
                units.rows[unit]["active"] = False
                raise ActivationError("synthetic candidate crash")
        return await command(unit, *args)

    service.command = start_checked
    return op


@pytest.mark.asyncio
@pytest.mark.parametrize("which", ["prefix", "state"])
async def test_no_space_refuses_before_draining_or_stopping(tmp_path, monkeypatch, which):
    units = initial(tmp_path)
    op = operator(units)
    candidate = build(units, "candidate")
    original = os.statvfs
    full = op.prefix if which == "prefix" else op.state_directory

    def usage(path):
        if path == full:
            return SimpleNamespace(f_bavail=0, f_frsize=4096, f_favail=0, f_files=1)
        return original(path)

    monkeypatch.setattr(os, "statvfs", usage)
    with pytest.raises(ActivationError) as caught:
        await op.activate(candidate, expected_revision=1)
    assert caught.value.code == "insufficient_space"
    assert not units.calls and op.selection.load().active == units.reference


@pytest.mark.asyncio
@pytest.mark.parametrize("persistent", [False, True])
@pytest.mark.parametrize("crash", [False, True])
@pytest.mark.parametrize("reader", [18, 19])
@pytest.mark.parametrize("after_replace", [False, True])
async def test_full_disk_at_every_upgrade_write_keeps_verified_daemon_running(
    tmp_path, monkeypatch, persistent, crash, reader, after_replace
):
    failures = []
    delays = []
    for cut in range(1, 24):
        units = initial(tmp_path / str(cut), reader=reader)
        old = units.reference
        recovery = build(units, "recovery") if reader < 19 else None
        candidate = build(units, "candidate")
        op = operator(units, crash=candidate if crash else None)
        writes = []
        original = PrivateJsonStore._write_locked

        def inject(store, directory, row, writes=writes, cut=cut, original=original):
            writes.append(getattr(row, "phase", store.path.name))
            if len(writes) == cut or (persistent and len(writes) > cut):
                if after_replace:
                    original(store, directory, row)
                    raise ActivationError(
                        "synthetic directory sync", possibly_saved=True
                    ) from OSError(errno.ENOSPC, "synthetic disk full")
                raise OSError(errno.ENOSPC, "synthetic disk full")
            return original(store, directory, row)

        with monkeypatch.context() as patch:
            patch.setattr(PrivateJsonStore, "_write_locked", inject)
            start = time.monotonic()
            with contextlib.suppress(ActivationError):
                await op.activate(candidate, expected_revision=1, recovery=recovery)
            delays.append(time.monotonic() - start)
        raised = reader < op.policy.load().minimum_reader
        if not (
            units.rows[UNIT_NAME]["active"]
            and op.selection.load().active == units.reference
            and (not raised or units.reference != old)
            and (not crash or units.reference == (recovery if raised else old))
        ):
            failures.append((cut, writes[cut - 1] if len(writes) >= cut else "normal"))
        assert not list(units.prefix.glob(".reserved-selection-*.tmp"))
        if len(writes) < cut:
            break
    assert 6 <= cut < 23
    print(f"{reader=} {crash=} {persistent=} cuts={cut - 1} max={max(delays):.3f}s")
    assert not failures


def installed(units):
    return {p.name for p in (units.prefix / "releases").iterdir()}


@pytest.mark.asyncio
async def test_repeated_healthy_upgrades_retain_three_and_rollback(tmp_path):
    units = initial(tmp_path)
    history = [units.reference]
    revision = 1
    for i in range(6):
        history.append(build(units, str(i)))
        result = await operator(units).activate(history[-1], expected_revision=revision)
        assert result.status == "active"
        assert installed(units) == {r.release_id for r in history[-3:]}
        rolled = await operator(units).rollback(expected_revision=result.selection.revision)
        assert rolled.status == "active" and rolled.selection.active == history[-2]
        resumed = await operator(units).rollback(expected_revision=rolled.selection.revision)
        assert resumed.selection.active == history[-1]
        revision = resumed.selection.revision


@pytest.mark.asyncio
async def test_spare_follows_install_order_with_reproducible_archive_timestamps(tmp_path):
    units = initial(tmp_path)
    old = units.reference
    a, b = build(units, "a"), build(units, "b")
    oldest, newest = sorted((a, b), key=lambda ref: ref.release_id, reverse=True)
    # tar preserves the same fixed mtime for every release. Simulate two
    # successive extractions where digest order would keep the wrong one.
    for ref in oldest, newest:
        manifest = units.prefix / "releases" / ref.release_id / "manifest.json"
        os.utime(manifest, (1793145600, 1793145600))
        await asyncio.sleep(0.02)
    candidate = build(units, "candidate")
    result = await operator(units).activate(candidate, expected_revision=1)
    assert result.status == "active"
    assert installed(units) == {candidate.release_id, old.release_id, newest.release_id}


@pytest.mark.asyncio
@pytest.mark.parametrize("reader", [18, 19])
async def test_no_space_for_reserved_selector_restores_original(tmp_path, monkeypatch, reader):
    units = initial(tmp_path, reader=reader)
    old = units.reference
    recovery = build(units, "recovery") if reader < 19 else None
    candidate = build(units, "candidate")
    op = operator(units)
    original = os.open

    def full(path, *args, **kwargs):
        if str(path).startswith(".reserved-selection-"):
            raise OSError(errno.ENOSPC, "synthetic allocation failure")
        return original(path, *args, **kwargs)

    monkeypatch.setattr(os, "open", full)
    with pytest.raises(ActivationError):
        await op.activate(candidate, expected_revision=1, recovery=recovery)
    assert units.rows[UNIT_NAME]["active"] and op.selection.load().active == old
    assert op.policy.load().minimum_reader == reader


@pytest.mark.asyncio
async def test_newest_compatible_spare_and_open_old_release_survive(tmp_path):
    units = initial(tmp_path)
    held = build(units, "held")
    excess = build(units, "excess")
    spare = build(units, "spare")
    obsolete = build(units, "obsolete", reader=18)
    new = build(units, "new")
    old = units.reference
    with (units.prefix / "releases" / held.release_id / "tag").open("rb"):
        result = await operator(units).activate(new, expected_revision=1)
    assert units.rows[UNIT_NAME]["active"] and result.status == "active"
    assert installed(units) == {r.release_id for r in (old, new, held, spare)}
    assert result.as_dict()["prune_warning"] == "release_in_use"
    assert not installed(units).intersection({obsolete.release_id, excess.release_id})


@pytest.mark.asyncio
async def test_prune_failure_cannot_roll_back_or_hide_healthy_release(tmp_path, monkeypatch):
    units = initial(tmp_path)
    excess = build(units, "excess")
    build(units, "spare")
    new = build(units, "new")
    original = os.rmdir

    def deny(name, *args, **kwargs):
        if name == excess.release_id:
            raise PermissionError("synthetic failure")
        return original(name, *args, **kwargs)

    monkeypatch.setattr(os, "rmdir", deny)
    result = await operator(units).activate(new, expected_revision=1)
    assert result.status == "active" and result.selection.active == new
    assert result.as_dict()["prune_warning"] == "prune_failed"
    assert units.rows[UNIT_NAME]["active"] and units.calls.count((UNIT_NAME, "stop")) == 1


@pytest.mark.asyncio
async def test_pending_reader_selector_never_prunes_any_release(tmp_path):
    from halo_server.release_activation import _ReaderTrial
    from halo_server.release_retention import prune_releases

    units = initial(tmp_path)
    legacy = build(units, "legacy", reader=18)
    recovery = build(units, "recovery")
    build(units, "extra")
    op = operator(units)
    op.selection.save(
        _ReaderTrial(
            revision=1, active=units.reference, previous=recovery, legacy=legacy, target_reader=19
        )
    )
    before = installed(units)
    warning = prune_releases(
        units.prefix, units.paths.state_directory, op.selection.load(), op.policy.load()
    )
    assert warning == "prune_pending" and installed(units) == before


@pytest.mark.asyncio
async def test_mapped_release_is_not_pruned_even_after_file_closes(tmp_path):
    import mmap

    units = initial(tmp_path)
    held = build(units, "mapped")
    build(units, "spare")
    new = build(units, "new")
    with (units.prefix / "releases" / held.release_id / "tag").open("rb") as stream:
        memory = mmap.mmap(stream.fileno(), 0, access=mmap.ACCESS_READ)
    try:
        result = await operator(units).activate(new, expected_revision=1)
        assert result.prune_warning == "release_in_use"
        assert held.release_id in installed(units)
    finally:
        memory.close()


@pytest.mark.asyncio
async def test_pruning_never_follows_links_or_deletes_nonrelease_data(tmp_path, monkeypatch):
    units = initial(tmp_path)
    invalid = build(units, "invalid")
    foreign = tmp_path / "elsewhere"
    foreign.mkdir()
    (foreign / "private").write_bytes(b"do not remove")
    bad = units.prefix / "releases" / invalid.release_id
    bad.chmod(0o755)
    (bad / "tag").unlink()
    (bad / "tag").symlink_to(foreign / "private")
    bad.chmod(0o555)
    (bad.parent / ("f" * 64)).symlink_to(foreign)
    obsolete = build(units, "obsolete")
    build(units, "spare")
    new = build(units, "new")
    listing = os.listdir

    def damaged_first(fd):
        return sorted(listing(fd), key=lambda name: name != invalid.release_id)

    monkeypatch.setattr(os, "listdir", damaged_first)
    result = await operator(units).activate(new, expected_revision=1)
    assert result.status == "active" and result.prune_warning
    assert (foreign / "private").read_bytes() == b"do not remove"
    assert (bad / "tag").is_symlink() and (bad.parent / ("f" * 64)).is_symlink()
    assert obsolete.release_id not in installed(units)
