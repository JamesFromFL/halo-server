"""Offline release probes with private synthetic host libraries and disposable service state."""

import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
from test_release import (
    _preflight,
    _with_previous,
    make_release,
    native_files,
    selection,
    writable_fixture_directories,  # noqa: F401
)
from test_release_distribution import builder

from halo_server import release, release_launcher
from halo_server.release import ReleaseError, verify_release
from halo_server.release_modes import ManagedModeStore


def managed_files():
    """Use the production bootstrap, operator, locks and verifier. No real unit or device IO."""
    source = Path(__file__).parents[1] / "src/halo_server"
    files = {
        f"python/site-packages/halo_server/{path.relative_to(source)}": path.read_bytes()
        for path in (
            *source.glob("release*.py"),
            *(
                source / name
                for name in (
                    "__init__.py",
                    "paths.py",
                    "private_json.py",
                    "configuration.py",
                    "media/__init__.py",
                    "media/leases.py",
                    "media/manager.py",
                )
            ),
        )
    }
    files.update(
        {
            "bootstrap.py": builder.BOOTSTRAP.encode(),
            "python/site-packages/halo_server/cli.py": b"""
import os
def main(args):
    assert args[0] == "daemon"
    print(os.environ["HALO_RELEASE_ID"])
    return 0
""",
            "python/site-packages/halo_server/tui/client.py": b"""
class AdminClientError(RuntimeError): pass
class AdminClient:
    def __init__(self, *args): pass
""",
            "python/site-packages/halo_server/release_services.py": b"""
class ManagedServicesController:
    def __init__(self, *args, **kwargs): pass
    async def stop(self): self.running = None
    async def start(self, reference): self.running = reference
    async def healthy(self, reference): return self.running == reference
""",
        }
    )
    return files | native_files()


def test_host_library_refresh_supports_daemon_preflight_and_rollback(tmp_path):
    prefix, state = tmp_path / "prefix", tmp_path / "state"
    external = tmp_path / "host library"
    external.write_bytes(b"original")
    external.chmod(0o600)
    files = managed_files()
    active = make_release(prefix, reader=19, external_files=(external,), extra_files=files)
    previous = make_release(
        prefix, reader=19, external_files=(external,), extra_files=files | {"prior": b"prior"}
    )
    prefix.chmod(0o700)
    selection(prefix, *active, state, floor=19)
    _with_previous(prefix, previous)
    ManagedModeStore(state / "configuration.json").prepare("homekit")
    release_launcher.install_launchers(prefix, interpreter=Path(sys.executable))

    def command(name, *args):
        return subprocess.run(
            [str(prefix / "bin" / name), "--state-directory", str(state), *args],
            cwd="/",
            env={"PATH": "", "HOME": str(tmp_path)},
            capture_output=True,
            text=True,
            timeout=15,
        )

    before = command("halo-server", "daemon")
    assert before.returncode == 0 and before.stdout.strip() == active[0].name, before.stderr
    assert not before.stderr
    external.write_bytes(b"patched")
    daemon = command("halo-server", "daemon")
    preflight = command("halo-release", "preflight")
    rollback = command("halo-release", "rollback", "--expected-revision", "1")
    for result in (daemon, preflight, rollback):
        assert result.returncode == 0, result.stderr
        assert str(external) in result.stderr
    assert daemon.stdout.strip() == active[0].name
    assert json.loads(preflight.stdout)["recovery"] == ["previous"]
    assert json.loads(rollback.stdout)["selection"]["active"]["release_id"] == previous[0].name
    assert command("halo-server", "daemon").stdout.strip() == previous[0].name
    assert not list(prefix.rglob("__pycache__"))


def test_interpreter_patch_executes_probe_and_keeps_abi_and_file_checks(tmp_path, caplog):
    root, digest = make_release(tmp_path, extra_files=native_files(), interpreter_sha256="1" * 64)
    assert verify_release(root, digest).root == root
    assert os.path.realpath(sys.executable) in caplog.text
    payload = root / "python/site-packages/numpy.py"
    payload.chmod(0o644)
    payload.write_bytes(b"#changed\n")
    payload.chmod(0o444)
    with pytest.raises(ReleaseError, match="file_mismatch"):
        verify_release(root, digest)


def test_libc_version_change_runs_probe_but_other_abi_changes_fail(tmp_path, monkeypatch, caplog):
    original = release.host_qualification()
    root, digest = make_release(tmp_path, extra_files=native_files())
    monkeypatch.setattr(
        release, "host_qualification", lambda: original | {"libc": [original["libc"][0], "2.99"]}
    )
    assert verify_release(root, digest).root == root
    assert "libc" in caplog.text
    monkeypatch.setattr(release, "host_qualification", lambda: original | {"python_abi": "other"})
    with pytest.raises(ReleaseError, match="host_mismatch"):
        verify_release(root, digest)


@pytest.mark.parametrize("broken", ["av", "aiortc", "pylibsrtp"])
def test_changed_host_with_broken_native_dependencies_fails_closed(tmp_path, broken):
    lib = tmp_path / "libfoo"
    lib.write_bytes(b"old")
    lib.chmod(0o600)
    files = native_files()
    if broken == "av":
        files["python/site-packages/av.py"] = files["python/site-packages/av.py"].replace(
            b"is_encoder=True", b"is_encoder=False"
        )
    else:
        files[f"python/site-packages/{broken}.py"] = b'raise ImportError("fixture")\n'
    root, digest = make_release(tmp_path, extra_files=files, external_files=(lib,))
    lib.write_bytes(b"new")
    with pytest.raises(ReleaseError, match="host_probe_failed"):
        verify_release(root, digest)


def test_changed_host_does_not_relax_unsafe_host_file_permissions(tmp_path):
    lib = tmp_path / "libfoo"
    lib.write_bytes(b"old")
    root, digest = make_release(tmp_path, extra_files=native_files(), external_files=(lib,))
    lib.write_bytes(b"new")
    lib.chmod(0o666)
    with pytest.raises(ReleaseError, match="unsafe_file"):
        verify_release(root, digest)


def legacy_launcher(tmp_path, monkeypatch):
    prefix = tmp_path / "prefix"
    prefix.mkdir(mode=0o700)
    source = Path(release_launcher.__file__).parent
    legacy = tmp_path / "legacy"
    legacy.mkdir()
    old = (source / "release.py").read_bytes() + b"\n# prior stable runtime\n"
    (legacy / "release.py").write_bytes(old)
    (legacy / "release_guard.py").write_bytes((source / "release_guard.py").read_bytes())
    with monkeypatch.context() as patch:
        patch.setattr(release_launcher, "__file__", str(legacy / "release_launcher.py"))
        release_launcher.install_launchers(prefix, interpreter=Path(sys.executable))
    monkeypatch.setattr(
        release_launcher, "LEGACY_RUNTIME_DIGESTS", {hashlib.sha256(old).hexdigest()}
    )
    return prefix, old


def test_verified_legacy_launcher_upgrade_and_retry(tmp_path, monkeypatch):
    prefix, old = legacy_launcher(tmp_path, monkeypatch)
    interpreter = Path(sys.executable).resolve()
    verifier = prefix / "libexec/halo_release_runtime.py"
    assert verifier.read_bytes() == old
    with monkeypatch.context() as patch:

        def fail(*args):
            raise OSError("interrupted")

        patch.setattr(release_launcher, "_exchange_libexec", fail)
        with pytest.raises(OSError, match="interrupted"):
            release_launcher.upgrade_launchers(prefix, interpreter=interpreter)
    assert verifier.read_bytes() == old
    release_launcher.verify_installed_launchers(prefix, interpreter=interpreter)
    release_launcher.upgrade_launchers(prefix, interpreter=interpreter)
    assert verifier.read_bytes() == Path(release.__file__).read_bytes()
    release_launcher.verify_installed_launchers(prefix, interpreter=interpreter)
    inode = verifier.stat().st_ino
    release_launcher.upgrade_launchers(prefix, interpreter=interpreter)
    assert verifier.stat().st_ino == inode
    assert {p.name for p in prefix.iterdir()} == {"bin", "libexec"}


def test_launcher_upgrade_refuses_modified_or_unrecognized_runtime(tmp_path, monkeypatch):
    prefix, old = legacy_launcher(tmp_path, monkeypatch)
    interpreter = Path(sys.executable).resolve()
    verifier = prefix / "libexec/halo_release_runtime.py"
    with monkeypatch.context() as patch:
        patch.setattr(release_launcher, "LEGACY_RUNTIME_DIGESTS", set())
        with pytest.raises(ReleaseError):
            release_launcher.upgrade_launchers(prefix, interpreter=interpreter)
    assert verifier.read_bytes() == old
    verifier.chmod(0o644)
    verifier.write_bytes(b"foreign")
    verifier.chmod(0o444)
    with pytest.raises(ReleaseError):
        release_launcher.upgrade_launchers(prefix, interpreter=interpreter)
    assert verifier.read_bytes() == b"foreign"


def test_preflight_does_not_promise_legacy_rollback_after_host_update(
    tmp_path, monkeypatch, capsys
):
    prefix, state = tmp_path / "prefix", tmp_path / "state"
    external = tmp_path / "host-library"
    external.write_bytes(b"before")
    external.chmod(0o600)
    strict_runtime = b"# legacy release verifies host hashes during bootstrap"
    monkeypatch.setattr(
        release, "LEGACY_RUNTIME_DIGESTS", {hashlib.sha256(strict_runtime).hexdigest()}
    )
    active = make_release(prefix, external_files=(external,), extra_files=native_files())
    previous = make_release(
        prefix,
        external_files=(external,),
        extra_files=native_files()
        | {"python/site-packages/halo_server/release.py": strict_runtime},
    )
    selection(prefix, *active, state)
    _with_previous(prefix, previous)
    assert _preflight(prefix, state, capsys, ready=True)["previous"]["compatible"]
    external.write_bytes(b"after")
    report = _preflight(prefix, state, capsys)
    assert report["active"]["compatible"] and not report["recovery"]
    assert report["previous"]["code"] == "legacy_host_file_mismatch"


def test_power_failure_after_launcher_exchange_preserves_both_generations(tmp_path, monkeypatch):
    prefix, old = legacy_launcher(tmp_path, monkeypatch)
    interpreter = Path(sys.executable).resolve()
    exchange = release_launcher._exchange_libexec
    fsync = os.fsync
    swapped = False

    def observe(directory, staged):
        nonlocal swapped
        exchange(directory, staged)
        swapped = True

    def fail_after_exchange(fd):
        if swapped:
            raise OSError("commit uncertain")
        return fsync(fd)

    with monkeypatch.context() as patch:
        patch.setattr(release_launcher, "_exchange_libexec", observe)
        patch.setattr(os, "fsync", fail_after_exchange)
        with pytest.raises(OSError, match="commit uncertain"):
            release_launcher.upgrade_launchers(prefix, interpreter=interpreter)
    release_launcher.verify_installed_launchers(prefix, interpreter=interpreter)
    (old_dir,) = prefix.glob(".libexec-*")
    assert (old_dir / "halo_release_runtime.py").read_bytes() == old
    assert (prefix / "libexec/halo_release_runtime.py").read_bytes() == Path(
        release.__file__
    ).read_bytes()
    release_launcher.upgrade_launchers(prefix, interpreter=interpreter)


@pytest.mark.asyncio
async def test_new_source_operator_updates_legacy_launcher_and_can_rollback(tmp_path, monkeypatch):
    from test_release_activation import Service

    from halo_server.release_activation import ReleaseActivator, ReleaseReference

    prefix, legacy = legacy_launcher(tmp_path, monkeypatch)
    state = tmp_path / "state"
    files = managed_files()
    old = make_release(
        prefix,
        reader=19,
        extra_files=files | {"python/site-packages/halo_server/release.py": legacy},
    )
    new = make_release(prefix, reader=19, extra_files=files)
    selection(prefix, *old, state, floor=19)
    service = Service()
    operation = ReleaseActivator(prefix, state, service, initial_mode="homekit")
    update = await operation.activate(ReleaseReference(new[0].name, new[1]), expected_revision=1)
    assert update.status == "active"
    runtime = prefix / "libexec/halo_release_runtime.py"
    assert runtime.read_bytes() == Path(release.__file__).read_bytes()
    updated = runtime.stat().st_ino
    restored = await operation.rollback(expected_revision=update.selection.revision)
    assert restored.status == "active" and restored.selection.active.release_id == old[0].name
    assert runtime.stat().st_ino == updated
    result = subprocess.run(
        [str(prefix / "bin/halo-server"), "--state-directory", str(state), "daemon"],
        text=True,
        capture_output=True,
        timeout=10,
        cwd="/",
        env={"PATH": "", "HOME": str(tmp_path)},
    )
    assert result.returncode == 0 and result.stdout.strip() == old[0].name, result.stderr
