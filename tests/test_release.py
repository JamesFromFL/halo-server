"""Manifest authority, unsafe paths and pre-import state-floor enforcement."""

import hashlib
import json
import os
import stat
import subprocess
import sys
from pathlib import Path

import pytest

from halo_server.release import (
    ENTRIES,
    ReleaseError,
    canonical,
    host_qualification,
    launch_selected,
    selected_release,
    verify_release,
)
from halo_server.release_guard import ReleaseGuard


@pytest.fixture(autouse=True)
def writable_fixture_directories(tmp_path):
    """Unseal only this test's owned directories for pytest's later removal."""
    yield
    for directory, children, _files in os.walk(tmp_path, followlinks=False):
        path = Path(directory)
        info = path.lstat()
        if stat.S_ISDIR(info.st_mode) and info.st_uid == os.getuid():
            path.chmod(0o700)
        children[:] = [name for name in children if not (path / name).is_symlink()]


def native_files():
    return {
        "python/site-packages/av.py": b"""
__version__ = "17.1.0"
class codec:
    class Codec:
        def __init__(self, name, mode):
            assert name in ("mjpeg", "libopus", "aac", "libx264") and mode == "w"
            self.is_encoder=True
""",
        "python/site-packages/pylibsrtp.py": b"class Policy: SRTP_PROFILE_AES128_CM_SHA1_80=1",
        **{
            f"python/site-packages/{name}.py": b"#fixture\n"
            for name in ("numpy", "aiortc", "ring_doorbell", "textual")
        },
    }


def make_release(
    prefix,
    *,
    reader=14,
    qualification=None,
    extra_files=None,
    external_files=(),
    interpreter_sha256=None,
):
    files = {
        "node/bin/node": b"not executed by verification",
        "adapter/dist/src/main.js": b"// adapter fixture",
        "adapter/dist/src/pairing-reset.js": b"// reset fixture",
        "python/site-packages/local_fixture.py": b"QUALIFIED = True\n",
        "bootstrap.py": (
            b'import json,sys\nprint(json.dumps({"isolated":sys.flags.isolated,'
            b'"no_site":sys.flags.no_site,"bytecode":sys.dont_write_bytecode}))\n'
        ),
    }
    files.update(extra_files or {})
    interpreter = Path(os.path.realpath(sys.executable))
    payload = {
        "reader_version": reader,
        "launcher_version": 1,
        "qualification": qualification or host_qualification(),
        "interpreter": {
            "path": str(interpreter),
            "sha256": interpreter_sha256 or hashlib.sha256(interpreter.read_bytes()).hexdigest(),
        },
        "external_files": [
            {"path": str(path), "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
            for path in external_files
        ],
        "entries": ENTRIES,
        "provenance": {"kind": "synthetic-only"},
        "files": [
            {
                "path": path,
                "size": len(raw),
                "mode": 0o555 if path == ENTRIES["node"] else 0o444,
                "sha256": hashlib.sha256(raw).hexdigest(),
            }
            for path, raw in sorted(files.items())
        ],
    }
    identity = hashlib.sha256(canonical(payload)).hexdigest()
    root = prefix / "releases" / identity
    root.mkdir(parents=True)
    for name, raw in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(raw)
        path.chmod(0o555 if name == ENTRIES["node"] else 0o444)
    manifest = canonical({"schema": 1, "release_id": identity, "payload": payload})
    (root / "manifest.json").write_bytes(manifest)
    (root / "manifest.json").chmod(0o444)
    for directory in sorted((p for p in root.rglob("*") if p.is_dir()), reverse=True):
        directory.chmod(0o555)
    root.chmod(0o555)
    return root, hashlib.sha256(manifest).hexdigest()


def selection(prefix, root, digest, state, *, floor=14):
    state.mkdir(mode=0o700)
    (prefix / "selection.json").write_bytes(
        canonical(
            {
                "version": 1,
                "revision": 1,
                "active": {"release_id": root.name, "manifest_sha256": digest},
                "previous": None,
            }
        )
    )
    (prefix / "selection.json").chmod(0o600)
    (state / "release-policy.json").write_bytes(
        canonical({"version": 1, "revision": 1, "minimum_reader": floor})
    )
    (state / "release-policy.json").chmod(0o600)
    ReleaseGuard.acquire(state, create=True).close()


def test_complete_release_verifies_in_prefix_with_spaces_and_changed_CWD(tmp_path, monkeypatch):
    root, digest = make_release(tmp_path / "prefix with spaces")
    monkeypatch.chdir("/")
    result = verify_release(root, digest, minimum_reader=14)
    assert result.node.is_absolute() and result.entry.is_absolute()
    assert result.build_id == root.name and result.site_packages == root / "python/site-packages"


def test_payload_and_host_verification_stream_bounded_chunks(tmp_path, monkeypatch):
    from halo_server import release

    size = 3 * 1024 * 1024 + 7
    external = tmp_path / "synthetic-host-file"
    external.write_bytes(b"z" * size)
    external.chmod(0o600)
    root, digest = make_release(
        tmp_path, extra_files={"large.blob": b"b" * size}, external_files=(external,)
    )
    original = release.hashlib.sha256
    chunks = {}

    class StreamingHash:
        def __init__(self):
            self.hash = original()
            self.lengths = []

        def update(self, block):
            self.lengths.append(len(block))
            self.hash.update(block)

        def hexdigest(self):
            digest = self.hash.hexdigest()
            chunks[digest] = self.lengths
            return digest

    def sha256(*args, **kwargs):
        if args or kwargs:
            assert len(args[0]) < size
            return original(*args, **kwargs)
        return StreamingHash()

    monkeypatch.setattr(release.hashlib, "sha256", sha256)
    verify_release(root, digest)
    for marker in (b"z", b"b"):
        lengths = chunks[original(marker * size).hexdigest()]
        assert max(lengths) <= 1024 * 1024
        assert sum(lengths) == size


@pytest.mark.parametrize("digest_only", [True, False])
def test_changed_metadata_rejected_even_when_bytes_do_not_change(
    tmp_path, monkeypatch, digest_only
):
    from halo_server import release

    path = tmp_path / "fixture"
    path.write_bytes(b"abc")
    path.chmod(0o600)
    directory = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY)
    original = os.read

    def changed(fd, length):
        chunk = original(fd, length)
        if chunk:
            os.utime(path, ns=(0, 0))
        return chunk

    try:
        monkeypatch.setattr(release.os, "read", changed)
        with pytest.raises(ReleaseError) as error:
            release._read_at(directory, path.name, limit=3, digest_only=digest_only)
        assert error.value.code == "changed_file"
    finally:
        os.close(directory)


def _with_previous(prefix, previous):
    path = prefix / "selection.json"
    current = json.loads(path.read_bytes())
    current["previous"] = {"release_id": previous[0].name, "manifest_sha256": previous[1]}
    path.write_bytes(canonical(current))


def _preflight(prefix, state, capsys, candidate=None, *, ready=False):
    from halo_server.release_operator import main

    args = ["--prefix", str(prefix), "--state-directory", str(state), "preflight"]
    if candidate:
        args.extend(["--release-id", candidate[0].name, "--manifest-sha256", candidate[1]])
    assert main(args) == (0 if ready else 1)
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == ("ready" if ready else "blocked")
    return report


def test_preflight_is_read_only_and_reports_missing_or_outdated_recovery(tmp_path, capsys):
    prefix, state = tmp_path / "prefix", tmp_path / "state"
    active = make_release(prefix, reader=18)
    selection(prefix, *active, state, floor=18)
    assert not _preflight(prefix, state, capsys)["recovery"]
    assert not _preflight(prefix, state, capsys, active)["recovery"]
    older = make_release(prefix, reader=17)
    _with_previous(prefix, older)
    assert _preflight(prefix, state, capsys)["previous"]["code"] == "reader_too_old"
    candidate = make_release(prefix, reader=19)
    before = {path: path.read_bytes() for path in tmp_path.rglob("*") if path.is_file()}
    report = _preflight(prefix, state, capsys, candidate)
    assert report["reader_recovery_required"] and report["reader_recovery"] is None
    assert report["recovery"] == ["candidate"]
    assert report["active_can_read_after_candidate"] is False
    assert report["shared_host_files"] == [os.path.realpath(sys.executable)]
    assert before == {path: path.read_bytes() for path in tmp_path.rglob("*") if path.is_file()}


def test_preflight_rejects_an_outdated_standalone_operator(tmp_path, capsys):
    from halo_server.release_activation import READER_VERSION
    from halo_server.release_operator import main

    prefix, state = tmp_path / "prefix", tmp_path / "state"
    future = READER_VERSION + 1
    active = make_release(prefix, reader=future)
    previous = make_release(prefix, reader=future, extra_files={"old": b"a"})
    selection(prefix, *active, state, floor=future)
    _with_previous(prefix, previous)
    assert main(["--prefix", str(prefix), "--state-directory", str(state), "preflight"]) == 1
    assert json.loads(capsys.readouterr().err)["code"] == "operator_reader_too_old"


def test_preflight_models_shared_host_update_and_rebuilt_recovery(tmp_path, capsys):
    prefix, state = tmp_path / "prefix", tmp_path / "state"
    external = tmp_path / "synthetic-host-library"
    external.write_bytes(b"first")
    external.chmod(0o600)
    active = make_release(prefix, reader=18, external_files=(external,), extra_files=native_files())
    previous = make_release(
        prefix, reader=18, external_files=(external,), extra_files=native_files() | {"old": b"a"}
    )
    selection(prefix, *active, state, floor=18)
    _with_previous(prefix, previous)
    before = _preflight(prefix, state, capsys, ready=True)
    assert str(external) in before["shared_host_files"]
    assert before["recovery"] == ["previous"]
    external.write_bytes(b"after")
    candidate = make_release(
        prefix, reader=18, external_files=(external,), extra_files=native_files()
    )
    changed = _preflight(prefix, state, capsys, candidate, ready=True)
    assert changed["active"]["compatible"] and changed["previous"]["compatible"]
    assert changed["candidate"]["compatible"] and changed["recovery"] == ["previous", "candidate"]
    assert selected_reference(prefix) == active[0].name


def selected_reference(prefix):
    return json.loads((prefix / "selection.json").read_bytes())["active"]["release_id"]


def test_preflight_rejects_requested_incompatible_candidate_and_racing_selection(
    tmp_path, monkeypatch, capsys
):
    from halo_server import release
    from halo_server.release_operator import main

    prefix, state = tmp_path / "prefix", tmp_path / "state"
    active = make_release(prefix, reader=18)
    previous = make_release(prefix, reader=18, extra_files={"old": b"a"})
    selection(prefix, *active, state, floor=18)
    _with_previous(prefix, previous)
    future = make_release(
        prefix, reader=18, qualification=host_qualification() | {"libc": ["other", "1"]}
    )
    report = _preflight(prefix, state, capsys, future)
    assert report["candidate"]["code"] == "host_mismatch"
    assert report["recovery"] == ["previous"]
    args = ["--prefix", str(prefix), "--state-directory", str(state), "preflight"]
    assert main([*args, "--release-id", active[0].name]) == 1
    assert json.loads(capsys.readouterr().err)["code"] == "invalid_release"

    def race(*args, **kwargs):
        _with_previous(prefix, future)
        return verify_release(*args, **kwargs)

    monkeypatch.setattr(release, "verify_release", race)
    assert main(args) == 1
    assert json.loads(capsys.readouterr().err)["code"] == "selection_changed"


@pytest.mark.parametrize(
    "damage", ["changed", "missing", "symlink", "hardlink", "writable", "fifo", "unlisted"]
)
def test_release_rejects_damaged_or_unlisted_files_before_execution(tmp_path, damage):
    root, digest = make_release(tmp_path)
    path = root / "adapter/dist/src/main.js"
    path.parent.chmod(0o755)
    if damage == "changed":
        path.chmod(0o644)
        path.write_bytes(b"changed")
        path.chmod(0o444)
    elif damage == "missing":
        path.unlink()
    elif damage == "symlink":
        path.unlink()
        path.symlink_to("/etc/passwd")
    elif damage == "hardlink":
        os.link(path, path.with_name("extra-link"))
    elif damage == "writable":
        path.chmod(0o666)
    elif damage == "fifo":
        path.unlink()
        os.mkfifo(path, 0o400)
    else:
        path.with_name("extra.js").write_bytes(b"not in manifest")
    path.parent.chmod(0o555)
    with pytest.raises(ReleaseError):
        verify_release(root, digest)


def test_bad_platform_and_expected_manifest_digest_fail_closed(tmp_path):
    qualification = host_qualification() | {"machine": "unsupported"}
    root, digest = make_release(tmp_path, qualification=qualification)
    with pytest.raises(ReleaseError) as error:
        verify_release(root, digest)
    assert error.value.code == "host_mismatch"
    with pytest.raises(ReleaseError) as error:
        verify_release(root, "0" * 64)
    assert error.value.code == "manifest_mismatch"


def test_missing_policy_and_old_reader_never_execute_selected_bootstrap(tmp_path, monkeypatch):
    root, digest = make_release(tmp_path / "prefix", reader=13)
    state = tmp_path / "state"
    selection(tmp_path / "prefix", root, digest, state)
    called = []
    monkeypatch.setattr(os, "execve", lambda *args: called.append(args))
    with pytest.raises(ReleaseError) as error:
        launch_selected(tmp_path / "prefix", state, ["daemon"])
    assert error.value.code == "reader_too_old" and not called
    (state / "release-policy.json").unlink()
    with pytest.raises(ReleaseError):
        selected_release(tmp_path / "prefix", state)
    assert not called


def test_reader_floor_below_first_managed_generation_is_invalid(tmp_path):
    root, digest = make_release(tmp_path / "prefix")
    state = tmp_path / "state"
    selection(tmp_path / "prefix", root, digest, state, floor=13)
    with pytest.raises(ReleaseError, match="invalid_reader_floor"):
        selected_release(tmp_path / "prefix", state)


def test_selected_launcher_executes_isolated_no_site_no_bytecode_with_empty_PATH(tmp_path):
    prefix, state = tmp_path / "prefix with spaces", tmp_path / "state"
    root, digest = make_release(prefix)
    selection(prefix, root, digest, state)
    source = Path(__file__).parents[1] / "src"
    script = (
        "import sys;sys.path.insert(0,sys.argv[1]);from pathlib import Path;"
        "from halo_server.release import launch_selected;"
        'launch_selected(Path(sys.argv[2]),Path(sys.argv[3]),["--version"])'
    )
    result = subprocess.run(
        [sys.executable, "-I", "-S", "-B", "-c", script, str(source), str(prefix), str(state)],
        env={"PATH": "", "PYTHONPATH": "/untrusted", "NODE_OPTIONS": "--require /untrusted"},
        capture_output=True,
        text=True,
        timeout=5,
    )
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == {"isolated": 1, "no_site": 1, "bytecode": True}
    assert not list(root.rglob("__pycache__"))
    assert stat.S_IMODE((state / "release-activation.lock").stat().st_mode) == 0o600


def test_managed_context_checks_guard_and_environment_without_rehashing(tmp_path, monkeypatch):
    from halo_server import release as module

    root, digest = make_release(tmp_path / "prefix")
    state = tmp_path / "state"
    selection(tmp_path / "prefix", root, digest, state)
    verified = verify_release(root, digest, minimum_reader=14)
    guard = ReleaseGuard.acquire(state)
    try:
        monkeypatch.setattr(module, "_CONTEXT", None)
        for key, value in guard.environment().items():
            monkeypatch.setenv(key, value)
        monkeypatch.setenv("HALO_RELEASE_ROOT", str(root))
        monkeypatch.setenv("HALO_RELEASE_MANIFEST_SHA256", digest)
        monkeypatch.setenv("HALO_RELEASE_MINIMUM_READER", "14")
        monkeypatch.setenv("HALO_RELEASE_ID", root.name)
        module.configure_verified_release(verified)

        def no_hash(*args, **kwargs):
            raise AssertionError("worker admission rehashed complete release")

        monkeypatch.setattr(module, "verify_release", no_hash)
        assert module.managed_release() is verified
        monkeypatch.setenv("HALO_RELEASE_ID", "0" * 64)
        with pytest.raises(ReleaseError, match="changed_context"):
            module.managed_release()
    finally:
        guard.close()
