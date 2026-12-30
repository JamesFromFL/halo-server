"""Pure-stdlib installed release verification, before importing release code.

This module is also copied into the stable launcher's libexec directory. It
imports only the standard library. After full verification, a changed host
requires an isolated subprocess to check the release's native dependencies.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import logging
import os
import platform
import re
import stat
import subprocess
import sys
import sysconfig
from dataclasses import dataclass
from pathlib import Path

MANIFEST_VERSION = 1
LAUNCHER_VERSION = 1
READER_VERSION = 19
MAX_MANIFEST_BYTES = 4 * 1024 * 1024
MAX_FILES = 16384
MAX_RELEASE_BYTES = 2 * 1024 * 1024 * 1024
MAX_FILE_BYTES = 256 * 1024 * 1024
HEX = re.compile(r"[0-9a-f]{64}\Z")
ENTRIES = {
    "node": "node/bin/node",
    "adapter": "adapter/dist/src/main.js",
    "reset_helper": "adapter/dist/src/pairing-reset.js",
    "bootstrap": "bootstrap.py",
    "site_packages": "python/site-packages",
}
ENVIRONMENT = ("HALO_RELEASE_ROOT", "HALO_RELEASE_MANIFEST_SHA256", "HALO_RELEASE_MINIMUM_READER")
_CONTEXT = None

# These release.py versions were copied into stable launcher directories.
# Their packaged bootstraps verify the host a second time and reject drift.
LEGACY_RUNTIME_DIGESTS = frozenset(
    {
        "64af574aec30a07a8ad927fee8f4e7a551f40d46565c85259ade11af15de469e",  # reader 14
        "773b1b8652cdc1bf1473342801dede61e452a21b897cce132c564f2d5d8dd823",  # reader 15
        "4609f7fc148d7aa713be62f67fbaaa291ad948daa5f79f32481ef997b6544f85",  # reader 16
        "bee4b0ad832f773531f847616dcb8f6c8ac177c9708a369152eeb3f4823d3bf4",  # reader 17
        "252207b0e9a6bc83a17ef45e82078404723d648ad220892ae5cdb74c0afd42a3",  # reader 19
    }
)

# Shared with the offline builder and the local doctor's codec check.
IMPORT_PROBE = """
import sys
sys.path.insert(0, sys.argv[1])
import av, pylibsrtp, numpy, aiortc, ring_doorbell, textual
assert av.__version__ == "17.1.0"
"""
NATIVE_PROBE = """
import json, os, resource
os.sched_setaffinity(0, {min(os.sched_getaffinity(0))})
resource.setrlimit(resource.RLIMIT_AS, (768*1024*1024, 768*1024*1024))
resource.setrlimit(resource.RLIMIT_CPU, (5,5))
import av, pylibsrtp
names = ('libx264','aac','libopus','mjpeg')
codecs = {name: av.codec.Codec(name, 'w').is_encoder for name in names}
assert all(codecs.values())
assert pylibsrtp.Policy.SRTP_PROFILE_AES128_CM_SHA1_80
print(json.dumps({'codecs': codecs}, separators=(',',':')))
"""


class ReleaseError(RuntimeError):
    def __init__(self, code="invalid_release"):
        self.code = code
        super().__init__(f"Managed Halo release unavailable ({code})")


def canonical(value) -> bytes:
    return (
        json.dumps(value, ensure_ascii=True, allow_nan=False, sort_keys=True, separators=(",", ":"))
        + "\n"
    ).encode("ascii")


def _pairs(items):
    result = {}
    for key, value in items:
        if key in result:
            raise ReleaseError()
        result[key] = value
    return result


def _json(body):
    try:
        result = json.loads(
            body,
            object_pairs_hook=_pairs,
            parse_constant=lambda _: (_ for _ in ()).throw(ReleaseError()),
        )
    except (ValueError, UnicodeError, RecursionError) as error:
        raise ReleaseError() from error
    if not isinstance(result, dict):
        raise ReleaseError()
    return result


def _keys(value, names):
    if not isinstance(value, dict) or set(value) != set(names):
        raise ReleaseError()


def _number(value, maximum=2**53 - 1):
    if type(value) is not int or not 0 <= value <= maximum:
        raise ReleaseError()
    return value


def _hex(value):
    if not isinstance(value, str) or HEX.fullmatch(value) is None:
        raise ReleaseError()
    return value


def _relative(value):
    if not isinstance(value, str) or not 1 <= len(value) <= 512:
        raise ReleaseError()
    path = Path(value)
    if path.is_absolute() or str(path) != value or any(part in {".", ".."} for part in path.parts):
        raise ReleaseError()
    if any(ord(char) < 32 or ord(char) >= 127 for char in value):
        raise ReleaseError()
    return path


def _open_directory(path: Path, *, immutable=False):
    if not path.is_absolute():
        raise ReleaseError("unsafe_path")
    descriptor = os.open("/", os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        for part in path.parts[1:]:
            if part in {".", ".."}:
                raise ReleaseError("unsafe_path")
            child = os.open(
                part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=descriptor
            )
            os.close(descriptor)
            descriptor = child
            info = os.fstat(descriptor)
            sticky_root = info.st_uid == 0 and bool(info.st_mode & stat.S_ISVTX)
            if info.st_uid not in {0, os.getuid()} or info.st_mode & 0o022 and not sticky_root:
                raise ReleaseError("unsafe_path")
        if immutable:
            info = os.fstat(descriptor)
            if info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o555:
                raise ReleaseError("unsafe_release")
        return descriptor
    except BaseException:
        os.close(descriptor)
        raise


def _read_at(directory, name, *, limit, mode=None, host=False, digest_only=False):
    """Read a bounded metadata file or stream a digest without retaining payload bytes."""
    descriptor = os.open(
        name, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK, dir_fd=directory
    )
    try:
        before = os.fstat(descriptor)
        if (
            not stat.S_ISREG(before.st_mode)
            or before.st_size > limit
            or before.st_uid not in ({0, os.getuid()} if host else {os.getuid()})
            or (not host and before.st_nlink != 1)
            or before.st_mode & 0o022
            or mode is not None
            and stat.S_IMODE(before.st_mode) != mode
        ):
            raise ReleaseError("unsafe_file")
        digest = hashlib.sha256() if digest_only else None
        chunks = []
        size = 0
        while size <= limit:
            body = os.read(descriptor, min(limit + 1 - size, 1024 * 1024))
            if not body:
                break
            if digest is None:
                chunks.append(body)
            else:
                digest.update(body)
            size += len(body)
        after = os.fstat(descriptor)
        if (
            before.st_size != after.st_size
            or before.st_mtime_ns != after.st_mtime_ns
            or before.st_ctime_ns != after.st_ctime_ns
            or before.st_mode != after.st_mode
            or before.st_uid != after.st_uid
            or before.st_nlink != after.st_nlink
            or not os.path.samestat(before, os.stat(name, dir_fd=directory, follow_symlinks=False))
        ):
            raise ReleaseError("changed_file")
        if size > limit or size != before.st_size:
            raise ReleaseError("file_limit")
        return (digest.hexdigest() if digest is not None else b"".join(chunks)), before
    finally:
        os.close(descriptor)


def _read_relative(root_fd, path, *, limit, mode=None, digest_only=False):
    parent = os.dup(root_fd)
    try:
        for part in path.parts[:-1]:
            child = os.open(
                part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=parent
            )
            os.close(parent)
            parent = child
            info = os.fstat(parent)
            if info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o555:
                raise ReleaseError("unsafe_release")
        return _read_at(parent, path.name, limit=limit, mode=mode, digest_only=digest_only)
    finally:
        os.close(parent)


def host_qualification():
    return {
        "platform": sys.platform,
        "machine": platform.machine(),
        "python_abi": sysconfig.get_config_var("SOABI"),
        "python_cache_tag": sys.implementation.cache_tag,
        "libc": list(platform.libc_ver()),
    }


@dataclass(frozen=True)
class VerifiedRelease:
    root: Path
    release_id: str
    manifest_sha256: str
    reader_version: int
    interpreter: Path
    payload: dict

    @property
    def build_id(self):
        return self.release_id

    @property
    def node(self):
        return self.root / ENTRIES["node"]

    @property
    def entry(self):
        return self.root / ENTRIES["adapter"]

    @property
    def reset_helper(self):
        return self.root / ENTRIES["reset_helper"]

    @property
    def bootstrap(self):
        return self.root / ENTRIES["bootstrap"]

    @property
    def site_packages(self):
        return self.root / ENTRIES["site_packages"]


def _libc_changed(recorded):
    current = host_qualification()
    if recorded == current:
        return False
    # Keep machine, platform, Python ABI, cache tag and libc family strict.
    # A patch to libc can change both its digest and reported version.
    if isinstance(recorded, dict) and recorded | {"libc": current["libc"]} == current:
        libc = recorded.get("libc")
        if (
            isinstance(libc, list)
            and len(libc) == 2
            and libc[0] == current["libc"][0] == "glibc"
            and isinstance(libc[1], str)
            and re.fullmatch(r"[0-9]+(?:\.[0-9]+)+", libc[1])
        ):
            return True
    raise ReleaseError("host_mismatch")


def _check_changed_host(release):
    # No selected application entry point is called. Keep dependency imports
    # isolated from both the verifier and the operator's Python environment.
    if any(
        item["path"] == ENTRIES["site_packages"] + "/halo_server/release.py"
        and item["sha256"] in LEGACY_RUNTIME_DIGESTS
        for item in release.payload["files"]
    ):
        raise ReleaseError("legacy_host_file_mismatch")
    try:
        subprocess.run(
            [
                str(release.interpreter),
                "-I",
                "-S",
                "-B",
                "-c",
                IMPORT_PROBE + NATIVE_PROBE,
                str(release.site_packages),
            ],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            cwd="/",
            env={"LANG": "C.UTF-8", "OPENBLAS_NUM_THREADS": "1", "OMP_NUM_THREADS": "1"},
            timeout=8,
            check=True,
        )
    except (OSError, subprocess.SubprocessError) as error:
        raise ReleaseError("host_probe_failed") from error


def verify_release(
    root: Path, expected_manifest_sha256: str, *, minimum_reader=0
) -> VerifiedRelease:
    """Verify all release bytes and host ABI before any isolated dependency probe."""
    try:
        return _verify_release(Path(root), expected_manifest_sha256, minimum_reader)
    except ReleaseError:
        raise
    except (OSError, ValueError, TypeError, KeyError) as error:
        raise ReleaseError() from error


def _verify_release(root, expected, minimum_reader):
    _hex(expected)
    _number(minimum_reader)
    directory = _open_directory(root, immutable=True)
    try:
        body, _ = _read_at(directory, "manifest.json", limit=MAX_MANIFEST_BYTES, mode=0o444)
        if hashlib.sha256(body).hexdigest() != expected:
            raise ReleaseError("manifest_mismatch")
        manifest = _json(body)
        _keys(manifest, {"schema", "release_id", "payload"})
        payload = manifest["payload"]
        _keys(
            payload,
            {
                "reader_version",
                "launcher_version",
                "qualification",
                "interpreter",
                "external_files",
                "entries",
                "files",
                "provenance",
            },
        )
        if manifest["schema"] != MANIFEST_VERSION or type(manifest["schema"]) is not int:
            raise ReleaseError("unsupported_manifest")
        identity = _hex(manifest["release_id"])
        if hashlib.sha256(canonical(payload)).hexdigest() != identity or root.name != identity:
            raise ReleaseError("release_identity")
        if _number(payload["reader_version"]) < minimum_reader:
            raise ReleaseError("reader_too_old")
        if _number(payload["launcher_version"]) > LAUNCHER_VERSION:
            raise ReleaseError("launcher_too_old")
        libc_changed = _libc_changed(payload["qualification"])
        if payload["entries"] != ENTRIES or not isinstance(payload["provenance"], dict):
            raise ReleaseError()
        files = payload["files"]
        if not isinstance(files, list) or not 1 <= len(files) <= MAX_FILES:
            raise ReleaseError("file_limit")
        expected_files, total = set(), 0
        for record in files:
            _keys(record, {"path", "size", "mode", "sha256"})
            path = _relative(record["path"])
            if str(path) in expected_files or str(path) == "manifest.json":
                raise ReleaseError()
            expected_files.add(str(path))
            total += _number(record["size"], MAX_FILE_BYTES)
            if total > MAX_RELEASE_BYTES or record["mode"] not in {0o444, 0o555}:
                raise ReleaseError("file_limit")
            digest, info = _read_relative(
                directory, path, limit=record["size"], mode=record["mode"], digest_only=True
            )
            if info.st_size != record["size"] or digest != _hex(record["sha256"]):
                raise ReleaseError("file_mismatch")
            if str(path) == ENTRIES["node"] and record["mode"] != 0o555:
                raise ReleaseError("node_not_executable")
        actual = set()
        directory_count = 0

        def walk(fd, prefix="", depth=0):
            nonlocal directory_count
            directory_count += 1
            if depth > 32 or directory_count > MAX_FILES:
                raise ReleaseError("directory_limit")
            for entry in os.scandir(fd):
                name = prefix + entry.name
                info = entry.stat(follow_symlinks=False)
                if stat.S_ISDIR(info.st_mode):
                    if info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o555:
                        raise ReleaseError("unsafe_release")
                    child = os.open(
                        entry.name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd
                    )
                    try:
                        walk(child, name + "/", depth + 1)
                    finally:
                        os.close(child)
                elif stat.S_ISREG(info.st_mode):
                    actual.add(name)
                else:
                    raise ReleaseError("unsafe_release")
                if len(actual) > MAX_FILES + 1:
                    raise ReleaseError("file_limit")

        walk(directory)
        if actual != expected_files | {"manifest.json"}:
            raise ReleaseError("unlisted_file")
        if not set(ENTRIES.values()) - {ENTRIES["site_packages"]} <= expected_files:
            raise ReleaseError("missing_entry")
        if not any(path.startswith(ENTRIES["site_packages"] + "/") for path in expected_files):
            raise ReleaseError("missing_python")
        external = payload["external_files"]
        if not isinstance(external, list) or len(external) > 256:
            raise ReleaseError()
        interpreter = payload["interpreter"]
        _keys(interpreter, {"path", "sha256"})
        changed = []
        for record in (interpreter, *external):
            _keys(record, {"path", "sha256"})
            path = Path(record["path"])
            parent = _open_directory(path.parent)
            try:
                digest, _ = _read_at(
                    parent, path.name, limit=512 * 1024 * 1024, host=True, digest_only=True
                )
            finally:
                os.close(parent)
            if digest != _hex(record["sha256"]):
                changed.append(path)
        if Path(os.path.realpath(sys.executable)) != Path(interpreter["path"]):
            raise ReleaseError("interpreter_mismatch")
        release = VerifiedRelease(
            root, identity, expected, payload["reader_version"], Path(interpreter["path"]), payload
        )
        if libc_changed or changed:
            log = logging.getLogger(__name__)
            if libc_changed:
                log.warning("Halo host libc version changed since packaging")
            for path in changed:
                log.warning("Halo host file changed since packaging: %s", path)
            _check_changed_host(release)
        return release
    finally:
        os.close(directory)


def from_environment() -> VerifiedRelease | None:
    values = [os.environ.get(key) for key in ENVIRONMENT]
    if not any(value is not None for value in values):
        return None
    if not all(values):
        raise ReleaseError("missing_environment")
    try:
        minimum = int(values[2])
    except ValueError as error:
        raise ReleaseError() from error
    return verify_release(Path(values[0]), values[1], minimum_reader=minimum)


def _guard_module():
    try:
        from . import release_guard
    except ImportError:
        import release_guard
    return release_guard


def configure_verified_release(release: VerifiedRelease) -> None:
    """Internal startup hook, only after verifying the selected artifact."""
    global _CONTEXT
    if not isinstance(release, VerifiedRelease):
        raise ReleaseError("invalid_context")
    _CONTEXT = release


def managed_release() -> VerifiedRelease | None:
    """Use startup-verified immutable context; worker admission never rehashes it."""
    values = [os.environ.get(name) for name in ENVIRONMENT]
    if not any(value is not None for value in values):
        if _CONTEXT is not None:
            raise ReleaseError("lost_context")
        return None
    state = os.environ.get("HALO_RELEASE_STATE_DIRECTORY")
    if not state or not _guard_module().inherited_guard_fds(state_directory=Path(state)):
        raise ReleaseError("missing_guard")
    release = _CONTEXT
    if release is None:
        release = from_environment()
        if release is None:
            raise ReleaseError("missing_context")
        configure_verified_release(release)
    if (
        values[0] != str(release.root)
        or values[1] != release.manifest_sha256
        or os.environ.get("HALO_RELEASE_ID") != release.release_id
        or not values[2]
        or not values[2].isascii()
        or not values[2].isdecimal()
        or int(values[2]) > release.reader_version
    ):
        raise ReleaseError("changed_context")
    return release


def read_protected_json(path: Path):
    try:
        directory = _open_directory(path.parent)
        try:
            body, _ = _read_at(directory, path.name, limit=65536, mode=0o600)
        finally:
            os.close(directory)
        return _json(body)
    except (OSError, ValueError) as error:
        raise ReleaseError("unsafe_selection") from error


def _trial_owned(prefix):
    """A crash or reboot drops the operator's trial lock. Never create it on read."""
    directory = _open_directory(prefix)
    try:
        try:
            descriptor = os.open(
                "reader-trial.lock", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory
            )
        except FileNotFoundError:
            return False
        try:
            info = os.fstat(descriptor)
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_uid != os.getuid()
                or stat.S_IMODE(info.st_mode) != 0o600
                or info.st_nlink != 1
                or info.st_size
            ):
                raise ReleaseError("unsafe_selection")
            try:
                fcntl.flock(descriptor, fcntl.LOCK_SH | fcntl.LOCK_NB)
            except BlockingIOError:
                return True
            return False
        finally:
            os.close(descriptor)
    finally:
        os.close(directory)


def resolve_reader_trial(prefix, selection, floor, state_directory):
    """Resolve the two durable sides of a reader transition, without changing state."""
    _keys(selection, {"version", "revision", "active", "previous", "legacy", "target_reader"})
    target = _number(selection["target_reader"])
    if type(selection["version"]) is not int or selection["version"] != 2 or target < 14:
        raise ReleaseError("unsafe_selection")
    _number(selection["revision"])
    identities = set()
    for role in ("active", "previous", "legacy"):
        ref = selection[role]
        _keys(ref, {"release_id", "manifest_sha256"})
        identities.add(_hex(ref["release_id"]))
        _hex(ref["manifest_sha256"])
    if len(identities) != 3:
        raise ReleaseError("unsafe_selection")
    # Before the policy write, boot the original release. After it, only a
    # live operator can try the candidate. An interrupted trial boots recovery.
    active, previous = selection["legacy"], None
    if floor >= target:
        # The previous operator could have died after replacing the policy
        # but before syncing its directory. Never let a writer get ahead of it.
        try:
            directory = _open_directory(state_directory)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        except OSError as error:
            raise ReleaseError("reader_floor_unconfirmed") from error
        active, previous = selection["previous"], selection["active"]
        if floor == target and _trial_owned(prefix):
            active, previous = selection["active"], selection["previous"]
    return {"version": 1, "revision": selection["revision"], "active": active, "previous": previous}


def installed_selection(prefix: Path, state_directory: Path):
    """Read and validate the selected release references and the protected reader floor."""
    selection = read_protected_json(prefix / "selection.json")
    policy = read_protected_json(state_directory / "release-policy.json")
    _keys(policy, {"version", "revision", "minimum_reader"})
    if type(policy["version"]) is not int or policy["version"] != 1:
        raise ReleaseError()
    _number(policy["revision"])
    floor = _number(policy["minimum_reader"])
    if floor < 14:
        raise ReleaseError("invalid_reader_floor")
    if isinstance(selection, dict) and selection.get("version") == 2:
        selection = resolve_reader_trial(prefix, selection, floor, state_directory)
    _keys(selection, {"version", "revision", "active", "previous"})
    if type(selection["version"]) is not int or selection["version"] != 1:
        raise ReleaseError()
    _number(selection["revision"])
    for record in (selection["active"], selection["previous"]):
        if record is not None:
            _keys(record, {"release_id", "manifest_sha256"})
            _hex(record["release_id"])
            _hex(record["manifest_sha256"])
    if selection["active"] is None:
        raise ReleaseError("no_release")
    return selection, policy


def selected_release(prefix: Path, state_directory: Path) -> VerifiedRelease:
    selection, policy = installed_selection(prefix, state_directory)
    active = selection["active"]
    return verify_release(
        prefix / "releases" / active["release_id"],
        active["manifest_sha256"],
        minimum_reader=policy["minimum_reader"],
    )


def launch_selected(prefix: Path, state_directory: Path, arguments: list[str], *, operator=False):
    if any(arg == "--state-directory" or arg.startswith("--state-directory=") for arg in arguments):
        raise ReleaseError("state_override")
    guard = _guard_module().ReleaseGuard.acquire(state_directory, nonblocking=True)
    try:
        release = selected_release(prefix, state_directory)
        environment = dict(os.environ)
        for name in (
            "PYTHONPATH",
            "PYTHONHOME",
            "NODE_OPTIONS",
            "NODE_PATH",
            "LD_PRELOAD",
            "LD_LIBRARY_PATH",
        ):
            environment.pop(name, None)
        environment.update(
            zip(
                ENVIRONMENT,
                (
                    str(release.root),
                    release.manifest_sha256,
                    str(
                        read_protected_json(state_directory / "release-policy.json")[
                            "minimum_reader"
                        ]
                    ),
                ),
                strict=True,
            )
        )
        os.set_inheritable(guard.fileno(), True)
        environment.update(guard.environment())
        environment["HALO_RELEASE_ID"] = release.release_id
        environment["HALO_RELEASE_OPERATOR"] = "1" if operator else "0"
        environment["PYTHONDONTWRITEBYTECODE"] = "1"
        os.execve(
            release.interpreter,
            [str(release.interpreter), "-I", "-S", "-B", str(release.bootstrap), *arguments],
            environment,
        )
    finally:
        guard.close()
