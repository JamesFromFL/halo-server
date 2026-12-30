"""Install the small trusted launcher separately from replaceable release code.

The activation owner must hold the canonical exclusive release gate. Only
known, byte-verified previous launchers qualify for an atomic upgrade. This
helper changes no selection, reader policy, Ring state, service or account.
"""

from __future__ import annotations

import contextlib
import hashlib
import os
import shlex
import stat
from pathlib import Path

from halo_server.release import (
    LEGACY_RUNTIME_DIGESTS,
    ReleaseError,
    _json,
    _open_directory,
    _read_at,
    _read_relative,
    canonical,
)

LAUNCHER = """import argparse,hashlib,os,stat,sys,types
from pathlib import Path
base = Path(__file__).absolute().parent
for name, expected in __MODULE_HASHES__:
    path = base / (name + ".py")
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        info = os.fstat(descriptor)
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                or info.st_nlink != 1 or stat.S_IMODE(info.st_mode) != 0o444
                or info.st_size > 1024 * 1024):
            raise SystemExit("Unsafe stable launcher module")
        source = os.read(descriptor, 1024 * 1024 + 1)
        if len(source) != info.st_size or hashlib.sha256(source).hexdigest() != expected:
            raise SystemExit("Changed stable launcher module")
    finally:
        os.close(descriptor)
    module = types.ModuleType(name)
    module.__file__, module.__package__ = str(path), ""
    sys.modules[name] = module
    exec(compile(source, str(path), "exec"), module.__dict__)
from halo_release_runtime import launch_selected
parser = argparse.ArgumentParser(add_help=False)
parser.add_argument("--operator", action="store_true")
parser.add_argument("--state-directory", type=Path)
options, arguments = parser.parse_known_args()
state = options.state_directory
if state is None:
    base = Path(os.environ.get("XDG_STATE_HOME") or str(Path.home() / ".local/state"))
    state = base / "halo-server"
state = Path(os.path.abspath(state.expanduser()))
prefix = Path(__file__).absolute().parent.parent
try:
    launch_selected(prefix, state, arguments, operator=options.operator)
except Exception as error:
    print("halo-server: managed release unavailable: " + str(error), file=sys.stderr)
    raise SystemExit(1)
"""


def verify_installed_launchers(prefix: Path, *, interpreter: Path) -> None:
    """Read-only verification before a browser can restart the fixed unit."""
    directory = _open_directory(Path(prefix))
    try:
        raw, _ = _read_relative(
            directory, Path("libexec/launcher-manifest.json"), limit=16384, mode=0o444
        )
        manifest = _json(raw)
        names = {
            "halo_release_runtime.py",
            "release_guard.py",
            "launcher.py",
            "bin/halo-server",
            "bin/halo-release",
        }
        if (
            set(manifest) != {"version", "interpreter", "files"}
            or type(manifest["version"]) is not int
            or manifest["version"] != 1
            or manifest["interpreter"] != str(interpreter)
            or not isinstance(manifest["files"], dict)
            or set(manifest["files"]) != names
        ):
            raise ReleaseError("unsafe_launcher")
        for name in names:
            path = Path(name if name.startswith("bin/") else "libexec/" + name)
            body, _ = _read_relative(
                directory,
                path,
                limit=1024 * 1024,
                mode=0o555 if name.startswith("bin/") else 0o444,
            )
            if hashlib.sha256(body).hexdigest() != manifest["files"][name]:
                raise ReleaseError("unsafe_launcher")
    finally:
        os.close(directory)


def _directory(parent, name):
    created = False
    try:
        os.mkdir(name, 0o700, dir_fd=parent)
        created = True
        os.chmod(name, 0o700, dir_fd=parent, follow_symlinks=False)
    except FileExistsError:
        pass
    descriptor = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
    info = os.fstat(descriptor)
    if created:
        os.fchmod(descriptor, 0o700)
    if info.st_uid != os.getuid() or stat.S_IMODE(os.fstat(descriptor).st_mode) not in {
        0o700,
        0o555,
    }:
        os.close(descriptor)
        raise ReleaseError("unsafe_launcher")
    return descriptor


def _install(directory, name, body, mode):
    def already_installed():
        try:
            existing, _ = _read_at(directory, name, limit=len(body), mode=mode)
        except FileNotFoundError:
            return False
        if existing != body:
            raise ReleaseError("launcher_update_required") from None
        return True

    if already_installed():
        return
    temporary = "." + name + "." + os.urandom(12).hex() + ".tmp"
    descriptor = os.open(
        temporary,
        os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
        0o600,
        dir_fd=directory,
    )
    try:
        os.fchmod(descriptor, mode)
        view = memoryview(body)
        while view:
            count = os.write(descriptor, view)
            if count <= 0:
                raise OSError("launcher write failed")
            view = view[count:]
        os.fsync(descriptor)
        try:
            os.link(
                temporary, name, src_dir_fd=directory, dst_dir_fd=directory, follow_symlinks=False
            )
        except FileExistsError:
            if not already_installed():
                raise ReleaseError("launcher_update_required") from None
        os.unlink(temporary, dir_fd=directory)
        os.fsync(directory)
    finally:
        os.close(descriptor)
        with contextlib.suppress(FileNotFoundError):
            os.unlink(temporary, dir_fd=directory)


def _launcher_files(prefix, interpreter, *, runtime=None):
    source = Path(__file__).parent
    script = prefix / "libexec/launcher.py"
    files = {
        "halo_release_runtime.py": (source / "release.py").read_bytes()
        if runtime is None
        else runtime,
        "release_guard.py": (source / "release_guard.py").read_bytes(),
    }
    module_hashes = [
        (name, hashlib.sha256(files[name + ".py"]).hexdigest())
        for name in ("release_guard", "halo_release_runtime")
    ]
    files["launcher.py"] = LAUNCHER.replace("__MODULE_HASHES__", repr(module_hashes)).encode()
    for name, operator in [("halo-server", False), ("halo-release", True)]:
        command = (
            f"exec {shlex.quote(str(interpreter))} -I -S -B "
            f"{shlex.quote(str(script))}" + (" --operator" if operator else "") + ' "$@"\n'
        )
        files["bin/" + name] = (
            "#!/bin/sh\n"
            "unset PYTHONPATH PYTHONHOME NODE_OPTIONS NODE_PATH LD_PRELOAD LD_LIBRARY_PATH\n"
            + command
        ).encode()
    hashes = {name: hashlib.sha256(body).hexdigest() for name, body in sorted(files.items())}
    files["launcher-manifest.json"] = canonical(
        {"version": 1, "interpreter": str(interpreter), "files": hashes}
    )
    return files


def install_launchers(prefix: Path, *, interpreter: Path) -> dict:
    prefix = Path(os.path.abspath(prefix))
    interpreter = Path(os.path.realpath(interpreter))
    files = _launcher_files(prefix, interpreter)
    directory = _open_directory(prefix)
    descriptors = []
    try:
        metadata = os.fstat(directory)
        if metadata.st_uid != os.getuid() or metadata.st_mode & 0o077:
            raise ReleaseError("unsafe_prefix")
        libexec = _directory(directory, "libexec")
        descriptors.append(libexec)
        bin_directory = _directory(directory, "bin")
        descriptors.append(bin_directory)
        for name, body in files.items():
            parent, filename, mode = (
                (bin_directory, name[4:], 0o555)
                if name.startswith("bin/")
                else (libexec, name, 0o444)
            )
            _install(parent, filename, body, mode)
        for descriptor in descriptors:
            os.fchmod(descriptor, 0o555)
            os.fsync(descriptor)
        os.fsync(directory)
    finally:
        for descriptor in descriptors:
            os.close(descriptor)
        os.close(directory)
    return _json(files["launcher-manifest.json"])


def _exchange_libexec(directory, staged):
    """Swap complete verifier generations without a missing or mixed libexec."""
    import ctypes

    exchange = getattr(ctypes.CDLL(None, use_errno=True), "renameat2", None)
    if exchange is None:
        raise ReleaseError("launcher_update_required")
    rename_exchange = 2
    if exchange(directory, os.fsencode(staged), directory, b"libexec", rename_exchange):
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error))


def upgrade_launchers(prefix: Path, *, interpreter: Path) -> None:
    """Upgrade the strict host verifier once, leaving both entry scripts intact."""
    prefix = Path(os.path.abspath(prefix))
    interpreter = Path(os.path.realpath(interpreter))
    directory = _open_directory(prefix)
    try:
        metadata = os.fstat(directory)
        if metadata.st_uid != os.getuid() or metadata.st_mode & 0o077:
            raise ReleaseError("unsafe_prefix")
        current, _ = _read_relative(
            directory, Path("libexec/halo_release_runtime.py"), limit=1024 * 1024, mode=0o444
        )
        replacement = _launcher_files(prefix, interpreter)
        if current == replacement["halo_release_runtime.py"]:
            verify_installed_launchers(prefix, interpreter=interpreter)
            return
        if hashlib.sha256(current).hexdigest() not in LEGACY_RUNTIME_DIGESTS:
            raise ReleaseError("launcher_update_required")
        expected = _launcher_files(prefix, interpreter, runtime=current)
        for name, body in expected.items():
            entry = name.startswith("bin/")
            original, _ = _read_relative(
                directory,
                Path(name if entry else "libexec/" + name),
                limit=len(body),
                mode=0o555 if entry else 0o444,
            )
            if original != body:
                raise ReleaseError("unsafe_launcher")
        names = {name for name in expected if not name.startswith("bin/")}
        if set(os.listdir(prefix / "libexec")) != names:
            raise ReleaseError("unsafe_launcher")
        staged = ".libexec-" + os.urandom(12).hex()
        stage = _directory(directory, staged)
        cleanup = True
        try:
            for name in names:
                _install(stage, name, replacement[name], 0o444)
            os.fchmod(stage, 0o555)
            os.fsync(stage)
            os.fsync(directory)
            _exchange_libexec(directory, staged)
            # Keep both complete generations if persistence is uncertain.
            cleanup = False
            os.fsync(directory)
            cleanup = True
        finally:
            os.close(stage)
            if cleanup:
                _remove_staging(directory, staged, names)
    finally:
        os.close(directory)


def _remove_staging(directory, staged, names):
    # This is the candidate before the exchange or the verified old launcher
    # after it. Never follow links, recursively remove or edit the active tree.
    fd = os.open(staged, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory)
    try:
        os.fchmod(fd, 0o700)
        for name in names:
            with contextlib.suppress(FileNotFoundError):
                os.unlink(name, dir_fd=fd)
    finally:
        os.close(fd)
    os.rmdir(staged, dir_fd=directory)
    os.fsync(directory)
