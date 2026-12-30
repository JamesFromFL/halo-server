"""Best-effort maintenance under both installer locks, after daemon health.

The lifetime gate already retired all previous managed readers before selection.
New managed clients can only launch the active release. Check separately for
open files, mappings and manually started processes before removing old code.
"""

from __future__ import annotations

import hashlib
import os
import stat
from dataclasses import dataclass
from pathlib import Path

from halo_server.release import (
    HEX,
    MAX_MANIFEST_BYTES,
    ReleaseError,
    _json,
    _open_directory,
    _read_at,
    canonical,
    read_protected_json,
    verify_release,
)

_DIRECTORY = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW


@dataclass(frozen=True)
class _Candidate:
    name: str
    directory: os.stat_result
    digest: str
    installed: int
    reader: int


def _candidate(parent, name):
    fd = os.open(name, _DIRECTORY, dir_fd=parent)
    try:
        info = os.fstat(fd)
        if (
            info.st_uid != os.getuid()
            or stat.S_IMODE(info.st_mode) != 0o555
            or info.st_dev != os.fstat(parent).st_dev
        ):
            raise ReleaseError("unsafe_release")
        data, meta = _read_at(fd, "manifest.json", limit=MAX_MANIFEST_BYTES, mode=0o444)
        manifest = _json(data)
        payload = manifest["payload"]
        if (
            manifest["schema"] != 1
            or manifest["release_id"] != name
            or hashlib.sha256(canonical(payload)).hexdigest() != name
            or type(payload["reader_version"]) is not int
        ):
            raise ReleaseError("invalid_release")
        return _Candidate(
            name,
            info,
            hashlib.sha256(data).hexdigest(),
            # Archive creation deliberately normalizes every mtime. ctime
            # reflects local extraction of this immutable manifest instead.
            meta.st_ctime_ns,
            payload["reader_version"],
        )
    finally:
        os.close(fd)


def _in_use(path, inspection_fd):
    """No dependency on lsof. Include descriptors inherited by native children."""
    needle = os.fsencode(path)
    inspection = Path("/proc") / str(os.getpid()) / "fd" / str(inspection_fd)
    if needle in Path("/proc/self/mountinfo").read_bytes().replace(b"\\040", b" "):
        return True
    for proc in Path("/proc").iterdir():
        if not proc.name.isdigit():
            continue
        try:
            if needle in (proc / "cmdline").read_bytes():
                return True
            # The install prefix is private. Only root has cross-UID access.
            if os.getuid() != 0 and proc.stat().st_uid != os.getuid():
                continue
            if needle in (proc / "maps").read_bytes():
                return True
            for item in (proc / "exe", proc / "cwd", *(proc / "fd").iterdir()):
                if item == inspection:
                    continue
                try:
                    if os.fsencode(os.readlink(item)).startswith(needle):
                        return True
                except FileNotFoundError:
                    continue
        except (FileNotFoundError, ProcessLookupError):
            continue
        except PermissionError:
            # Non-dumpable login/session managers do not expose /proc files.
            # An inaccessible application process is grounds to defer pruning.
            if proc.stat().st_uid == os.getuid() and (proc / "comm").read_text().strip() not in {
                "systemd",
                "(sd-pam)",
                "sshd-session",
            }:
                return True
    return False


def _tree(fd, expected, *, relative="", remove=False):
    """Validate the complete immutable tree before unsealing any directory."""
    info = os.fstat(fd)
    if info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o555:
        raise ReleaseError("unsafe_release")
    if remove:
        os.fchmod(fd, 0o700)
    for name in os.listdir(fd):
        path = f"{relative}/{name}" if relative else name
        item = os.stat(name, dir_fd=fd, follow_symlinks=False)
        if item.st_dev != info.st_dev or item.st_uid != info.st_uid:
            raise ReleaseError("unsafe_release")
        if stat.S_ISDIR(item.st_mode):
            child = os.open(name, _DIRECTORY, dir_fd=fd)
            try:
                if not os.path.samestat(item, os.fstat(child)):
                    raise ReleaseError("changed_release")
                _tree(child, expected, relative=path, remove=remove)
            finally:
                os.close(child)
            if remove:
                os.rmdir(name, dir_fd=fd)
            continue
        if not stat.S_ISREG(item.st_mode) or item.st_nlink != 1 or path not in expected:
            raise ReleaseError("unsafe_release")
        if remove:
            if not os.path.samestat(expected[path], item):
                raise ReleaseError("changed_release")
            os.unlink(name, dir_fd=fd)
        else:
            expected[path] = item


def _remove(parent, path, candidate):
    fd = os.open(candidate.name, _DIRECTORY, dir_fd=parent)
    try:
        if not os.path.samestat(os.fstat(fd), candidate.directory):
            raise ReleaseError("changed_release")
        data, _ = _read_at(fd, "manifest.json", limit=MAX_MANIFEST_BYTES, mode=0o444)
        if hashlib.sha256(data).hexdigest() != candidate.digest:
            raise ReleaseError("changed_release")
        expected = {r["path"]: None for r in _json(data)["payload"]["files"]}
        expected["manifest.json"] = None
        _tree(fd, expected)
        if None in expected.values():
            raise ReleaseError("missing_entry")
        if _in_use(path, fd):
            return False
        _tree(fd, expected, remove=True)
        if not os.path.samestat(
            os.fstat(fd), os.stat(candidate.name, dir_fd=parent, follow_symlinks=False)
        ):
            raise ReleaseError("changed_release")
        os.rmdir(candidate.name, dir_fd=parent)
        os.fsync(parent)
        return True
    finally:
        os.close(fd)


def _settled(prefix, state, selected, policy):
    # Read the raw selector. Resolving a pending v2 trial to a v1 pair would
    # lose the pinned third identity and make it eligible for removal.
    if read_protected_json(prefix / "selection.json") != selected.as_dict():
        return False
    if read_protected_json(state / "release-policy.json") != policy.as_dict():
        return False
    intent = state / "release-service-intent.json"
    if intent.exists():
        record = read_protected_json(intent)
        return record.get("phase") == "idle" and not record.get("rollback_from")
    return True


def prune_releases(prefix, state, selected, policy):
    if not _settled(prefix, state, selected, policy):
        return "prune_pending"
    root = prefix / "releases"
    if not root.exists() or not selected.previous:
        return None
    protected = {selected.active.release_id, selected.previous.release_id}
    parent = _open_directory(root)
    try:
        candidates = []
        warning = None
        for name in os.listdir(parent):
            if name in protected or not HEX.fullmatch(name):
                continue
            try:
                candidates.append(_candidate(parent, name))
            except (OSError, ReleaseError, ValueError, KeyError, TypeError):
                warning = "prune_failed"
        if not candidates:
            return warning
        for choice in sorted(candidates, key=lambda c: (c.installed, c.name), reverse=True):
            if choice.reader < policy.minimum_reader:
                continue
            try:
                verify_release(
                    root / choice.name, choice.digest, minimum_reader=policy.minimum_reader
                )
            except ReleaseError:
                continue
            protected.add(choice.name)
            break
        else:
            return warning or "no_verified_spare"
        for item in candidates:
            if item.name in protected:
                continue
            if not _settled(prefix, state, selected, policy):
                return "prune_pending"
            try:
                if not _remove(parent, root / item.name, item):
                    warning = warning or "release_in_use"
            except (OSError, ReleaseError, ValueError, KeyError, TypeError):
                warning = "prune_failed"
        return warning
    finally:
        os.close(parent)
