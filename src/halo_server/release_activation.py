"""Offline code activation; mutable account, privacy and pairing state is never copied.

The stable launcher verifies the same selection and monotonic reader policy before
importing release code. The canonical lifetime gate is shared by every process
that may mutate that state, including adapter/native children.
"""

from __future__ import annotations

import asyncio
import contextlib
import errno
import fcntl
import json
import os
import re
import secrets
import stat
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Protocol

from halo_server.media.manager import owned_thread, settle_owned
from halo_server.paths import open_private_directory
from halo_server.private_json import MAX_REVISION, PrivateJsonError, PrivateJsonStore

# Reader 19 also accepts an intentionally emptied, enrolled registry following
# owner reclamation. Advance the floor before a new build can write that state.
READER_VERSION = 19
MINIMUM_READER = 14
DIGEST = re.compile(r"[0-9a-f]{64}\Z")
CLIENT_BUSY = "Close managed Halo clients and wait for any retiring processes, then retry."
MIN_ACTIVATION_BYTES = 16 * 1024 * 1024


def storage_full(error):
    while error is not None:
        if isinstance(error, OSError) and error.errno in {errno.ENOSPC, errno.EDQUOT}:
            return True
        error = error.__cause__
    return False


def _check_space(*directories):
    # The release is already installed. Leave headroom for the launcher,
    # selector, service journals and the daemon's own startup writes.
    for directory in directories:
        usage = os.statvfs(directory)
        if usage.f_bavail * usage.f_frsize < MIN_ACTIVATION_BYTES or (
            usage.f_files and usage.f_favail < 32
        ):
            raise ActivationError("Free space before upgrading", code="insufficient_space")


class ActivationError(PrivateJsonError):
    def __init__(
        self,
        message="Managed release operation failed",
        *,
        possibly_saved=False,
        code="unavailable",
    ):
        super().__init__(message, possibly_saved=possibly_saved)
        self.code = code


class ActivationConflict(ActivationError):
    pass


def _integer(value, minimum=0):
    return type(value) is int and minimum <= value <= MAX_REVISION


@dataclass(frozen=True)
class ReleaseReference:
    release_id: str
    manifest_sha256: str

    def __post_init__(self):
        if any(
            not isinstance(value, str) or DIGEST.fullmatch(value) is None
            for value in (self.release_id, self.manifest_sha256)
        ):
            raise ActivationError("Release identity is invalid", code="invalid_release")

    def as_dict(self):
        return {"release_id": self.release_id, "manifest_sha256": self.manifest_sha256}


@dataclass(frozen=True)
class ReleaseSelection:
    version: int = 1
    revision: int = 0
    active: ReleaseReference | None = None
    previous: ReleaseReference | None = None

    def __post_init__(self):
        if (
            type(self.version) is not int
            or self.version != 1
            or not _integer(self.revision)
            or self.active is not None
            and not isinstance(self.active, ReleaseReference)
            or self.previous is not None
            and not isinstance(self.previous, ReleaseReference)
        ):
            raise ActivationError("Release selection is invalid")
        if self.active is None and self.previous is not None:
            raise ActivationError("Release selection has no active code")

    def as_dict(self):
        return {
            "version": self.version,
            "revision": self.revision,
            "active": self.active.as_dict() if self.active else None,
            "previous": self.previous.as_dict() if self.previous else None,
        }


@dataclass(frozen=True)
class ReleasePolicy:
    version: int = 1
    revision: int = 0
    minimum_reader: int = MINIMUM_READER

    def __post_init__(self):
        if (
            type(self.version) is not int
            or self.version != 1
            or not _integer(self.revision)
            or not _integer(self.minimum_reader, MINIMUM_READER)
        ):
            raise ActivationError("Mutable release reader policy is invalid")

    def as_dict(self):
        return {
            "version": self.version,
            "revision": self.revision,
            "minimum_reader": self.minimum_reader,
        }


def _reference(value):
    if not isinstance(value, dict) or set(value) != {"release_id", "manifest_sha256"}:
        raise ActivationError("Release reference is invalid")
    return ReleaseReference(**value)


def decode_selection(value):
    if (
        not isinstance(value, dict)
        or set(value) != {"version", "revision", "active", "previous"}
        or value["active"] is None
    ):
        raise ActivationError("Release selection format is invalid")
    return ReleaseSelection(
        value["version"],
        value["revision"],
        _reference(value["active"]),
        _reference(value["previous"]) if value["previous"] is not None else None,
    )


def _policy(value):
    if not isinstance(value, dict) or set(value) != {"version", "revision", "minimum_reader"}:
        raise ActivationError("Mutable release policy format is invalid")
    return ReleasePolicy(**value)


@dataclass(frozen=True)
class _Enrollment:
    version: int = 1
    revision: int = 0
    initialized: bool = False

    def __post_init__(self):
        if (
            type(self.version) is not int
            or self.version != 1
            or not _integer(self.revision)
            or type(self.initialized) is not bool
        ):
            raise ActivationError("Release policy enrollment is invalid")

    def as_dict(self):
        return {"version": self.version, "revision": self.revision, "initialized": self.initialized}


def _enrollment(value):
    if not isinstance(value, dict) or set(value) != {"version", "revision", "initialized"}:
        raise ActivationError("Release policy enrollment format is invalid")
    return _Enrollment(**value)


@dataclass(frozen=True, kw_only=True)
class _ReaderTrial(ReleaseSelection):
    """A temporary selector. The old reader is usable only below target_reader."""

    legacy: ReleaseReference
    target_reader: int

    def as_dict(self):
        return super().as_dict() | {
            "version": 2,
            "legacy": self.legacy.as_dict(),
            "target_reader": self.target_reader,
        }


def _stored_selection(value):
    if not isinstance(value, dict) or value.get("version") != 2:
        return decode_selection(value)
    if (
        type(value["version"]) is not int
        or set(value) != {"version", "revision", "active", "previous", "legacy", "target_reader"}
        or not _integer(value["target_reader"], MINIMUM_READER)
    ):
        raise ActivationError("Invalid reader transition")
    refs = [_reference(value[role]) for role in ("active", "previous", "legacy")]
    if len({ref.release_id for ref in refs}) != 3:
        raise ActivationError("Reader transition requires distinct releases")
    return _ReaderTrial(
        revision=value["revision"],
        active=refs[0],
        previous=refs[1],
        legacy=refs[2],
        target_reader=value["target_reader"],
    )


class SelectionStore(PrivateJsonStore):
    def __init__(self, prefix, state_directory=None):
        self.state_directory = state_directory
        super().__init__(
            Path(prefix) / "selection.json",
            snapshot_type=ReleaseSelection,
            decode=_stored_selection,
            default=ReleaseSelection,
            max_bytes=4096,
            label="Managed release selection",
            noun="release selection",
            error_type=ActivationError,
            conflict_type=ActivationConflict,
        )

    def _resolve(self, current):
        if not isinstance(current, _ReaderTrial):
            return current
        from halo_server.release import ReleaseError, resolve_reader_trial

        if self.state_directory is None:
            raise ActivationError("Reader transition requires the canonical state directory")
        floor = PolicyStore(self.state_directory).load().minimum_reader
        try:
            return decode_selection(
                resolve_reader_trial(
                    self.path.parent, current.as_dict(), floor, Path(self.state_directory)
                )
            )
        except (ReleaseError, OSError) as exc:
            raise ActivationError("Cannot resolve reader transition") from exc

    def load(self):
        return self._resolve(super().load())

    def rollback_origin(self, selected):
        # An interrupted automatic rollback pinned the pair while the trial
        # lock still existed. Validate against that exact on-disk pair.
        raw = super().load()
        if isinstance(raw, _ReaderTrial) and selected.previous == raw.active:
            return ReleaseSelection(revision=raw.revision, active=raw.active, previous=raw.previous)
        return selected

    def prepare_rollback(self, selected, candidate):
        """Reserve the exact reverse swap while the old selector is still usable."""
        expected = ReleaseSelection(
            revision=selected.revision + 1, active=candidate, previous=selected.active
        )
        return self.prepare_selection(
            expected, ReleaseSelection(active=selected.active, previous=candidate)
        )

    def prepare_selection(self, expected, target):
        """Preallocate a single CAS result before the daemon owns the new state."""
        target = self._validated(replace(target, revision=expected.revision + 1))
        body = json.dumps(target.as_dict(), sort_keys=True, separators=(",", ":")).encode() + b"\n"
        name = f".reserved-selection-{secrets.token_hex(12)}.tmp"
        with self._transaction() as directory:
            fd = os.open(
                name, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600, dir_fd=directory
            )
            try:
                with os.fdopen(fd, "wb") as stream:
                    stream.write(body)
                    stream.flush()
                    os.fsync(stream.fileno())
                os.fsync(directory)
            except BaseException:
                os.unlink(name, dir_fd=directory)
                raise
        return name, expected, target, body

    def use_reserve(self, reserve, selected):
        """Commit a verified transition without allocating a new file."""
        name, expected, target, body = reserve
        with self._transaction() as directory:
            current = self._read_locked(directory)
            if current == target:
                os.fsync(directory)
                return target
            if current != expected or selected != expected:
                raise ActivationConflict("Reserved selection changed", code="conflict")
            fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
            with os.fdopen(fd, "rb") as stream:
                self._validate_file(stream.fileno(), self._label)
                if stream.read(len(body) + 1) != body:
                    raise ActivationError("Invalid reserved selector")
            os.replace(name, self.path.name, src_dir_fd=directory, dst_dir_fd=directory)
            try:
                os.fsync(directory)
            except OSError as exc:
                raise ActivationError(
                    "Selection commit is unconfirmed", possibly_saved=True
                ) from exc
            return target

    def activate(self, reference, *, expected_revision):
        if not isinstance(reference, ReleaseReference):
            raise ActivationError("Release reference is invalid")

        def choose(raw):
            current = self._resolve(raw)
            if current.active == reference:
                return current
            return replace(current, active=reference, previous=current.active)

        return self.update(choose, expected_revision=expected_revision)

    def remove(self, *, expected_revision):
        self._expected(expected_revision)
        with self._transaction() as directory:
            current = self._read_locked(directory)
            self._check_revision(current, expected_revision)
            if current.active is not None:
                os.unlink(self.path.name, dir_fd=directory)
                try:
                    os.fsync(directory)
                except OSError as error:
                    raise ActivationError(
                        "Release selection removal may have completed", possibly_saved=True
                    ) from error
            return current


class PolicyStore(PrivateJsonStore):
    def __init__(self, state_directory):
        super().__init__(
            Path(state_directory) / "release-policy.json",
            snapshot_type=ReleasePolicy,
            decode=_policy,
            default=ReleasePolicy,
            max_bytes=4096,
            label="Mutable release policy",
            noun="release policy",
            error_type=ActivationError,
            conflict_type=ActivationConflict,
        )
        self.enrollment = PrivateJsonStore(
            self.path.with_name(".release-policy.json.enrolled"),
            snapshot_type=_Enrollment,
            decode=_enrollment,
            default=_Enrollment,
            max_bytes=1024,
            label="Release policy enrollment",
            noun="release policy enrollment",
            error_type=ActivationError,
            conflict_type=ActivationConflict,
        )

    def _read_locked(self, directory):
        current = super()._read_locked(directory)
        if current == ReleasePolicy() and self.enrollment.load().initialized:
            raise ActivationError(
                "Enrolled mutable reader policy is missing", code="policy_missing"
            )
        return current

    def _save_locked(self, directory, current, snapshot):
        if snapshot.minimum_reader < current.minimum_reader:
            raise ActivationError("Mutable reader policy cannot decrease", code="reader_too_old")
        return super()._save_locked(directory, current, snapshot)

    def advance(self, minimum_reader):
        if not _integer(minimum_reader, MINIMUM_READER):
            raise ActivationError("Release reader is unsupported", code="reader_too_old")

        def change(current):
            return replace(current, minimum_reader=max(current.minimum_reader, minimum_reader))

        with self._transaction() as directory:
            current = self._read_locked(directory)
            proposed = self._validated(change(current))
            saved = (
                self._save_locked(directory, current, proposed)
                if current.revision == 0 or proposed != current
                else current
            )
            self.enrollment.update(lambda row: replace(row, initialized=True))
            return saved

    def confirm(self):
        """A possibly committed replacement must be durable before admitting writers."""
        with self._transaction() as directory:
            self._read_locked(directory)
            os.fsync(directory)


class ServiceController(Protocol):
    async def stop(self): ...
    async def start(self, reference: ReleaseReference): ...
    async def healthy(self, reference: ReleaseReference) -> bool: ...
    async def disable(self): ...
    async def prepare(self, prefix: Path): ...


class InstallLock:
    """One operator per prefix; distinct from the global lifetime reader gate."""

    def __init__(self, prefix, *, name="install.lock"):
        if name not in {"install.lock", "release-install.lock", "reader-trial.lock"}:
            raise ActivationError("Installer lock name is invalid")
        self.directory = self.descriptor = -1
        try:
            self.directory = open_private_directory(Path(prefix), create=True)
            flags = os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC
            try:
                self.descriptor = os.open(
                    name, flags | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=self.directory
                )
                os.fchmod(self.descriptor, 0o600)
            except FileExistsError:
                self.descriptor = os.open(name, flags, dir_fd=self.directory)
            info = os.fstat(self.descriptor)
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_uid != os.getuid()
                or info.st_nlink != 1
                or stat.S_IMODE(info.st_mode) != 0o600
                or info.st_size != 0
            ):
                raise ActivationError("Managed installer lock is unsafe")
            try:
                fcntl.flock(self.descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as error:
                raise ActivationError(
                    "Another release operation is running", code="busy"
                ) from error
        except BaseException:
            self.close()
            raise

    def close(self):
        for name in ("descriptor", "directory"):
            value = getattr(self, name)
            if value >= 0:
                os.close(value)
                setattr(self, name, -1)


@dataclass(frozen=True)
class ActivationResult:
    status: str
    selection: ReleaseSelection
    policy: ReleasePolicy
    code: str = "ok"
    web_warning: str | None = None
    prune_warning: str | None = None

    def as_dict(self):
        return {
            "status": self.status,
            "code": self.code,
            "selection": self.selection.as_dict(),
            "policy": self.policy.as_dict(),
            "mutable_state_restored": False,
            **({"web_warning": self.web_warning} if self.web_warning else {}),
            **({"prune_warning": self.prune_warning} if self.prune_warning else {}),
        }


class ReleaseActivator:
    def __init__(
        self,
        prefix,
        state_directory,
        service,
        *,
        verify=None,
        guard=None,
        install=None,
        prepare_unit=False,
        initial_mode=None,
    ):
        self.prefix = Path(prefix)
        self.state_directory = Path(state_directory)
        if not self.prefix.is_absolute() or not self.state_directory.is_absolute():
            raise ActivationError("Managed release paths must be absolute")
        self.selection = SelectionStore(self.prefix, self.state_directory)
        self.policy = PolicyStore(self.state_directory)
        self.service = service
        self.verify = verify or self._verify
        self.guard = guard or self._guard
        self.install = install or self._install
        self.upgrade = self._upgrade if verify is None and install is None else None
        if type(prepare_unit) is not bool:
            raise ActivationError("Unit installation preference is invalid")
        self.prepare_unit = prepare_unit
        if initial_mode is not None and initial_mode != "homekit":
            raise ActivationError("Initial managed mode is invalid", code="bad_parameters")
        self.initial_mode = initial_mode
        self._task = None

    @staticmethod
    def _verify(root, digest, minimum_reader):
        from halo_server.release import ReleaseError, verify_release

        try:
            return verify_release(root, digest, minimum_reader=minimum_reader)
        except ReleaseError as error:
            raise ActivationError(code=error.code) from error

    def _install(self, verified):
        from halo_server.release_launcher import install_launchers

        install_launchers(self.prefix, interpreter=verified.interpreter)

    def _upgrade(self, verified):
        from halo_server.release import ReleaseError
        from halo_server.release_launcher import upgrade_launchers

        try:
            upgrade_launchers(self.prefix, interpreter=verified.interpreter)
        except ReleaseError as error:
            raise ActivationError(code=error.code) from error

    def _guard(self):
        from halo_server.release_guard import ReleaseGuard, ReleaseGuardError

        try:
            return ReleaseGuard.acquire(
                self.state_directory, exclusive=True, nonblocking=True, create=True
            )
        except ReleaseGuardError as error:
            raise ActivationError(CLIENT_BUSY, code="busy") from error

    def _check_clients(self):
        """Linux advisory snapshot only. The post-stop exclusive flock is authoritative."""
        from halo_server.release_guard import GUARD_NAME

        owners = getattr(self.service, "managed_pids", ())
        try:
            info = (self.state_directory / GUARD_NAME).lstat()
            identity = (os.major(info.st_dev), os.minor(info.st_dev), info.st_ino)
            with open("/proc/locks", encoding="ascii") as locks:
                for line in locks:
                    fields = line.split()
                    if len(fields) < 6 or fields[1] != "FLOCK":
                        continue
                    major, minor, inode = fields[5].split(":")
                    if (int(major, 16), int(minor, 16), int(inode)) == identity and int(
                        fields[4]
                    ) not in owners:
                        raise ActivationError(CLIENT_BUSY, code="busy")
        except (OSError, ValueError):
            # First install, restricted procfs or an unfamiliar kernel format.
            # Never use the snapshot to grant access to the selector.
            return

    async def activate(self, reference, *, expected_revision, recovery=None):
        return await self._owned(reference, expected_revision, recovery=recovery)

    async def rollback(self, *, expected_revision, resume=False):
        return await self._owned(None, expected_revision, rollback=True, resume=resume)

    async def _owned(self, reference, revision, *, rollback=False, resume=False, recovery=None):
        if self._task is not None and not self._task.done():
            raise ActivationError("Another release operation is running", code="busy")
        self._task = asyncio.create_task(
            self._activate(
                reference, revision, rollback=rollback, resume=resume, recovery=recovery
            ),
            name="managed-release-activation",
        )
        try:
            return await asyncio.shield(self._task)
        except asyncio.CancelledError:
            with contextlib.suppress(Exception):
                await settle_owned(self._task)
            raise

    async def _restore_selected(self, gate, failure):
        """Restore only the selector and reader floor actually present after failure."""
        try:
            try:
                if getattr(failure, "possibly_saved", False):
                    await owned_thread(self.policy.confirm)
                selected = await owned_thread(self.selection.load)
                policy = await owned_thread(self.policy.load)
                current = selected.active
                if current is None:
                    raise ActivationError(code="activation_pending")
                if policy.minimum_reader > READER_VERSION:
                    raise ActivationError(code="operator_reader_too_old")
                verified = await owned_thread(
                    self.verify,
                    self.prefix / "releases" / current.release_id,
                    current.manifest_sha256,
                    policy.minimum_reader,
                )
                if not _integer(verified.reader_version, policy.minimum_reader):
                    raise ActivationError(code="reader_too_old")
                if configure := getattr(self.service, "configure", None):
                    await configure(verified)
                if before_select := getattr(self.service, "before_select", None):
                    await before_select(verified)
            finally:
                if gate is not None:
                    gate.close()
            await self.service.start(current)
            if not await self.service.healthy(current):
                raise ActivationError(code="local_health_failed")
        except Exception as error:
            cause = getattr(error, "code", None)
            code = (
                "rollback_incompatible"
                if cause in {"operator_reader_too_old", "reader_too_old"}
                else "activation_pending"
            )
            raise ActivationError(
                "Service restoration is pending. Retry with a compatible verified release.",
                code=code,
                possibly_saved=getattr(failure, "possibly_saved", False),
            ) from error

    async def _verify_recovery(self, reference, recovery, current, reader):
        if not isinstance(recovery, ReleaseReference) or recovery.release_id in {
            reference.release_id,
            current.release_id,
        }:
            raise ActivationError(
                "A distinct recovery release is required", code="recovery_required"
            )
        verified = await owned_thread(
            self.verify,
            self.prefix / "releases" / recovery.release_id,
            recovery.manifest_sha256,
            reader,
        )
        if verified.reader_version != reader:
            raise ActivationError("Recovery reader must match the target", code="recovery_required")

    async def _activate(self, reference, revision, *, rollback, resume, recovery):
        global_lock = InstallLock(self.state_directory, name="release-install.lock")
        lock = gate = trial = reserve = None
        selection_error = None
        try:
            lock = InstallLock(self.prefix)
            selected = await owned_thread(self.selection.load)
            if not _integer(revision) or selected.revision != revision:
                raise ActivationConflict("Managed release selection changed", code="conflict")
            rollback_from = None
            if rollback:
                # Resolve under both install locks. The current previous release
                # becomes the wrong target once the original selector write lands.
                resolve = getattr(self.service, "resolve_rollback", None)
                if resolve is not None:
                    origin = await owned_thread(self.selection.rollback_origin, selected)
                    rollback_from = await resolve(origin, resume=resume)
                elif resume:
                    raise ActivationError(code="no_rollback_pending")
                reference = (rollback_from or selected).previous
            if not isinstance(reference, ReleaseReference):
                raise ActivationError(
                    "No compatible previous release is selected", code="no_previous"
                )
            policy = await owned_thread(self.policy.load)
            if policy.minimum_reader > READER_VERSION:
                raise ActivationError(
                    "Activation operator cannot read current mutable policy",
                    code="operator_reader_too_old",
                )
            verified = await owned_thread(
                self.verify,
                self.prefix / "releases" / reference.release_id,
                reference.manifest_sha256,
                policy.minimum_reader,
            )
            reader = verified.reader_version
            if _integer(reader) and reader > READER_VERSION:
                raise ActivationError(
                    "Use an operator supporting the new reader", code="operator_reader_too_old"
                )
            if not _integer(reader, policy.minimum_reader):
                raise ActivationError(
                    "Selected code cannot read current mutable state", code="reader_too_old"
                )
            raising = selected.active is not None and reader > policy.minimum_reader
            if raising:
                await self._verify_recovery(reference, recovery, selected.active, reader)
            elif recovery is not None:
                raise ActivationError("No reader transition requested", code="bad_parameters")
            from halo_server.release_modes import ManagedModeStore

            mode_store = ManagedModeStore(self.state_directory / "configuration.json")
            await owned_thread(mode_store.preflight, self.initial_mode)
            await owned_thread(_check_space, self.prefix, self.state_directory)
            configure = getattr(self.service, "configure", None)
            if configure is not None:
                await configure(
                    verified, first_install=selected.active is None, rollback_from=rollback_from
                )
            if self.prepare_unit:
                await self.service.prepare(self.prefix)
            await owned_thread(self._check_clients)
            try:
                await self.service.stop()
                # EX is nonblocking and only succeeds after daemon AND all inherited
                # native/adapter owners retired. A PID disappearing is not proof.
                gate = self.guard()
                # Another prefix may have raised the canonical floor while this
                # transaction verified artifacts or waited for old processes.
                policy = await owned_thread(self.policy.load)
                if policy.minimum_reader > READER_VERSION:
                    raise ActivationError(
                        "Activation operator cannot read current mutable policy",
                        code="operator_reader_too_old",
                    )
                if reader < policy.minimum_reader:
                    raise ActivationError(
                        "Selected code cannot read current mutable state", code="reader_too_old"
                    )
                await owned_thread(mode_store.prepare, self.initial_mode)
                if selected.active is None:
                    await owned_thread(self.install, verified)
                elif self.upgrade is not None:
                    await owned_thread(self.upgrade, verified)
                before_select = getattr(self.service, "before_select", None)
                if before_select is not None:
                    await before_select(verified)
                if raising:
                    # Startup (including admin RPCs) can write state before health.
                    # Pin all three immutable identities before the floor changes.
                    await self._verify_recovery(reference, recovery, selected.active, reader)
                    pending = await owned_thread(
                        self.selection.save,
                        _ReaderTrial(
                            revision=revision,
                            active=reference,
                            previous=recovery,
                            legacy=selected.active,
                            target_reader=reader,
                        ),
                    )
                    selected = ReleaseSelection(
                        revision=pending.revision, active=reference, previous=recovery
                    )
                    # A failed trial already resolves to compatible recovery
                    # when unlocked. Reserve space for *success* so a full
                    # disk cannot leave a healthy daemon on a trial selector.
                    reserve = await owned_thread(
                        self.selection.prepare_selection, pending, selected
                    )
                    policy = await owned_thread(self.policy.advance, reader)
                    trial = InstallLock(self.prefix, name="reader-trial.lock")
                else:
                    if selected.active is not None and selected.active != reference:
                        reserve = await owned_thread(
                            self.selection.prepare_rollback, selected, reference
                        )
                    policy = await owned_thread(self.policy.advance, reader)
                    try:
                        selected = await owned_thread(
                            self.selection.activate, reference, expected_revision=revision
                        )
                    except ActivationError as error:
                        # A failed directory sync can leave the new selector
                        # visible. Run full health and rollback for that exact
                        # swap instead of attempting an unprotected restart.
                        if not error.possibly_saved or reserve is None:
                            raise
                        current = await owned_thread(self.selection.load)
                        if current != reserve[1]:
                            raise
                        selected, selection_error = current, error
            except Exception as error:
                if selected.active and getattr(self.service, "stop_attempted", True):
                    recovery_gate, gate = gate, None
                    await self._restore_selected(recovery_gate, error)
                elif getattr(error, "possibly_saved", False):
                    await owned_thread(self.selection.load)
                raise
            gate.close()
            gate = None
            confirmed = False
            failure_code = "local_health_failed"
            try:
                await self.service.start(reference)
                completion_error = None
                try:
                    healthy = await self.service.healthy(reference)
                except ActivationError as error:
                    if error.code != "intent_completion_failed":
                        raise
                    # All health checks passed. Preserve that choice even if
                    # clearing the service journal failed.
                    completion_error = error
                    healthy = True
                if not healthy:
                    raise ActivationError(
                        "Managed release failed local health checks", code="local_health_failed"
                    )
                if trial is not None:
                    failure_code = "selector_commit_failed"
                    try:
                        try:
                            selected = await owned_thread(self.selection.save, selected)
                        except ActivationError as error:
                            if not storage_full(error):
                                raise
                            selected = await owned_thread(
                                self.selection.use_reserve, reserve, pending
                            )
                    except ActivationError as error:
                        if error.possibly_saved:
                            actual = await owned_thread(self.selection.load)
                            confirmed = (
                                actual.revision == selected.revision + 1
                                and actual.active == reference
                            )
                        raise
                confirmed = True
                if selection_error is not None:
                    raise selection_error
                if completion_error is not None:
                    raise completion_error
            except Exception:
                if confirmed:
                    raise
                try:
                    await self.service.stop()
                    gate = self.guard()
                    policy = await owned_thread(self.policy.load)
                    previous = selected.previous
                    if previous is None:
                        return ActivationResult("stopped", selected, policy, "local_health_failed")
                    try:
                        old = await owned_thread(
                            self.verify,
                            self.prefix / "releases" / previous.release_id,
                            previous.manifest_sha256,
                            policy.minimum_reader,
                        )
                        if old.reader_version < policy.minimum_reader:
                            raise ActivationError(code="reader_too_old")
                    except Exception:
                        return ActivationResult(
                            "stopped", selected, policy, "rollback_incompatible"
                        )
                    if configure is not None:
                        await configure(old, rollback_from=selected)
                    if before_select is not None:
                        await before_select(old)
                    try:
                        selected = await owned_thread(
                            self.selection.activate, previous, expected_revision=selected.revision
                        )
                    except ActivationError as error:
                        if trial is not None or reserve is None or not storage_full(error):
                            raise
                        selected = await owned_thread(self.selection.use_reserve, reserve, selected)
                except Exception as error:
                    # If retirement or the rollback write fails, boot the
                    # durable selection with the candidate trial disarmed.
                    if trial is not None:
                        trial.close()
                        trial = None
                    if getattr(self.service, "stop_attempted", True):
                        recovery_gate, gate = gate, None
                        await self._restore_selected(recovery_gate, error)
                    raise
                gate.close()
                gate = None
                try:
                    await self.service.start(previous)
                    if not await self.service.healthy(previous):
                        raise ActivationError(code="local_health_failed")
                except Exception as error:
                    if getattr(error, "code", None) == "intent_completion_failed":
                        raise
                    await self.service.stop()
                    gate = self.guard()
                    return ActivationResult("stopped", selected, policy, "rollback_health_failed")
                return ActivationResult(
                    "rolled_back",
                    selected,
                    policy,
                    failure_code,
                    web_warning=getattr(self.service, "web_warning", None),
                )
            warning = getattr(self.service, "web_warning", None)
            if not getattr(self.service, "daemon_wanted", True):
                return ActivationResult(
                    "selected_not_running", selected, policy, "daemon_inactive", web_warning=warning
                )
            prune_warning = None
            if not rollback and selected.previous is not None:
                try:
                    from halo_server.release_retention import prune_releases

                    prune_warning = await owned_thread(
                        prune_releases, self.prefix, self.state_directory, selected, policy
                    )
                except Exception:
                    # Never stop or roll back a verified daemon for housekeeping.
                    prune_warning = "prune_failed"
            return ActivationResult(
                "active", selected, policy, web_warning=warning, prune_warning=prune_warning
            )
        finally:
            if reserve is not None:
                with contextlib.suppress(OSError):
                    (self.prefix / reserve[0]).unlink()
            if trial is not None:
                trial.close()
            if gate is not None:
                gate.close()
            if lock is not None:
                lock.close()
            global_lock.close()

    async def uninstall(self, *, expected_revision):
        """Remove managed selection; retain code and all mutable state for recovery."""
        if self._task is not None and not self._task.done():
            raise ActivationError("Another release operation is running", code="busy")
        self._task = asyncio.create_task(
            self._uninstall(expected_revision), name="managed-release-uninstall"
        )
        try:
            return await asyncio.shield(self._task)
        except asyncio.CancelledError:
            with contextlib.suppress(Exception):
                await settle_owned(self._task)
            raise

    async def _uninstall(self, revision):
        global_lock = InstallLock(self.state_directory, name="release-install.lock")
        lock = gate = None
        try:
            lock = InstallLock(self.prefix)
            selected = await owned_thread(self.selection.load)
            if not _integer(revision) or selected.revision != revision:
                raise ActivationConflict("Managed release selection changed", code="conflict")
            if capture := getattr(self.service, "capture_intent", None):
                await capture()
            await owned_thread(self._check_clients)
            try:
                await self.service.stop()
                gate = self.guard()
                await self.service.disable()
                await owned_thread(self.selection.remove, expected_revision=revision)
            except Exception as error:
                if selected.active and getattr(self.service, "stop_attempted", True):
                    recovery_gate, gate = gate, None
                    await self._restore_selected(recovery_gate, error)
                raise
            if finish := getattr(self.service, "finish_uninstall", None):
                await finish()
            return {
                "status": "uninstalled",
                "code": "ok",
                "mutable_state_preserved": True,
                "release_files_preserved": True,
            }
        finally:
            if gate is not None:
                gate.close()
            if lock is not None:
                lock.close()
            global_lock.close()
