"""One private admission facade over the server's existing Ring resource owners.

This module neither owns an SDK session nor publishes HAP or sends RTP. Calls
are made on one owner loop; admission callbacks may run on the Ring loop.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from typing import Any, Protocol
from uuid import UUID, uuid4

from halo_server.homekit.models import (
    CameraPolicy,
    HomeKitOperationError,
    MediaScope,
    NativeCamera,
    NativeInventory,
)
from halo_server.media.buffer import BufferRead, MediaStreamKind
from halo_server.media.formats import (
    MAX_SNAPSHOT_BYTES,
    MAX_TALKBACK_PCM_FRAME_BYTES,
    SNAPSHOT_FRESH_SECONDS,
    SnapshotSource,
)
from halo_server.media.manager import owned_thread, settle_owned

MAX_LIVE_PER_CAMERA = 2
MAX_LIVE_TOTAL = 8
MAX_RECORDING_PER_CAMERA = 1
MAX_SNAPSHOTS = 2
MAX_CONTROLS = 2
MAX_LIGHT_CONTROLS = 64
MAX_SPEAKERS = 1
ACQUIRE_SECONDS = 20.0
SNAPSHOT_SECONDS = 8.0
# The service gives Ring seven seconds including any light readback.
# Leave one second for admission and a correlated, potentially uncertain result.
CONTROL_SECONDS = 8.0
# Allow the receiver's five-second stop barrier to resolve first.
CLEANUP_SECONDS = 6.0
MAX_READ_SECONDS = 1.0
LIVE_VIDEO_MAX_AGE = 0.5
MAX_HANDLE_WORK = 2
_UNKNOWN_PRIVACY = object()
_LOGGER = logging.getLogger(__name__)


class HomeKitBackend(Protocol):
    def inventory(self) -> NativeInventory: ...
    def scope_current(self, scope: MediaScope) -> bool: ...
    async def acquire_live(self, scope: MediaScope, *, admission: Callable[[], bool]): ...
    async def acquire_recording(
        self, scope: MediaScope, *, admission: Callable[[], bool], warm: bool = False
    ): ...
    async def snapshot(
        self, scope: MediaScope, fresh: bool, *, admission: Callable[[], bool]
    ) -> bytes | SnapshotSource: ...
    async def open_speaker(self, scope: MediaScope, *, admission: Callable[[], bool]): ...
    async def set_control(
        self, scope: MediaScope, control: str, on: bool, *, admission: Callable[[], bool]
    ) -> None: ...


@dataclass
class _Camera:
    scope: MediaScope
    policy: CameraPolicy = field(default_factory=CameraPolicy)
    recording_floor: float = float("inf")
    recording_audio_floor: float = float("inf")
    upstream_privacy: object = None
    snapshot_denial: str | None = None


@dataclass(eq=False)
class _Claim:
    session_id: str
    boot_id: str
    scope: MediaScope
    kind: str
    deadline: float
    camera_kind: str | None = None
    task: asyncio.Task | None = None
    resource: Any = None
    handle: Any = None
    retired: bool = False
    cleanup: asyncio.Task | None = None
    cleanup_retries: int = 0
    cleanup_retry_at: float = 0.0
    on_released: Callable[[], None] | None = None
    failure: str | None = None
    waiters: int = 0
    possibly_sent: bool = False
    work: dict[asyncio.Task, asyncio.Event] = field(default_factory=dict)


class HomeKitController:
    def __init__(self, backend: HomeKitBackend) -> None:
        self._backend = backend
        self._lock = threading.RLock()
        self._boot: str | None = None
        self._closed = False
        self._cameras: dict[tuple, _Camera] = {}
        self._claims: dict[str, _Claim] = {}
        self._quiesced_boot = None
        self._quiesced_sources = set()
        self._privacy_generation = 0
        self._revision = 0
        self._inventory_signature = None
        self._loop: asyncio.AbstractEventLoop | None = None

    @property
    def boot_id(self) -> str | None:
        with self._lock:
            return self._boot

    @property
    def selected_keys(self) -> frozenset[tuple]:
        with self._lock:
            return frozenset(self._cameras)

    def recording_observations(self):
        """Read current policy and scope without refreshing inventory or opening media."""
        with self._lock:
            result = {}
            for entry in self._cameras.values():
                scope = entry.scope
                try:
                    self._entry(self._boot, scope)
                except HomeKitOperationError:
                    continue
                result[scope.profile_id, scope.account_generation, scope.camera_id] = (
                    scope,
                    self._permits(entry, "recording"),
                    self._permits(entry, "recording_audio"),
                )
            return result

    @property
    def pending_resources(self) -> int:
        with self._lock:
            return len(self._claims)

    @property
    def cleanup_failures(self) -> int:
        with self._lock:
            return sum(claim.failure is not None for claim in self._claims.values())

    def _owner(self) -> asyncio.AbstractEventLoop:
        loop = asyncio.get_running_loop()
        if self._loop is None:
            self._loop = loop
        elif self._loop is not loop:
            raise RuntimeError("HomeKit controller requires one owner loop")
        return loop

    def _next_privacy(self) -> int:
        self._privacy_generation += 1
        if self._privacy_generation >= 2**53:
            raise HomeKitOperationError("generation_exhausted")
        return self._privacy_generation

    def _upstream_privacy(self, scope):
        callback = getattr(self._backend, "privacy_token", None)
        if callback is None:
            return None
        try:
            return callback(scope)
        except Exception:
            return _UNKNOWN_PRIVACY

    def _permits(self, entry, permission):
        allowed = entry.policy.permits(permission)
        if allowed:
            callback = getattr(self._backend, "permission_allowed", None)
            try:
                allowed = callback is None or callback(entry.scope, permission) is True
            except Exception:
                allowed = False
        if permission == "snapshots":
            reason = None if allowed else self._snapshot_denial_reason(entry)
            if reason is not None and entry.snapshot_denial != reason:
                _LOGGER.warning("HomeKit snapshot denied by policy: %s", reason)
            entry.snapshot_denial = reason
        return allowed

    def _snapshot_denial_reason(self, entry):
        if not entry.policy.synchronized:
            return "homekit_unsynchronized"
        if not entry.policy.snapshots:
            return "homekit_snapshots_disabled"
        # Never interpolate arbitrary backend, camera or peer data into a log.
        with contextlib.suppress(Exception):
            reason = self._backend.snapshot_denial_reason(entry.scope)
            if reason in {
                "account_unavailable",
                "ring_live_disabled",
                "ring_motion_disabled",
                "source_unknown",
                "source_stale",
                "privacy_pending",
            }:
                return reason
        return "source_unknown"

    async def attach(self, boot_id: str, selected_scopes=()) -> NativeInventory:
        self._owner()
        _identifier(boot_id)
        selected = tuple(selected_scopes)
        inventory = self._backend.inventory()
        known = {camera.scope.source_key for camera in inventory.cameras}
        if len(selected) > 256 or any(not isinstance(scope, MediaScope) for scope in selected):
            raise HomeKitOperationError("invalid_selection")
        if len({scope.source_key for scope in selected}) != len(selected):
            raise HomeKitOperationError("invalid_selection")
        if any(
            scope.source_key not in known or not self._backend.scope_current(scope)
            for scope in selected
        ):
            raise HomeKitOperationError("scope_changed")
        with self._lock:
            if self._closed:
                raise HomeKitOperationError("closed")
            # An unchanged source on this boot retains its acknowledged policy,
            # recording floors and live handles. Never carry those across boots.
            previous = self._cameras if self._boot == boot_id else {}
            if self._quiesced_boot != boot_id:
                self._quiesced_boot = boot_id
                self._quiesced_sources.clear()
            self._boot = boot_id
            self._cameras = {
                scope.source_key: previous.get(scope.source_key)
                or _Camera(
                    replace(scope, privacy_generation=self._next_privacy()),
                    upstream_privacy=self._upstream_privacy(scope),
                )
                for scope in selected
            }
            claims = tuple(claim for claim in self._claims.values() if not self._valid(claim))
            for claim in claims:
                claim.retired = True
        await self._retire(claims)
        if self.boot_id != boot_id:
            raise HomeKitOperationError("boot_changed")
        return self.inventory()

    def restrict_selection(self, selected_scopes) -> None:
        """Fence deselected sources synchronously, without granting new authority."""
        selected = {scope.source_key for scope in selected_scopes}
        with self._lock:
            if not selected.intersection(self._cameras):
                self._fence()
                return
            for key in self._cameras.keys() - selected:
                del self._cameras[key]
            for claim in self._claims.values():
                if claim.scope.source_key not in selected:
                    claim.retired = True

    def inventory(self) -> NativeInventory:
        source = self._backend.inventory()
        with self._lock:
            cameras = tuple(
                replace(camera, scope=self._cameras[camera.scope.source_key].scope)
                for camera in source.cameras
                if self._boot is not None
                and camera.scope.source_key in self._cameras
                and self._backend.scope_current(camera.scope)
            )
            signature = (
                self._boot,
                source.profile_id,
                source.account_generation,
                source.complete,
                cameras,
            )
            if signature != self._inventory_signature:
                self._revision += 1
                self._inventory_signature = signature
            return NativeInventory(
                self._revision,
                cameras,
                source.complete,
                source.profile_id,
                source.account_generation,
            )

    async def update_policy(
        self, boot_id: str, scope: MediaScope, policy: CameraPolicy
    ) -> MediaScope:
        self._owner()
        if not isinstance(policy, CameraPolicy):
            raise HomeKitOperationError("invalid_policy")
        with self._lock:
            entry = self._entry(boot_id, scope)
            if entry.policy == policy:
                return entry.scope
            entry.scope = replace(scope, privacy_generation=self._next_privacy())
            if entry.policy.permits("snapshots") != policy.permits("snapshots"):
                entry.snapshot_denial = None
            entry.policy = policy
            # Shared live/legacy history is not authority to replay footage
            # captured before this recording policy epoch was admitted.
            now = self._owner().time()
            entry.recording_floor = now if self._permits(entry, "recording") else float("inf")
            entry.recording_audio_floor = (
                now if self._permits(entry, "recording_audio") else float("inf")
            )
            claims = tuple(
                claim
                for claim in self._claims.values()
                if claim.scope.source_key == scope.source_key
            )
            for claim in claims:
                claim.retired = True
            updated = entry.scope
        await self._retire(claims)
        with self._lock:
            self._entry(boot_id, updated)
        return updated

    async def reconcile(self) -> NativeInventory:
        self._owner()
        with self._lock:
            for entry in self._cameras.values():
                privacy = self._upstream_privacy(entry.scope)
                if privacy != entry.upstream_privacy:
                    entry.upstream_privacy = privacy
                    entry.snapshot_denial = None
                    entry.scope = replace(entry.scope, privacy_generation=self._next_privacy())
                    entry.policy = CameraPolicy()
                    entry.recording_floor = entry.recording_audio_floor = float("inf")
            claims = tuple(claim for claim in self._claims.values() if not self._valid(claim))
            for claim in claims:
                claim.retired = True
        await self._retire(claims)
        return self.inventory()

    def _entry(self, boot_id: str, scope: MediaScope) -> _Camera:
        if self._closed or self._boot is None or self._boot != boot_id:
            raise HomeKitOperationError("boot_changed")
        entry = self._cameras.get(scope.source_key)
        if (
            entry is None
            or entry.scope != scope
            or not self._backend.scope_current(scope)
            or entry.upstream_privacy is _UNKNOWN_PRIVACY
            or entry.upstream_privacy != self._upstream_privacy(scope)
        ):
            raise HomeKitOperationError("scope_changed")
        if self._quiesced_boot == boot_id and scope.source_key in self._quiesced_sources:
            raise HomeKitOperationError("maintenance_pending")
        return entry

    def authorize(self, boot_id: str, scope: MediaScope, permission: str) -> None:
        """Recheck selected source/privacy authority without acquiring a resource."""
        with self._lock:
            if not self._permits(self._entry(boot_id, scope), permission):
                raise HomeKitOperationError("policy_denied")

    def validate_selected_scope(self, boot_id: str, scope: MediaScope) -> None:
        with self._lock:
            self._entry(boot_id, scope)

    def recording_floor(self, boot_id: str, scope: MediaScope, *, audio: bool = False) -> float:
        with self._lock:
            entry = self._entry(boot_id, scope)
            if not self._permits(entry, "recording_audio" if audio else "recording"):
                raise HomeKitOperationError("policy_denied")
            return entry.recording_audio_floor if audio else entry.recording_floor

    def quiesce_camera(self, boot_id: str, scope: MediaScope) -> None:
        """Deny this boot permanently while preserving child metadata for reset CAS."""
        with self._lock:
            entry = self._entry(boot_id, scope)
            self._quiesced_boot = boot_id
            self._quiesced_sources.add(scope.source_key)
            entry.policy = CameraPolicy()
            for claim in self._claims.values():
                if claim.scope.source_key == scope.source_key:
                    claim.retired = True

    def fence_camera(self, boot_id: str, scope: MediaScope) -> None:
        """Revoke one camera before awaiting a durable settings operation."""
        with self._lock:
            entry = self._entry(boot_id, scope)
            entry.scope = replace(scope, privacy_generation=self._next_privacy())
            entry.policy = CameraPolicy()
            for claim in self._claims.values():
                if claim.scope.source_key == scope.source_key:
                    claim.retired = True

    def _valid(self, claim: _Claim) -> bool:
        with self._lock:
            try:
                entry = self._entry(claim.boot_id, claim.scope)
            except HomeKitOperationError:
                return False
            return (
                self._claims.get(claim.session_id) is claim
                and not claim.retired
                and self._permits(entry, _permission(claim.kind))
            )

    def _admission(self, claim: _Claim) -> bool:
        with self._lock:
            allowed = self._valid(claim)
            # Reading the loop's monotonic clock is safe in SDK callbacks.
            allowed = (
                allowed
                and self._loop is not None
                and (claim.handle is not None or self._loop.time() < claim.deadline)
            )
            if allowed and claim.kind in {"control", "siren_stop", "light_control"}:
                claim.possibly_sent = True
            return bool(allowed)

    def _camera(self, scope: MediaScope) -> NativeCamera:
        camera = next(
            (
                camera
                for camera in self._backend.inventory().cameras
                if camera.scope.source_key == scope.source_key
            ),
            None,
        )
        if camera is None:
            raise HomeKitOperationError("scope_changed")
        return camera

    def _reserve(self, boot_id, scope, kind, session_id, timeout) -> tuple[_Claim, bool]:
        loop = self._owner()
        session_id = str(uuid4()) if session_id is None else _identifier(session_id)
        with self._lock:
            entry = self._entry(boot_id, scope)
            if not self._permits(entry, _permission(kind)):
                raise HomeKitOperationError("policy_denied")
            existing = self._claims.get(session_id)
            if existing is not None:
                if (
                    existing.boot_id == boot_id
                    and existing.scope == scope
                    and existing.kind == kind
                    and not existing.retired
                ):
                    return existing, False
                raise HomeKitOperationError("session_conflict")
            claims = tuple(self._claims.values())
            if any(
                claim.retired and claim.scope.source_key == scope.source_key for claim in claims
            ):
                raise HomeKitOperationError("cleanup_pending")
            same_kind = [claim for claim in claims if claim.kind == kind]
            if kind == "live" and (
                len(same_kind) >= MAX_LIVE_TOTAL
                or sum(claim.scope.source_key == scope.source_key for claim in same_kind)
                >= MAX_LIVE_PER_CAMERA
            ):
                raise HomeKitOperationError("busy")
            if kind == "snapshot" and len(same_kind) >= MAX_SNAPSHOTS:
                raise HomeKitOperationError("busy")
            if kind in {"recording", "recording_warm"} and (
                sum(claim.scope.source_key == scope.source_key for claim in same_kind)
                >= MAX_RECORDING_PER_CAMERA
            ):
                raise HomeKitOperationError("busy")
            if kind in {"control", "siren_stop"} and len(same_kind) >= MAX_CONTROLS:
                raise HomeKitOperationError("busy")
            if kind == "light_control" and len(same_kind) >= MAX_LIGHT_CONTROLS:
                raise HomeKitOperationError("busy")
            if kind == "speaker" and len(same_kind) >= MAX_SPEAKERS:
                raise HomeKitOperationError("busy")
            claim = _Claim(session_id, boot_id, scope, kind, loop.time() + timeout)
            self._claims[session_id] = claim
            return claim, True

    async def open_live(self, boot_id: str, scope: MediaScope, *, session_id: str | None = None):
        camera = self._camera(scope)
        if not camera.capabilities.video:
            raise HomeKitOperationError("capability_unsupported")
        return await self._open(boot_id, scope, "live", session_id, camera_kind=camera.kind)

    async def open_speaker(self, boot_id: str, scope: MediaScope, *, session_id: str | None = None):
        if not self._camera(scope).capabilities.talkback:
            raise HomeKitOperationError("capability_unsupported")
        return await self._open(boot_id, scope, "speaker", session_id)

    async def open_recording(
        self, boot_id: str, scope: MediaScope, *, session_id: str | None = None, warm: bool = False
    ):
        if type(warm) is not bool:
            raise HomeKitOperationError("invalid_request")
        if not self._camera(scope).capabilities.video:
            raise HomeKitOperationError("capability_unsupported")
        return await self._open(
            boot_id, scope, "recording_warm" if warm else "recording", session_id
        )

    async def retire_recording(self, boot_id, scope, session_id):
        """Retire an exact recording claim, including late/failed acquisition."""
        with self._lock:
            claim = self._claims.get(session_id)
            if claim is None:
                return
            if (
                claim.boot_id != boot_id
                or claim.scope != scope
                or claim.kind not in {"recording", "recording_warm"}
            ):
                raise HomeKitOperationError("session_conflict")
            claim.retired = True
        await self._retire((claim,))
        with self._lock:
            if self._claims.get(session_id) is claim:
                raise HomeKitOperationError("cleanup_pending")

    async def _open(self, boot_id, scope, kind, session_id, *, camera_kind=None):
        claim, created = self._reserve(boot_id, scope, kind, session_id, ACQUIRE_SECONDS)
        if created:
            claim.camera_kind = camera_kind
            claim.task = asyncio.create_task(self._acquire(claim))
            claim.task.add_done_callback(lambda task: self._claim_done(claim, task))
        with self._lock:
            claim.waiters += 1
        try:
            return await asyncio.shield(claim.task)
        except asyncio.CancelledError:
            with self._lock:
                if claim.waiters == 1:
                    claim.retired = True
                    if claim.task.done() and claim.resource is not None:
                        self._start_cleanup(claim)
                    else:
                        claim.task.cancel()
            raise
        finally:
            with self._lock:
                claim.waiters -= 1

    async def _acquire(self, claim):
        try:
            async with asyncio.timeout(ACQUIRE_SECONDS):
                if claim.kind in {"recording", "recording_warm"}:
                    claim.resource = await self._backend.acquire_recording(
                        claim.scope,
                        admission=lambda: self._admission(claim),
                        warm=claim.kind == "recording_warm",
                    )
                else:
                    method = (
                        self._backend.acquire_live
                        if claim.kind == "live"
                        else self._backend.open_speaker
                    )
                    claim.resource = await method(
                        claim.scope, admission=lambda: self._admission(claim)
                    )
            if not self._admission(claim):
                raise HomeKitOperationError("authority_changed")
            handle = (
                NativeLiveHandle
                if claim.kind == "live"
                else NativeRecordingHandle
                if claim.kind in {"recording", "recording_warm"}
                else NativeSpeakerHandle
            )
            claim.handle = handle(self, claim)
            return claim.handle
        except BaseException as exc:
            claim.retired = True
            if claim.resource is not None:
                await settle_owned(self._start_cleanup(claim))
            else:
                self._forget(claim)
            if isinstance(exc, (asyncio.CancelledError, HomeKitOperationError)):
                raise
            if isinstance(exc, TimeoutError):
                raise HomeKitOperationError("timeout") from None
            raise HomeKitOperationError("backend_failed") from None

    async def snapshot(
        self, boot_id: str, scope: MediaScope, fresh: bool = False
    ) -> bytes | SnapshotSource:
        if type(fresh) is not bool or not self._camera(scope).capabilities.snapshot:
            raise HomeKitOperationError("capability_unsupported")
        claim, _ = self._reserve(boot_id, scope, "snapshot", None, SNAPSHOT_SECONDS)

        async def capture():
            refresh = fresh
            if fresh:
                with self._lock:
                    view = next(
                        (
                            c.handle
                            for c in self._claims.values()
                            if c.kind == "live"
                            and c.scope == scope
                            and c.handle is not None
                            and self._valid(c)
                        ),
                        None,
                    )
                if view is not None:
                    frame = await self._live_snapshot(claim, view)
                    if frame is not None:
                        return frame
                    # Never start a second freshness window or wake the camera
                    # after the viewer has closed. Allow a marked cached result.
                    refresh = False
            if not self._admission(claim):
                raise HomeKitOperationError("authority_changed")
            return await self._backend.snapshot(
                scope, fresh=refresh, admission=lambda: self._admission(claim)
            )

        return await self._once(claim, capture)

    async def _live_snapshot(self, claim, view):
        # HomeKit supplies a reason but no event timestamp. Join at the next
        # decodable boundary after authorization, never replay pre-policy history.
        # Reading the buffer independently neither advances nor renews the view.
        floor = time.monotonic()
        requested = time.time()
        deadline = floor + SNAPSHOT_FRESH_SECONDS
        while time.monotonic() < deadline and view.is_current():
            if not self._admission(claim):
                raise HomeKitOperationError("authority_changed")
            batch = await owned_thread(
                view._claim.resource.buffer.read,
                after_sequence=None,
                timeout=0,
                maximum_age=max(0.001, time.monotonic() - floor),
            )
            if batch.packets and batch.packets[0].received_at >= floor:
                if not view.is_current() or view.capture_epoch != batch.capture_epoch:
                    break
                packet = batch.packets[0]
                captured = _keyframe_time(packet, view.source_clocks)
                if captured is None or captured >= requested:
                    return SnapshotSource(
                        packet.payload,
                        "live_keyframe",
                        captured,
                        packet.received_at,
                        "sender_report" if captured is not None else "unknown",
                    )
                # This IDR was still in flight at request time.
                floor = packet.received_at + 1e-6
            await asyncio.sleep(0.05)
        return None

    async def set_control(self, boot_id: str, scope: MediaScope, control: str, on: bool) -> None:
        if (
            not isinstance(control, str)
            or control not in {"light", "siren"}
            or type(on) is not bool
        ):
            raise HomeKitOperationError("invalid_control")
        if not getattr(self._camera(scope).capabilities, control):
            raise HomeKitOperationError("capability_unsupported")
        # A scene may use all light slots, and two starts may still be waiting
        # for the SDK. Neither should use up the bounded Stop allowance.
        kind = "control" if on else "siren_stop"
        if control == "light":
            kind = "light_control"
        claim, _ = self._reserve(boot_id, scope, kind, None, CONTROL_SECONDS)
        await self._once(
            claim,
            lambda: self._backend.set_control(
                scope, control, on, admission=lambda: self._admission(claim)
            ),
        )

    async def _once(self, claim, operation):
        async def run():
            try:
                async with asyncio.timeout(max(0, claim.deadline - self._owner().time())):
                    result = await operation()
                if not self._admission(claim):
                    raise HomeKitOperationError(
                        "authority_changed", possibly_sent=claim.possibly_sent
                    )
                if claim.kind == "snapshot":
                    image = result.data if isinstance(result, SnapshotSource) else result
                    if not isinstance(image, bytes) or not 0 < len(image) <= MAX_SNAPSHOT_BYTES:
                        raise HomeKitOperationError("invalid_snapshot")
                return result
            except asyncio.CancelledError:
                raise
            except HomeKitOperationError as exc:
                # Admission checks run while a light waits, before any setter.
                # These service errors prove that no physical handoff occurred;
                # do not relabel them uncertain merely because authority was read.
                unsent_light = (
                    claim.kind == "light_control"
                    and not exc.possibly_sent
                    and exc.code
                    in {
                        "lighting_timeout",
                        "lighting_busy",
                        "lighting_unavailable",
                        "control_superseded",
                    }
                )
                raise HomeKitOperationError(
                    exc.code,
                    str(exc),
                    possibly_sent=exc.possibly_sent or claim.possibly_sent and not unsent_light,
                ) from None
            except Exception as exc:
                raise HomeKitOperationError(
                    "timeout" if isinstance(exc, TimeoutError) else "backend_failed",
                    possibly_sent=claim.possibly_sent,
                ) from None
            finally:
                self._forget(claim)

        claim.task = asyncio.create_task(run())
        claim.task.add_done_callback(lambda task: self._claim_done(claim, task))
        try:
            return await asyncio.shield(claim.task)
        except asyncio.CancelledError:
            claim.retired = True
            claim.task.cancel()
            raise

    def _claim_done(self, claim, task):
        # A task cancelled before its first step never enters its try/finally.
        # It cannot own a backend resource yet, so retire that reservation here.
        _observe(task)
        if claim.resource is None:
            self._forget(claim)

    def _begin_work(self, claim):
        task = asyncio.current_task()
        with self._lock:
            if not self._valid(claim):
                raise HomeKitOperationError("authority_changed")
            if task in claim.work or len(claim.work) >= MAX_HANDLE_WORK:
                raise HomeKitOperationError("busy")
            claim.work[task] = asyncio.Event()
        return task

    def _finish_work(self, claim, task):
        with self._lock:
            finished = claim.work.pop(task, None)
            if finished is not None:
                finished.set()

    def defer_until_view_released(self, key, notify: Callable[[], None]) -> bool:
        """Protect a native live handle even when it has no HAP slot."""
        with self._lock:
            for claim in self._claims.values():
                scope = claim.scope
                if claim.kind == "live" and (scope.profile_id, scope.camera_id) == key:
                    claim.on_released = notify
                    return True
        return False

    def _forget(self, claim):
        with self._lock:
            if self._claims.get(claim.session_id) is claim:
                self._claims.pop(claim.session_id)
                if claim.on_released is not None:
                    claim.on_released()

    def _start_cleanup(self, claim, *, retry=False) -> asyncio.Task:
        with self._lock:
            if (
                claim.cleanup is not None
                and claim.cleanup.done()
                and (claim.cleanup.cancelled() or claim.cleanup.exception() is not None)
                and (
                    retry
                    or claim.kind in {"recording", "recording_warm"}
                    or asyncio.get_running_loop().time() >= claim.cleanup_retry_at
                )
            ):
                # Explicit owner retries can proceed immediately. Repeated
                # reconciliation backs off and never replaces an in-flight close.
                claim.cleanup = None
            if claim.cleanup is None:
                claim.retired = True
                claim.cleanup = asyncio.create_task(self._cleanup(claim))
                claim.cleanup.add_done_callback(_observe)
            return claim.cleanup

    async def _cleanup(self, claim):
        try:
            work = tuple(
                (task, finished)
                for task, finished in claim.work.items()
                if task is not asyncio.current_task()
            )
            for task, _ in work:
                task.cancel()
            if work:
                # Join the owned method, not the caller's entire task: its outer
                # finally block may itself await handle.close().
                await settle_owned(asyncio.gather(*(finished.wait() for _, finished in work)))
            if claim.resource is not None:
                if claim.kind in {"live", "recording", "recording_warm"}:
                    await owned_thread(claim.resource.close)
                else:
                    await claim.resource.close()
        except BaseException:
            claim.failure = "cleanup_failed"
            claim.cleanup_retry_at = asyncio.get_running_loop().time() + min(
                8.0, 0.25 * 2**claim.cleanup_retries
            )
            claim.cleanup_retries = min(5, claim.cleanup_retries + 1)
            raise HomeKitOperationError("cleanup_failed") from None
        claim.failure = None
        self._forget(claim)

    async def _retire(self, claims, *, retry=False):
        tasks = []
        for claim in claims:
            claim.retired = True
            if claim.resource is not None and claim.task is not None and claim.task.done():
                tasks.append(self._start_cleanup(claim, retry=retry))
            elif claim.task is not None:
                claim.task.cancel()
                tasks.append(claim.task)
        if tasks:
            waiter = asyncio.create_task(_join(tasks))
            try:
                done, _ = await asyncio.wait((waiter,), timeout=CLEANUP_SECONDS)
                if not done:
                    waiter.add_done_callback(_observe)
                    raise HomeKitOperationError("cleanup_pending")
                errors = waiter.result()
                if any(
                    isinstance(error, HomeKitOperationError) and error.code == "cleanup_failed"
                    for error in errors
                ):
                    raise HomeKitOperationError("cleanup_failed")
            except asyncio.CancelledError:
                waiter.add_done_callback(_observe)
                raise

    def fence(self) -> None:
        """Synchronously revoke local selection before waiting for persistence/cleanup."""
        self._fence()

    def _fence(self, boot_id: str | None = None):
        with self._lock:
            if boot_id is not None and boot_id != self._boot:
                raise HomeKitOperationError("boot_changed")
            self._boot = None
            self._cameras.clear()
            claims = tuple(self._claims.values())
            for claim in claims:
                claim.retired = True
            return claims

    async def detach(self, boot_id: str | None = None) -> None:
        self._owner()
        await self._retire(self._fence(boot_id), retry=True)

    async def close(self) -> None:
        with self._lock:
            self._closed = True
        await self.detach()


def _keyframe_time(packet, clocks):
    """Map the actual frame to a recent video sender report in the same epoch."""
    now = time.time()
    for clock in clocks:
        if clock.kind != "video" or clock.capture_epoch != packet.capture_epoch:
            continue
        delta = (packet.rtp_timestamp - clock.rtp_timestamp) / 90000
        if abs(delta) > 30 or abs(packet.received_at - clock.received_at - delta) > 1:
            continue
        captured = clock.sender_ntp / 2**32 - 2_208_988_800 + delta
        # Resolve the NTP era only for plausible wall clocks. Ring may instead
        # supply a relative time, which is not evidence of a capture date.
        captured += round((now - captured) / 2**32) * 2**32
        if 0 <= now - captured <= 30:
            return captured
    return None


class NativeLiveHandle:
    _recording = False
    _audio_permission = "live_audio"

    def __init__(self, controller: HomeKitController, claim: _Claim):
        self._controller, self._claim = controller, claim
        self._cursor = None
        self._capture_epoch = None
        self._reading = asyncio.Lock()
        self._audio_cursor = self._audio_epoch = None
        self._audio_reading = asyncio.Lock()

    @property
    def camera_kind(self):
        return self._claim.camera_kind

    @property
    def capture_epoch(self):
        resource = self._claim.resource
        return resource.buffer.capture_epoch if resource is not None else None

    @property
    def session_id(self):
        return self._claim.session_id

    @property
    def diagnostic_trace(self):
        # Recording has its own privacy/demand ownership and is outside the
        # explicit live-view diagnostic lease.
        if self._recording:
            return None
        return getattr(self._claim.resource, "diagnostic_trace", None)

    @property
    def scope(self):
        return self._claim.scope

    def is_current(self):
        resource = self._claim.resource
        return self._controller._valid(self._claim) and bool(resource.is_current())

    def observe_live(self, observer):
        attach = getattr(self._claim.resource, "observe_live", None)
        if not self._recording and attach is not None and self.is_current():
            return attach(observer)
        return None

    def offline_video_silence(self) -> float | None:
        probe = getattr(self._claim.resource, "offline_silence_callback", None)
        if not self._recording and probe is not None and self.is_current():
            return probe()
        return None

    @property
    def source_clocks(self):
        if not self.is_current():
            raise HomeKitOperationError("authority_changed")
        callback = getattr(self._claim.resource, "source_clock_callback", None)
        clocks = callback() if callback is not None else ()
        if not self.is_current():
            raise HomeKitOperationError("authority_changed")
        return tuple(item for item in clocks if item.capture_epoch == self.capture_epoch)

    async def read_audio(self, *, timeout: float = 0.25) -> BufferRead:
        if type(timeout) not in {int, float} or not 0 <= timeout <= MAX_READ_SECONDS:
            raise HomeKitOperationError("invalid_timeout")
        if self._audio_reading.locked():
            raise HomeKitOperationError("busy")
        task = self._controller._begin_work(self._claim)
        try:
            async with self._audio_reading:
                self._controller.authorize(self._claim.boot_id, self.scope, self._audio_permission)
                if not self.is_current():
                    raise HomeKitOperationError("authority_changed")
                buffer = getattr(self._claim.resource, "original_audio_buffer", None)
                if buffer is None:
                    raise HomeKitOperationError("audio_unavailable")
                batch = await owned_thread(
                    buffer.read, after_sequence=self._audio_cursor, timeout=timeout
                )
                self._controller.authorize(self._claim.boot_id, self.scope, self._audio_permission)
                if not self.is_current():
                    raise HomeKitOperationError("authority_changed")
                epoch = self.capture_epoch
                if batch.capture_epoch != epoch:
                    self._audio_cursor, self._audio_epoch = None, epoch
                    return BufferRead((), True, epoch)
                changed = self._audio_epoch is not None and self._audio_epoch != epoch
                self._audio_epoch = epoch
                if batch.packets:
                    self._audio_cursor = batch.packets[-1].sequence
                packets = batch.packets
                if self._recording:
                    floor = self._controller.recording_floor(
                        self._claim.boot_id, self.scope, audio=True
                    )
                    packets = tuple(packet for packet in packets if packet.received_at > floor)
                return BufferRead(packets, batch.resynchronized or changed, epoch)
        finally:
            self._controller._finish_work(self._claim, task)

    async def read(self, *, timeout: float = 0.25) -> BufferRead:
        if type(timeout) not in {int, float} or not 0 <= timeout <= MAX_READ_SECONDS:
            raise HomeKitOperationError("invalid_timeout")
        if self._reading.locked():
            raise HomeKitOperationError("busy")
        task = self._controller._begin_work(self._claim)
        try:
            async with self._reading:
                if not self.is_current():
                    raise HomeKitOperationError("authority_changed")
                if self._recording:
                    self._controller.authorize(self._claim.boot_id, self.scope, "recording")
                read_options = {"after_sequence": self._cursor, "timeout": timeout}
                if not self._recording:
                    read_options["maximum_age"] = LIVE_VIDEO_MAX_AGE
                batch = await owned_thread(self._claim.resource.buffer.read, **read_options)
                if not self.is_current():
                    raise HomeKitOperationError("authority_changed")
                if self._recording and batch.capture_epoch != self.capture_epoch:
                    self._cursor, self._capture_epoch = None, self.capture_epoch
                    return BufferRead((), True, self._capture_epoch)
                epoch_changed = (
                    self._capture_epoch is not None and self._capture_epoch != batch.capture_epoch
                )
                self._capture_epoch = batch.capture_epoch
                if epoch_changed:
                    self._cursor = None
                if batch.packets:
                    self._cursor = batch.packets[-1].sequence
                if self._recording:
                    floor = self._controller.recording_floor(self._claim.boot_id, self.scope)
                    return BufferRead(
                        tuple(
                            packet
                            for packet in batch.packets
                            if packet.stream is MediaStreamKind.VIDEO and packet.received_at > floor
                        ),
                        batch.resynchronized or epoch_changed,
                        batch.capture_epoch,
                    )
                entry = self._controller._cameras[self.scope.source_key]
                audio = (
                    self._controller._permits(entry, "live_audio")
                    and self._controller._camera(self.scope).capabilities.audio
                )
                return BufferRead(
                    tuple(
                        packet
                        for packet in batch.packets
                        if audio or packet.stream is MediaStreamKind.VIDEO
                    ),
                    batch.resynchronized or epoch_changed,
                    batch.capture_epoch,
                )
        finally:
            self._controller._finish_work(self._claim, task)

    def reset_video_reader(self) -> None:
        """Rejoin a fresh IDR after a live batch ages during conversion."""
        if self._recording:
            raise HomeKitOperationError("invalid_request")
        if self._reading.locked():
            raise HomeKitOperationError("busy")
        if not self.is_current():
            raise HomeKitOperationError("authority_changed")
        self._cursor = None

    async def request_keyframe(self, *, capture_epoch: int) -> bool:
        if self._recording or type(capture_epoch) is not int or capture_epoch < 0:
            raise HomeKitOperationError("invalid_request")
        task = self._controller._begin_work(self._claim)
        try:
            self._controller.authorize(self._claim.boot_id, self.scope, "streaming")
            if not self.is_current() or capture_epoch != self.capture_epoch:
                raise HomeKitOperationError("authority_changed")
            callback = getattr(self._claim.resource, "request_keyframe", None)
            if callback is None:
                return False
            result = await owned_thread(callback, capture_epoch)
            self._controller.authorize(self._claim.boot_id, self.scope, "streaming")
            if not self.is_current() or capture_epoch != self.capture_epoch:
                raise HomeKitOperationError("authority_changed")
            return bool(result)
        finally:
            self._controller._finish_work(self._claim, task)

    async def renew(self) -> bool:
        return await _resource_call(self._controller, self._claim, "renew", threaded=True)

    async def close(self) -> None:
        await self._controller._retire((self._claim,), retry=True)


class NativeRecordingHandle(NativeLiveHandle):
    """Recording-only source access; no streaming or live-audio authority."""

    _recording = True
    _audio_permission = "recording_audio"

    @property
    def video_configuration(self):
        if not self.is_current():
            raise HomeKitOperationError("authority_changed")
        callback = getattr(self._claim.resource, "video_configuration_callback", None)
        result = callback() if callback is not None else None
        if not self.is_current() or (result is not None and result[0] != self.capture_epoch):
            raise HomeKitOperationError("authority_changed")
        return result


class NativeSpeakerHandle:
    def __init__(self, controller: HomeKitController, claim: _Claim):
        self._controller, self._claim = controller, claim

    @property
    def session_id(self):
        return self._claim.session_id

    @property
    def scope(self):
        return self._claim.scope

    async def write(self, payload: bytes) -> None:
        if not isinstance(payload, bytes) or len(payload) != MAX_TALKBACK_PCM_FRAME_BYTES:
            raise HomeKitOperationError("invalid_pcm")
        await _resource_call(self._controller, self._claim, "write", payload)

    async def wait_ready(self, timeout: float) -> bool:
        if type(timeout) not in {int, float} or not 0 < timeout <= ACQUIRE_SECONDS:
            raise HomeKitOperationError("invalid_timeout")
        return await _resource_call(self._controller, self._claim, "wait_ready", timeout)

    async def renew(self) -> bool:
        return await _resource_call(self._controller, self._claim, "renew")

    async def close(self) -> None:
        await self._controller._retire((self._claim,), retry=True)


async def _resource_call(controller, claim, method, *args, threaded=False):
    task = controller._begin_work(claim)
    try:
        if not controller._valid(claim):
            raise HomeKitOperationError("authority_changed")
        call = getattr(claim.resource, method)
        result = await owned_thread(call, *args) if threaded else await call(*args)
        if not controller._valid(claim):
            raise HomeKitOperationError("authority_changed")
        return result
    finally:
        controller._finish_work(claim, task)


async def _join(tasks):
    return await asyncio.gather(*tasks, return_exceptions=True)


def _observe(task):
    if not task.cancelled():
        with contextlib.suppress(asyncio.CancelledError, Exception):
            task.exception()


def _identifier(value):
    try:
        if isinstance(value, str) and str(UUID(value)) == value:
            return value
    except ValueError:
        pass
    raise HomeKitOperationError("invalid_session")


def _permission(kind):
    return {
        "live": "streaming",
        "recording": "recording",
        "recording_warm": "recording",
        "snapshot": "snapshots",
        "speaker": "talkback",
        "control": "controls",
        "siren_stop": "controls",
        "light_control": "controls",
    }[kind]
