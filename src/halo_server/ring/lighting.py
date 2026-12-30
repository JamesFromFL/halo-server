"""Target-scoped lighting reservations per authenticated Ring client.

Camera, hub and group writes share this object across the daemon and Ring loops.
The owner retains its token until the actual operation retires, even when its
consumer cancels. A retired token can never release a newer operation.
"""

from __future__ import annotations

import asyncio
import contextlib
import math
import threading
from dataclasses import dataclass

# Bounded even across membership churn. Cover all 8192 group members plus
# groups, hub identities and per-location invalidation markers.
MAX_LIGHTING_TARGETS = 12288
MAX_LIGHTING_WAITERS = 64


class LightingRetiredError(RuntimeError):
    """The authenticated client owning this reservation has retired."""


@dataclass(frozen=True, slots=True)
class LightingScope:
    """Explicit targets plus directional fences for unverified hub membership.

    Two physical lights are independent. A REST group containing unverified
    members may affect any hub light at its location, and vice versa. Neither
    the bridge REST ID nor a numeric-looking hub zid proves membership.
    """

    reads: frozenset[tuple[str, str]]
    writes: frozenset[tuple[str, str]]
    camera: bool = False

    @classmethod
    def camera_light(cls, camera_id):
        if type(camera_id) is not str or not 0 < len(camera_id) <= 128:
            raise ValueError("Invalid lighting target")
        keys = frozenset({("rest", camera_id)})
        return cls(keys, keys, camera=True)

    @classmethod
    def physical(cls, location_id, device_id):
        key = ("lamp", device_id)
        return cls(
            frozenset({key, ("group-write", location_id)}),
            frozenset({key, ("lamp-write", location_id)}),
        )

    @classmethod
    def group(cls, location_id, group_key, member_ids, *, unresolved):
        keys = frozenset({("group", group_key), *(("rest", member) for member in member_ids)})
        if unresolved:
            return cls(keys | {("lamp-write", location_id)}, keys | {("group-write", location_id)})
        return cls(keys, keys)

    def conflicts(self, other):
        # Retain the SDK's single camera writer. Its existing per-camera
        # waiters recheck authority and deadline before any delayed handoff.
        return (
            other is None or self.camera and other.camera or not self.reads.isdisjoint(other.writes)
        )


@dataclass(eq=False)
class LightingToken:
    sent: bool = False
    sent_revision: int | None = None
    acknowledged_revision: int | None = None


class LightingReservation:
    def __init__(self):
        self._lock = threading.Lock()
        self._active: dict[LightingToken, LightingScope | None] = {}
        self._retired = False
        self._revision = 0
        self._global_revision = 0
        self._target_revisions = {}
        self._waiters = set()
        self._observers = set()

    def _busy_locked(self, scope):
        return (
            bool(self._active)
            if scope is None
            else any(scope.conflicts(active) for active in self._active.values())
        )

    def try_acquire(self, camera_id=None, *, scope=None):
        if camera_id is not None:
            if scope is not None:
                raise ValueError("Ambiguous lighting target")
            scope = LightingScope.camera_light(camera_id)
        with self._lock:
            if self._retired or self._busy_locked(scope):
                return None
            token = LightingToken()
            self._active[token] = scope
            return token

    def valid(self, token):
        with self._lock:
            return not self._retired and token in self._active

    def mark_sent(self, token):
        with self._lock:
            if self._retired or token not in self._active:
                return False
            if not token.sent:
                token.sent = True
                self._mutated_locked(self._active[token])
                token.sent_revision = self._revision
            return True

    def acknowledge(self, token):
        """Fence inventory GETs begun before this write completed."""
        with self._lock:
            if self._retired or token not in self._active or not token.sent:
                return None
            if token.acknowledged_revision is None:
                self._mutated_locked(self._active[token])
                token.acknowledged_revision = self._revision
            return token.acknowledged_revision

    def _mutated_locked(self, scope):
        self._revision += 1
        if (
            scope is None
            or len(self._target_revisions) + len(scope.writes.difference(self._target_revisions))
            > MAX_LIGHTING_TARGETS
        ):
            # Never evict a target and accidentally resurrect an old receipt.
            self._global_revision = self._revision
            self._target_revisions.clear()
        else:
            self._target_revisions.update(dict.fromkeys(scope.writes, self._revision))

    def observation_current(self, revision, camera_id):
        if type(camera_id) is not str or not 0 < len(camera_id) <= 128:
            return False
        return self.current(revision, LightingScope.camera_light(camera_id))

    def current(self, revision, scope):
        """Validate a GET or socket receipt against mutations of its targets."""
        with self._lock:
            # A camera setter can still be running on Ring's loop after the
            # caller timed out. Hide reads of that light until it retires.
            # Camera writes serialize globally, but observations do not.
            if scope.camera and any(
                token.sent and token.acknowledged_revision is None and active == scope
                for token, active in self._active.items()
            ):
                return False
            return (
                not self._retired
                and type(revision) is int
                and self._global_revision <= revision <= self._revision
                and all(self._target_revisions.get(key, 0) <= revision for key in scope.reads)
            )

    def read_revision(self, scope, *, owner=None):
        """Fence reads begun during another overlapping mutation."""
        with self._lock:
            if self._retired or any(
                token is not owner and token.sent and scope.conflicts(active)
                for token, active in self._active.items()
            ):
                return None
            return self._revision

    def observe_releases(self, callback):
        """Notify the monitor when an overlapping readback can safely start."""
        with self._lock:
            self._observers.add(callback)

        def remove():
            with self._lock:
                self._observers.discard(callback)

        return remove

    async def wait_available(self, timeout, *, camera_id=None):
        """Wait for a chance to acquire, never receive ownership implicitly.

        Callers must retry try_acquire with their own deadline and fresh guards.
        Cancellation/timeout only removes a notification: no command is queued
        here, and no token can be stranded by a canceled or closed event loop.
        """
        if (
            type(timeout) not in (int, float)
            or not 0 < timeout <= 2**53 - 1
            or not math.isfinite(timeout)
        ):
            return False
        scope = LightingScope.camera_light(camera_id) if camera_id is not None else None
        loop = asyncio.get_running_loop()
        future = loop.create_future()
        waiter = loop, future
        with self._lock:
            if self._retired:
                raise LightingRetiredError("Lighting client has retired")
            if not self._busy_locked(scope):
                return True
            if len(self._waiters) >= MAX_LIGHTING_WAITERS:
                return False
            self._waiters.add(waiter)
        try:
            try:
                async with asyncio.timeout(timeout):
                    await future
            except TimeoutError:
                return False
            with self._lock:
                if self._retired:
                    raise LightingRetiredError("Lighting client has retired")
            return True
        finally:
            with self._lock:
                self._waiters.discard(waiter)

    def _wake(self, waiters):
        for loop, future in waiters:

            def notify(target=future):
                if not target.done():
                    target.set_result(None)

            try:
                loop.call_soon_threadsafe(notify)
            except RuntimeError:
                # A closed consumer loop cannot own a reservation token.
                with self._lock:
                    self._waiters.discard((loop, future))

    @property
    def revision(self):
        with self._lock:
            return self._revision

    def release(self, token):
        with self._lock:
            if token not in self._active:
                return
            scope = self._active.pop(token)
            # The SDK can apply a camera write and lose the response. Fence
            # overlapping GETs on every exit, without manufacturing an ACK
            # or triggering the success-only confirmation path.
            if (
                scope is not None
                and scope.camera
                and token.sent
                and token.acknowledged_revision is None
                and not self._retired
            ):
                self._mutated_locked(scope)
            waiters = tuple(self._waiters)
            observers = tuple(self._observers) if token.sent and not self._retired else ()
        self._wake(waiters)
        for callback in observers:
            with contextlib.suppress(RuntimeError):
                callback(scope)

    def retire(self):
        with self._lock:
            self._retired = True
            self._observers.clear()
            waiters = tuple(self._waiters)
        self._wake(waiters)


_CLIENT_LOCK = threading.Lock()


def client_lighting(client):
    """Lazy attachment also supports injected session clients used by tests."""
    with _CLIENT_LOCK:
        reservation = getattr(client, "lighting_reservation", None)
        if reservation is None:
            reservation = LightingReservation()
            client.lighting_reservation = reservation
        if not isinstance(reservation, LightingReservation):
            raise TypeError("Invalid client lighting reservation")
        return reservation
