"""Service-wide, monotonic admission for physical Ring receiver attempts."""

from __future__ import annotations

import math
import threading
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass

from halo_server.media.leases import DEFAULT_POLICIES, LeasePurpose

MAX_ATTEMPTS = 3
MAX_LIFETIME = DEFAULT_POLICIES[LeasePurpose.HOMEKIT_LIVE].maximum_lifetime
CLEANUP_QUARANTINE = 30.0


class SourceBudgetExceeded(RuntimeError):
    def __init__(self, reason: str):
        self.reason = reason
        super().__init__(reason)


@dataclass(frozen=True, eq=False)
class SourceReservation:
    camera_id: str
    started: float
    deadline: float


class SourceBudget:
    """Charge each start and reserve source time until confirmed cleanup.

    Rolling windows outlive individual leases, supervisors and capture objects.
    In-flight reservations count at their full possible duration so concurrent
    opens cannot all spend the same remaining allowance.
    """

    def __init__(
        self,
        *,
        attempts: int = MAX_ATTEMPTS,
        lifetime: float = MAX_LIFETIME,
        camera_starts_per_minute: int = 6,
        total_starts_per_minute: int = 24,
        camera_seconds_per_hour: float = 1200,
        total_seconds_per_hour: float = 7200,
        clock: Callable[[], float] = time.monotonic,
    ):
        for count in (attempts, camera_starts_per_minute, total_starts_per_minute):
            if type(count) is not int or count <= 0:
                raise ValueError("source counts must be positive integers")
        for duration in (lifetime, camera_seconds_per_hour, total_seconds_per_hour):
            if type(duration) not in (float, int) or not math.isfinite(duration) or duration <= 0:
                raise ValueError("source durations must be finite and positive")
        if attempts > MAX_ATTEMPTS or lifetime > MAX_LIFETIME:
            raise ValueError("source limits cannot exceed the receiver safety ceiling")
        self.attempts = attempts
        self._lifetime = lifetime
        self._camera_starts = camera_starts_per_minute
        self._total_starts = total_starts_per_minute
        self._camera_seconds = camera_seconds_per_hour
        self._total_seconds = total_seconds_per_hour
        self._clock = clock
        self._lock = threading.Lock()
        self._active: dict[str, SourceReservation] = {}
        self._quarantine: dict[SourceReservation, float] = {}
        self._starts: deque[tuple[SourceReservation, float]] = deque()
        self._closed: deque[tuple[str, float, float]] = deque()

    def _start(self, grant: SourceReservation, now: float) -> None:
        while self._starts and self._starts[0][1] <= now - 60:
            self._starts.popleft()
        count = sum(source.camera_id == grant.camera_id for source, _ in self._starts)
        if count >= self._camera_starts:
            raise SourceBudgetExceeded("source_camera_start_limit")
        if len(self._starts) >= self._total_starts:
            raise SourceBudgetExceeded("source_total_start_limit")
        self._starts.append((grant, now))

    def reserve(self, camera_id: str, *, deadline: float | None = None) -> SourceReservation:
        with self._lock:
            now = self._clock()
            self._expire_locked(now)
            if camera_id in self._active:
                raise SourceBudgetExceeded("source_cleanup_pending")
            if deadline is not None and deadline <= now:
                raise SourceBudgetExceeded("source_lifetime_limit")
            floor = now - 3600
            while self._closed and self._closed[0][2] <= floor:
                self._closed.popleft()
            camera_left, total_left = self._camera_seconds, self._total_seconds
            for camera, started, ended in self._closed:
                used = ended - max(started, floor)
                total_left -= used
                if camera == camera_id:
                    camera_left -= used
            for active in self._active.values():
                total_left -= max(active.deadline, now) - max(active.started, floor)
            if camera_left <= 0:
                raise SourceBudgetExceeded("source_camera_time_limit")
            if total_left <= 0:
                raise SourceBudgetExceeded("source_total_time_limit")
            end = now + min(self._lifetime, camera_left, total_left)
            if deadline is not None:
                end = min(end, deadline)
            grant = SourceReservation(camera_id, now, end)
            self._start(grant, now)
            self._active[camera_id] = grant
            return grant

    def admit(self, grant: SourceReservation, *, retry: bool) -> None:
        with self._lock:
            now = self._clock()
            if self._active.get(grant.camera_id) is not grant or grant in self._quarantine:
                raise SourceBudgetExceeded("source_cleanup_pending")
            if now >= grant.deadline:
                raise SourceBudgetExceeded("source_lifetime_limit")
            if not retry:
                # Advance the current attempt's provisional charge from queue
                # to local offer to Ring signaling, preserving earlier retries.
                for i in range(len(self._starts) - 1, -1, -1):
                    if self._starts[i][0] is grant:
                        del self._starts[i]
                        break
            self._start(grant, now)

    def quarantine(self, grant: SourceReservation) -> None:
        """Bound an uncertain receipt only after the physical owner exits.

        The service-wide budget keeps the barrier in place even when an
        inventory update replaces the original camera object.
        """
        with self._lock:
            if self._active.get(grant.camera_id) is grant:
                self._quarantine.setdefault(grant, self._clock() + CLEANUP_QUARANTINE)

    def _expire_locked(self, now: float) -> None:
        # Deadlines are inserted in monotonic order. Drain before every debit
        # so the rolling window stays ordered even after a long idle period.
        for grant, until in tuple(self._quarantine.items()):
            if until > now:
                break
            del self._quarantine[grant]
            if self._active.get(grant.camera_id) is grant:
                del self._active[grant.camera_id]
                self._closed.append((grant.camera_id, grant.started, until))

    def pending(self, grant: SourceReservation) -> bool:
        with self._lock:
            self._expire_locked(self._clock())
            return self._active.get(grant.camera_id) is grant

    def release(self, grant: SourceReservation) -> None:
        with self._lock:
            now = self._clock()
            self._expire_locked(now)
            if self._active.get(grant.camera_id) is grant and grant not in self._quarantine:
                del self._active[grant.camera_id]
                self._closed.append((grant.camera_id, grant.started, now))
