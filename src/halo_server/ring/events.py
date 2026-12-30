"""Normalized, supervised Ring push-event delivery."""

from __future__ import annotations

import asyncio
import concurrent.futures
import json
import logging
import math
import random
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from ring_doorbell.const import (
    KIND_DING,
    KIND_MOTION,
    PUSH_ACTION_DING,
    PUSH_ACTION_MOTION,
    PUSH_NOTIFICATION_DING,
    PUSH_NOTIFICATION_MOTION,
)

from halo_server.ring.auth_refresh import RingSignInRequired
from halo_server.ring.push_health import PushHealth

_log = logging.getLogger(__name__)

RECONNECT_MIN = 1.0
RECONNECT_MAX = 30.0
MAX_RECONNECTS = 3
PROBE_INTERVAL = 60.0
PROBE_MAX = 300.0
STABLE_CONNECTION = 300.0
TRANSPORT_TIMEOUT = 45.0
REGISTRATION_TIMEOUT = 30.0
MONITOR_INTERVAL = 2.0
STOP_TIMEOUT = 5.0
STOP_RETRY_TIMEOUT = 30.0
FINAL_STOP_TIMEOUT = 7.0
START_TIMEOUT = 5.0


class EventConnectionState(StrEnum):
    """Connection state exposed to the daemon API and TUI."""

    OFFLINE = "offline"
    CONNECTING = "connecting"
    CONNECTED = "connected"


class RingEventType(StrEnum):
    """Stable Halo event names independent of Ring's wire terminology."""

    MOTION = "motion"
    DOORBELL = "doorbell"
    OTHER = "other"


_MOTION_SOURCE_KINDS = frozenset(
    kind.casefold() for kind in (KIND_MOTION, PUSH_ACTION_MOTION, PUSH_NOTIFICATION_MOTION)
)
_DOORBELL_SOURCE_KINDS = frozenset(
    kind.casefold() for kind in (KIND_DING, PUSH_ACTION_DING, PUSH_NOTIFICATION_DING)
)


class EventNormalizationError(ValueError):
    """Raised when an incoming Ring event lacks its required identity."""


@dataclass(frozen=True)
class NormalizedRingEvent:
    """Serializable Ring event passed into Halo's incident layer."""

    event_id: str
    camera_id: str
    camera_name: str
    camera_kind: str
    type: RingEventType
    source_kind: str
    source_state: str
    occurred_at: float
    received_at: float
    source_expires_in: float | None
    is_update: bool

    def remaining_seconds(self, *, wall_now: float, now: float) -> float:
        """Map Ring's creation time and TTL to a bounded local incident window."""
        # Receipt is monotonic, creation is UTC. Both ages include local queueing,
        # so subtract only the larger one. Small positive clock skew cannot add TTL.
        age = wall_now - self.occurred_at
        queued = now - self.received_at
        if age < -5 or queued < 0 or self.occurred_at <= 0:
            return 0.0
        lifetime = 30.0 if self.source_expires_in is None else min(self.source_expires_in, 30.0)
        return max(0.0, lifetime - max(age, queued))


def normalize_ring_event(
    event: Any,
    *,
    clock: Callable[[], float] = time.monotonic,
) -> NormalizedRingEvent:
    """Convert a ring-doorbell event into Halo's stable internal contract."""
    event_id = _required_identifier(event, "id", "event")
    camera_id = _required_identifier(event, "doorbot_id", "camera")
    source_kind = _required_text(event, "kind").casefold()
    occurred_at = _finite_number(getattr(event, "now", None), "event timestamp")
    received_at = _finite_number(clock(), "receipt timestamp")
    expires = getattr(event, "expires_in", None)
    source_expires_in = (
        None if expires is None else _finite_number(expires, "source expiry duration")
    )
    if source_expires_in is not None and source_expires_in < 0:
        raise EventNormalizationError("source expiry duration must be non-negative")

    if source_kind in _MOTION_SOURCE_KINDS:
        event_type = RingEventType.MOTION
    elif source_kind in _DOORBELL_SOURCE_KINDS:
        event_type = RingEventType.DOORBELL
    else:
        event_type = RingEventType.OTHER

    return NormalizedRingEvent(
        event_id=event_id,
        camera_id=camera_id,
        camera_name=str(getattr(event, "device_name", "") or ""),
        camera_kind=str(getattr(event, "device_kind", "") or ""),
        type=event_type,
        source_kind=source_kind,
        source_state=str(getattr(event, "state", "") or ""),
        occurred_at=occurred_at,
        received_at=received_at,
        source_expires_in=source_expires_in,
        is_update=bool(getattr(event, "is_update", False)),
    )


class EventListener:
    """Supervise Ring FCM events on the authenticated client's event loop."""

    def __init__(
        self,
        client,
        on_event: Callable[[NormalizedRingEvent], None],
        on_state: Callable[[EventConnectionState], None] | None = None,
        *,
        credentials: dict[str, Any] | None = None,
        credentials_updated_callback: Callable[[dict[str, Any]], None] | None = None,
    ) -> None:
        self._client = client
        self._on_event = on_event
        self._on_state = on_state
        self._stop = threading.Event()
        self._final_stop = threading.Event()
        self._registration: tuple[asyncio.AbstractEventLoop, asyncio.Timeout] | None = None
        self._lock = threading.Lock()
        self._future: concurrent.futures.Future | None = None
        self._state = EventConnectionState.OFFLINE
        self._health = PushHealth()
        self._receiver_owner: object | None = None
        self._startup_ready = threading.Event()
        self._startup_error: BaseException | None = None
        self._credentials = (
            _copy_event_credentials(credentials) if credentials is not None else None
        )
        self._credentials_updated_callback = credentials_updated_callback

    @property
    def state(self) -> EventConnectionState:
        with self._lock:
            return self._state

    @property
    def running(self) -> bool:
        with self._lock:
            return self._future is not None and not self._future.done()

    def diagnostics(self) -> dict:
        """Report transport separately from registration and event delivery."""
        return {"transport": self.state.value, **self._health.snapshot()}

    def start(self) -> concurrent.futures.Future:
        """Start listening without blocking; repeated calls are idempotent."""
        with self._lock:
            if self._future is not None and not self._future.done():
                return self._future
            self._stop.clear()
            self._final_stop.clear()
            self._health = PushHealth()
            self._startup_ready.clear()
            self._startup_error = None
            coroutine = self._run()
            try:
                self._future = self._client.submit(coroutine)
            except BaseException as exc:
                coroutine.close()
                self._startup_error = exc
                self._startup_ready.set()
                raise
            return self._future

    def wait_until_started(self, timeout: float = START_TIMEOUT) -> None:
        """Wait until the supervisor has initialized or surface its startup failure."""
        ready = self._startup_ready.wait(timeout)
        with self._lock:
            future = self._future
            startup_error = self._startup_error
        if not ready:
            if future is not None and future.done():
                future.result()
            raise TimeoutError("Ring event listener did not start in time")
        if startup_error is not None:
            raise RuntimeError(str(startup_error)) from startup_error
        if future is None:
            raise RuntimeError("Ring event listener was not submitted")
        if future.done():
            future.result()
            if not self._stop.is_set():
                raise RuntimeError("Ring event listener stopped during startup")

    def stop(self) -> None:
        """Request listener teardown and wait briefly outside its loop thread."""
        self._stop.set()
        with self._lock:
            future = self._future
        if future is None:
            self._set_state(EventConnectionState.OFFLINE)
            return

        loop_thread = getattr(self._client, "_loop_thread", None)
        if threading.current_thread() is loop_thread:
            return
        try:
            future.result(timeout=STOP_TIMEOUT)
        except concurrent.futures.TimeoutError:
            if not future.done():
                # Cancelling a thread-safe future marks it done before the SDK
                # has released its transport. Keep it owned for the next stop.
                raise TimeoutError("Ring event receiver cleanup still pending") from None
        except Exception:
            _log.debug("Ring event listener stopped with an error")
        self._release(future)

    async def shutdown(self) -> None:
        """Join the supervisor within the daemon's final shutdown budget."""
        self._final_stop.set()
        self._stop.set()
        with self._lock:
            future = self._future
            registration = self._registration
        if registration is not None:
            # Expire only the pending SDK check-in, never its supervisor's
            # cleanup. A completed check-in may have already retired this timer.
            loop, timer = registration
            loop.call_soon_threadsafe(self._expire_registration, timer)
        if future is not None:
            await asyncio.shield(asyncio.wrap_future(future))
        self._release(future)

    def _release(self, future) -> None:
        with self._lock:
            if self._future is future:
                self._future = None
        self._set_state(EventConnectionState.OFFLINE)

    def _emit(self, event: Any) -> None:
        if self._stop.is_set():
            return
        try:
            normalized = normalize_ring_event(event)
        except (EventNormalizationError, OverflowError):
            self._health.count("parse_rejected")
            return
        self._health.count("parsed")
        try:
            self._on_event(normalized)
        except Exception:
            self._health.count("callback_failures")

    def _set_state(self, state: EventConnectionState) -> None:
        callback = None
        with self._lock:
            if state is self._state:
                return
            self._state = state
            callback = self._on_state
        if callback is not None:
            try:
                callback(state)
            except Exception:
                _log.debug("Ring connection-state callback failed")

    def _credentials_updated(self, credentials: dict[str, Any]) -> None:
        if self._stop.is_set():
            return
        try:
            normalized = _copy_event_credentials(credentials)
        except ValueError:
            _log.warning("Ignoring an invalid Ring push credential update")
            return
        with self._lock:
            self._credentials = normalized
            callback = self._credentials_updated_callback
        if callback is not None:
            try:
                callback(_copy_event_credentials(normalized))
            except Exception as exc:
                _log.warning(
                    "Ring push credentials could not be persisted (%s)",
                    type(exc).__name__,
                )

    async def _run(self) -> None:
        try:
            from ring_doorbell import RingEventListenerConfig

            from halo_server.ring.push import create_ring_event_listener

            ring = self._client.ring
            if ring is None:
                raise RuntimeError("Cannot start Ring events without an authenticated session")

            config = RingEventListenerConfig.default_config()
            config.connection_retry_count = 3
            config.abort_on_sequential_error_count = 3
            config.start_seconds_before_retry_connect = 1
            retries = 0
            probe_interval = PROBE_INTERVAL
            while not self._stop.is_set() and self._client.ring is ring:
                self._set_state(EventConnectionState.CONNECTING)
                with self._lock:
                    credentials = (
                        _copy_event_credentials(self._credentials)
                        if self._credentials is not None
                        else None
                    )
                self._receiver_owner = object()

                def current(owner=self._receiver_owner):
                    return (
                        owner is self._receiver_owner
                        and not self._stop.is_set()
                        and self._client.ring is ring
                    )

                listener = create_ring_event_listener(
                    ring,
                    credentials,
                    self._credentials_updated,
                    config=config,
                    health=self._health,
                    current=current,
                )

                def received(event, source=listener, owned=current):
                    if not owned():
                        return
                    # Login and queued pushes can arrive together, before
                    # the next monitor poll. Publish verified transport state
                    # first so the service sees it when admitting this event.
                    if _listener_run_state(source) == "STARTED":
                        self._set_state(EventConnectionState.CONNECTED)
                    self._emit(event)

                listener.add_notification_callback(received)
                self._signal_startup()
                try:
                    self._health.registering()
                    try:
                        started = await self._register(listener)
                    except RingSignInRequired:
                        self._health.halt("account-required")
                        started = False
                    except Exception:
                        started = False
                    self._health.registered(started)
                    if started and await self._monitor(listener, ring):
                        retries = 0
                        probe_interval = PROBE_INTERVAL
                finally:
                    self._receiver_owner = None
                    self._set_state(EventConnectionState.OFFLINE)
                    await self._stop_receiver(listener)
                if self._stop.is_set() or self._client.ring is not ring or self._health.halted:
                    # Completion asks the service to repair this listener. The
                    # account owner suppresses repair for an actual rejection.
                    break
                probe = retries >= MAX_RECONNECTS or self._health.exhausted
                if probe:
                    # An exhausted fast budget cannot silence a cleaned up,
                    # transiently disconnected receiver indefinitely.
                    self._set_state(EventConnectionState.OFFLINE)
                    delay = random.uniform(
                        0.8 * probe_interval, min(1.2 * probe_interval, PROBE_MAX)
                    )
                    probe_interval = min(PROBE_MAX, 2 * probe_interval)
                    retries = MAX_RECONNECTS
                else:
                    self._set_state(EventConnectionState.CONNECTING)
                    base = RECONNECT_MIN * (2**retries)
                    delay = min(random.uniform(0.8 * base, 1.2 * base), RECONNECT_MAX)
                    retries += 1
                self._health.schedule(delay, probe=probe)
                _log.warning("Ring event receiver stopped; retrying in %gs", delay)
                await self._sleep_until_stopped(delay)
                if not self._stop.is_set() and self._client.ring is ring:
                    self._health.count("reconnects")
        except BaseException as exc:
            self._signal_startup(exc)
            raise
        finally:
            self._signal_startup()
            self._health.stopped()
            self._set_state(EventConnectionState.OFFLINE)

    def _expire_registration(self, timer: asyncio.Timeout) -> None:
        # Runs on the Ring loop alongside the registration timeout itself.
        if self._registration and self._registration[1] is timer and not timer.expired():
            timer.reschedule(0)

    async def _register(self, listener) -> bool:
        async with asyncio.timeout(REGISTRATION_TIMEOUT) as timer:
            with self._lock:
                if self._stop.is_set():
                    return False
                self._registration = (asyncio.get_running_loop(), timer)
            try:
                return await listener.start()
            finally:
                with self._lock:
                    self._registration = None

    async def _stop_receiver(self, listener) -> None:
        """Never release ownership until the SDK confirms transport teardown."""
        delay = RECONNECT_MIN
        # A daemon exit has no replacement waiting. Let a slow close finish
        # once instead of interrupting it at the live replacement deadline.
        # Keep time for a retry before the daemon's nine-second join limit.
        timeout = FINAL_STOP_TIMEOUT if self._final_stop.is_set() else STOP_TIMEOUT
        while True:
            try:
                async with asyncio.timeout(timeout):
                    await listener.stop()
                return
            except Exception:
                self._health.halt("cleanup-failed")
                # Do not keep cancelling a consistently slow TLS teardown at
                # the same short deadline. Retry on this receiver only.
                timeout = STOP_RETRY_TIMEOUT
                _log.warning("Ring event receiver cleanup incomplete; retrying")
                # A stop wakes long live retries. Still bound retry frequency
                # when cleanup fails again after stop was requested.
                pause = random.uniform(0.8 * delay, delay)
                if self._stop.is_set():
                    await asyncio.sleep(min(pause, RECONNECT_MIN))
                else:
                    await self._sleep_until_stopped(pause)
                delay = min(RECONNECT_MAX, 2 * delay)

    async def _monitor(self, listener, ring) -> bool:
        """Return whether a real, sustained FCM login earned a fresh retry budget."""
        waiting_since = time.monotonic()
        connected_since = None
        stable = False
        while not self._stop.is_set() and self._client.ring is ring:
            state = _listener_run_state(listener)
            renewal = getattr(listener, "session_refresh_task", None)
            if renewal is not None and renewal.done():
                break
            receiver_tasks = getattr(getattr(listener, "_receiver", None), "tasks", ())
            # SDK 0.4.5 can return from _listen without changing STARTING_CONNECTION.
            if state in {"STOPPING", "STOPPED"} or any(task.done() for task in receiver_tasks):
                break
            now = time.monotonic()
            if state == "STARTED":
                self._set_state(EventConnectionState.CONNECTED)
                if connected_since is None:
                    connected_since = now
                stable |= now - connected_since >= STABLE_CONNECTION
                waiting_since = now
            else:
                self._set_state(EventConnectionState.CONNECTING)
                connected_since = None
                if now - waiting_since >= TRANSPORT_TIMEOUT:
                    break
            await self._sleep_until_stopped(MONITOR_INTERVAL)
        return stable

    def _signal_startup(self, error: BaseException | None = None) -> None:
        with self._lock:
            if self._startup_ready.is_set():
                return
            self._startup_error = error
            self._startup_ready.set()

    async def _sleep_until_stopped(self, duration: float) -> None:
        deadline = asyncio.get_running_loop().time() + duration
        while not self._stop.is_set():
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                return
            await asyncio.sleep(min(remaining, 0.25))


def _listener_run_state(listener: Any) -> str | None:
    receiver = getattr(listener, "_receiver", None)
    state = getattr(receiver, "run_state", None)
    name = getattr(state, "name", None)
    return name if isinstance(name, str) else None


def _copy_event_credentials(credentials: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(credentials, dict):
        raise ValueError("Ring push credentials must be a JSON object")
    try:
        encoded = json.dumps(credentials, allow_nan=False, separators=(",", ":"))
        normalized = json.loads(encoded)
    except (TypeError, ValueError, json.JSONDecodeError) as exc:
        raise ValueError("Ring push credentials must be a JSON object") from exc
    if not isinstance(normalized, dict):
        raise ValueError("Ring push credentials must be a JSON object")
    return normalized


def _required_identifier(event: Any, attribute: str, label: str) -> str:
    value = getattr(event, attribute, None)
    if isinstance(value, bool) or not isinstance(value, (int, str)):
        raise EventNormalizationError(f"Ring {label} identifier is missing or invalid")
    normalized = str(value).strip()
    if not normalized:
        raise EventNormalizationError(f"Ring {label} identifier is missing or invalid")
    return normalized


def _required_text(event: Any, attribute: str) -> str:
    value = getattr(event, attribute, None)
    if not isinstance(value, str) or not value.strip():
        raise EventNormalizationError(f"Ring event {attribute} is missing or invalid")
    return value.strip()


def _finite_number(value: Any, label: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise EventNormalizationError(f"Ring {label} is missing or invalid")
    normalized = float(value)
    if not math.isfinite(normalized) or normalized < 0:
        raise EventNormalizationError(f"Ring {label} must be finite and non-negative")
    return normalized
