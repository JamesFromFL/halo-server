"""Halo Server daemon lifecycle and local administration methods."""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import logging
import math
import random
import threading
import time
import uuid
from collections import Counter, deque
from collections.abc import Callable, Coroutine
from typing import Any

from ring_doorbell import AuthenticationError, Requires2FAError

from halo_server import __version__
from halo_server.account_scope import AccountScope, valid_profile_id
from halo_server.api.admin import (
    MAX_CONNECTIONS,
    SIREN_STOP_RESERVE,
    AdminProtocolError,
    AdminServer,
    is_siren_stop,
)
from halo_server.api.events import EventJournal, EventJournalError
from halo_server.api.plugin import (
    CAMERA_CONTROL_TIMEOUT_SECONDS,
    PLUGIN_PROTOCOL_VERSION,
    PluginApiServer,
    PluginCameraOperationError,
    PluginIntercomOpenError,
    PluginIntercomStream,
)
from halo_server.api.tokens import PluginTokenStore, PluginTokenStoreError
from halo_server.camera_privacy import (
    CameraPrivacy,
    CameraPrivacyConflict,
    CameraPrivacyError,
    Preference,
)
from halo_server.configuration import ConfigurationError, ServerConfiguration
from halo_server.homekit.bridge import HomeKitBridge
from halo_server.homekit.controller import HomeKitController
from halo_server.homekit.controls import (
    CONTROL_STATE_TTL,
    observed_control_values,
)
from halo_server.homekit.models import HomeKitOperationError
from halo_server.homekit.power import mains_confirmed, recording_supported
from halo_server.homekit.recording_settings import (
    RecordingSettingsConflict,
    RecordingSettingsError,
    configuration_wire,
)
from halo_server.homekit.registry import RegistryConflictError, RegistryError
from halo_server.homekit.service_backend import ServiceHomeKitBackend
from halo_server.incidents.coordinator import (
    IncidentAction,
    IncidentActionType,
    IncidentCoordinator,
)
from halo_server.media.consumers import BufferedMediaConsumer
from halo_server.media.expiry import ExpiryWorkers
from halo_server.media.formats import SnapshotSource
from halo_server.media.leases import LeasePurpose, maximum_session_seconds
from halo_server.media.manager import CaptureRegistry, acquire_owned, owned_thread
from halo_server.media.ring_media import validate_media_compatibility
from halo_server.media.ring_speaker import supports_ring_camera_intercom
from halo_server.media.session import STOP_TIMEOUT, CameraMediaSession, MediaSessionState
from halo_server.media.source_budget import SourceBudget
from halo_server.media.telemetry import DiagnosticBudget
from halo_server.paths import ServerPaths
from halo_server.ring.client import RingSessionManager, SessionSupersededError
from halo_server.ring.credentials import CredentialStore, CredentialStoreError
from halo_server.ring.devices import (
    has_ring_camera_capability,
    summarize_cameras,
    summarize_push_enrollment,
    supports_ring_camera_snapshot,
)
from halo_server.ring.events import (
    EventConnectionState,
    EventListener,
    NormalizedRingEvent,
    RingEventType,
)
from halo_server.ring.inventory import unique_device
from halo_server.ring.lighting import LightingRetiredError, client_lighting

_log = logging.getLogger(__name__)

TICK_INTERVAL = 0.25
MEDIA_EXPIRY_TIMEOUT = STOP_TIMEOUT + 1.0
SHUTDOWN_STAGE_TIMEOUT = STOP_TIMEOUT + 1.0
SHUTDOWN_TIMEOUT = 15.0
EVENT_SHUTDOWN_TIMEOUT = 9.0
RECENT_EVENT_LIMIT = 100
GATEWAY_CALL_TIMEOUT = 10.0
RESTORE_RETRY_INITIAL_SECONDS = 5.0
RESTORE_RETRY_MAX_SECONDS = 300.0
INVENTORY_REFRESH_INTERVAL_SECONDS = 60.0
INVENTORY_RETRY_DELAYS = (5, 10, 20)
SIREN_ON_DURATION_SECONDS = 30
RING_CONTROL_TIMEOUT_SECONDS = CAMERA_CONTROL_TIMEOUT_SECONDS - 1.0
CONTROL_CONFIRMATION_TIMEOUT_SECONDS = 3.0
CAMERA_LIGHT_PENDING_LIMIT = 64


class _CameraSiren:
    """Stop invalidates queued starts. An admitted SDK write still runs in order."""

    def __init__(self, epoch):
        self.epoch = epoch
        self.lock = asyncio.Lock()
        self.setter_lock = asyncio.Lock()
        self.read_after = 0.0
        self.generation = 0


class _CameraLightHandoff:
    """Serialize cancellation against the last cross-thread physical admission."""

    def __init__(self, client, reservation, deadline, authority):
        self.client, self.reservation = client, reservation
        self.deadline, self.authority = deadline, authority
        self.token = None
        self.started = threading.Event()
        self._lock = threading.Lock()
        self._closed = False
        self._sent = False

    def current(self):
        with self._lock:
            return not self._closed and time.monotonic() < self.deadline and self.authority()

    def admit(self):
        with self._lock:
            if self._closed or time.monotonic() >= self.deadline or not self.authority():
                return False
            if not self.reservation.mark_sent(self.token):
                return False
            self._sent = True
            return True

    @property
    def sent(self):
        with self._lock:
            return self._sent

    def close(self):
        with self._lock:
            self._closed = True
            return self._sent


class _ServiceIntercomStream(PluginIntercomStream):
    def __init__(
        self,
        service: HaloService,
        camera_id: str,
        lease_id: str,
        intercom_generation: int,
        session: CameraMediaSession,
        admission: Callable[[], bool] | None = None,
    ) -> None:
        self._service = service
        self._camera_id = camera_id
        self._lease_id = lease_id
        self._intercom_generation = intercom_generation
        self._session = session
        self._admission = admission
        self._closed = False
        self._close_task: asyncio.Task[None] | None = None

    def _current(self) -> bool:
        return (
            not self._closed
            and (self._admission is None or self._admission())
            and self._service._account_authority_current()
            and self._service._media_sessions.get(self._camera_id) is self._session
            and self._service._camera_source_current(self._camera_id, self._session)
            and self._service._intercom_leases.get(self._camera_id) == self._lease_id
        )

    async def write(self, payload: bytes) -> None:
        if self._closed:
            raise RuntimeError("intercom stream is closed")
        if not self._current():
            raise RuntimeError("intercom account authority was retired")
        self._session.push_intercom_generation(
            self._intercom_generation, payload, admission=self._current
        )

    async def wait_ready(self, timeout: float) -> bool:
        if not self._current():
            return False
        ready = await asyncio.to_thread(
            self._session.wait_intercom_generation_ready,
            self._intercom_generation,
            timeout,
        )
        return ready and self._current()

    async def renew(self) -> bool:
        if not self._current():
            return False
        renewed = await self._service._renew_plugin_intercom(
            self._camera_id,
            self._lease_id,
            self._session,
        )
        return renewed and self._current()

    async def close(self) -> None:
        # Revocation cancels request handlers, including handlers already in
        # their finally block. Fence writes now and let the service own release.
        self._closed = True
        task = self._close_task
        if task is None or (task.done() and (task.cancelled() or task.exception() is not None)):
            task = asyncio.create_task(
                self._service._close_plugin_intercom(
                    self._camera_id, self._lease_id, self._session
                ),
                name="intercom-release",
            )
            self._close_task = task
            self._service._media_tasks.add(task)
            task.add_done_callback(self._service._media_task_done)
        await asyncio.shield(task)


class HaloService:
    """Long-running owner of Ring sessions, events, and incident state."""

    def __init__(
        self,
        paths: ServerPaths,
        *,
        session_manager: RingSessionManager | None = None,
        configuration: ServerConfiguration | None = None,
        homekit_resources=None,
        homekit_bridge_factory=HomeKitBridge,
        listener_factory=EventListener,
        media_session_factory=CameraMediaSession,
        plugin_token_store: PluginTokenStore | None = None,
        event_journal: EventJournal | None = None,
        plugin_host: str | None = None,
        plugin_port: int = 18443,
        plugin_api_factory=PluginApiServer,
        rtsp_host: str | None = None,
        rtsp_port: int = 18554,
        rtsp_gateway_factory=None,
        restore_retry_initial: float = RESTORE_RETRY_INITIAL_SECONDS,
        restore_retry_max: float = RESTORE_RETRY_MAX_SECONDS,
    ) -> None:
        self.paths = paths
        self.configuration = configuration or ServerConfiguration()
        from halo_server.release_execution import validate_operating_mode

        validate_operating_mode(self.configuration)
        self._camera_privacy = CameraPrivacy(
            paths.state_directory / "camera-privacy.json",
            homekit_only=self.configuration.homekit_enabled
            and not self.configuration.compatibility_enabled,
        )
        from halo_server.owner_admin import OwnerAdministration

        self._owner_admin = OwnerAdministration(self)
        # Freeze this once for the daemon lifetime, including adapter restarts.
        try:
            self.live_smoothing = self._owner_admin.live_smoothing.load().enabled
        except ConfigurationError as error:
            _log.warning(
                "Cannot read live-smoothing.json (%s). Live smoothing defaults to on.", error
            )
            self.live_smoothing = True
        if not self.configuration.compatibility_enabled and (
            plugin_host is not None or rtsp_host is not None
        ):
            raise ValueError("Compatibility listeners require compatibility or dual mode")
        self._sessions = session_manager or RingSessionManager(
            CredentialStore(paths.credentials_file)
        )
        self._listener_factory = listener_factory
        self._media_session_factory = media_session_factory
        # Shared across camera replacement, viewer churn and adapter restarts.
        self._source_budget = SourceBudget()
        self._plugin_tokens = plugin_token_store
        if self._plugin_tokens is None and plugin_host is not None:
            self._plugin_tokens = PluginTokenStore(paths.integration_directory)
        self._plugin_store_lock = asyncio.Lock()
        self._plugin_clients = ()
        self._plugin_error = None
        self._plugin_events = event_journal or EventJournal()
        if rtsp_host is not None and rtsp_gateway_factory is None:
            from halo_server.media.rtsp import RtspMediaGateway

            rtsp_gateway_factory = RtspMediaGateway
        self._rtsp_gateway = (
            rtsp_gateway_factory(
                host=rtsp_host,
                port=rtsp_port,
                open_consumer=self._open_rtsp_consumer,
            )
            if rtsp_host is not None
            else None
        )
        self._plugin_api = (
            plugin_api_factory(
                host=plugin_host,
                port=plugin_port,
                token_store=self._plugin_tokens,
                event_journal=self._plugin_events,
                status_provider=self.status,
                media_provider=(
                    self._rtsp_gateway.stream_descriptor if self._rtsp_gateway is not None else None
                ),
                intercom_provider=self._open_plugin_intercom,
                control_provider=self._set_plugin_camera_control,
                snapshot_provider=self._get_plugin_snapshot,
                provider_admission=True,
            )
            if plugin_host is not None
            else None
        )
        self._admin = AdminServer(paths.admin_socket, self.handle_admin, reserve_siren_stops=True)
        self._session_change_lock = asyncio.Lock()
        self._camera_media_locks: dict[str, asyncio.Lock] = {}
        self._camera_control_locks: dict[str, asyncio.Lock] = {}
        self._camera_light_pending = 0
        self._camera_sirens: dict[str, _CameraSiren] = {}
        self._media_epoch = 0
        self._control_observations = None
        self._control_lighting_revision = None
        self._listener: EventListener | None = None
        self._starting_listener: EventListener | None = None
        self._listener_generation = 0
        self._accept_events = False
        self._media_client = None
        self._media_scope = None
        self._captures = CaptureRegistry()
        self._media_sessions: dict[str, CameraMediaSession] = self._captures.active
        self._intercom_leases: dict[str, str] = {}
        self._media_tasks: set[asyncio.Task] = set()
        self._expiry_tasks: dict[str, asyncio.Future] = {}
        self._expiry_workers: ExpiryWorkers | None = None
        self._account_tasks: set[asyncio.Task] = set()
        self._owner_tasks: set[asyncio.Task] = set()
        self._owner_boot_id = str(uuid.uuid4())
        from halo_server.owner_activity import OwnerActivity

        self._owner_activity = OwnerActivity(self._current_account_scope)
        from halo_server.devices.monitor import DeviceMonitor

        self._device_monitor = DeviceMonitor(self)
        self._event_state = EventConnectionState.OFFLINE
        self._incidents: dict[str, IncidentCoordinator] = {}
        self._expired_events = 0
        self._event_counts = Counter()
        self._recent_events: deque[dict[str, Any]] = deque(maxlen=RECENT_EVENT_LIMIT)
        self._recent_actions: deque[dict[str, Any]] = deque(maxlen=RECENT_EVENT_LIMIT)
        self._main_loop: asyncio.AbstractEventLoop | None = None
        self._tick_task: asyncio.Task | None = None
        self._inventory_task: asyncio.Task | None = None
        self._restore_task: asyncio.Task | None = None
        self._initial_restore_task: asyncio.Task | None = None
        self._repair_requested = False
        self._stop_requested = asyncio.Event()
        self._started_at: float | None = None
        self._restoring = False
        self._last_account_error: str | None = None
        self._account_integrations_ready = False
        self._shutdown_complete = True
        self._opening_endpoints: dict[str, asyncio.Event] = {}
        self._shutdown_task: asyncio.Task | None = None
        self._shutdown_stages: dict[str, asyncio.Task] = {}
        self._source_guard_lease = None
        self._restore_retry_initial = max(0.01, restore_retry_initial)
        self._restore_retry_max = max(self._restore_retry_initial, restore_retry_max)
        self._plugin_events.bind_scope(self._current_account_scope)
        self._homekit_backend = ServiceHomeKitBackend(self)
        self.homekit = HomeKitController(self._homekit_backend)
        self._homekit_bridge = (
            homekit_bridge_factory(
                self.homekit,
                self._homekit_backend,
                resources=homekit_resources,
                live_smoothing=self.live_smoothing,
                paths=paths,
                journal=self._plugin_events,
                incidents=lambda: {key: value.snapshot() for key, value in self._incidents.items()},
                source_state=lambda: str(self._event_state),
            )
            if self.configuration.homekit_enabled
            else None
        )

    def _current_account_scope(self) -> object:
        if hasattr(self._sessions, "active_scope"):
            return self._sessions.active_scope
        client = self._sessions.active_client
        return id(client) if client is not None else None

    def _sign_in_needed(self) -> bool:
        return getattr(self._sessions, "sign_in_needed", False) is True

    def _account_authority_current(self) -> bool:
        if self._stop_requested.is_set() or self._sign_in_needed():
            return False
        return self._media_client is self._sessions.active_client and (
            not hasattr(self._sessions, "active_scope")
            or self._media_scope == self._current_account_scope()
        )

    def _account_admission_options(self) -> dict[str, Any]:
        if getattr(self._sessions, "supports_account_admission", False):
            return {"admission": lambda: not self._stop_requested.is_set()}
        return {}

    def _retire_account_observations(self) -> None:
        self._device_monitor.invalidate()
        self._incidents.clear()
        self._expired_events = 0
        self._event_counts = Counter()
        self._recent_events.clear()
        self._recent_actions.clear()
        self._plugin_events.reset()
        self._owner_activity.reset()
        self._event_state = EventConnectionState.OFFLINE

    async def start(self) -> None:
        """Publish local readiness after the gateways, before Ring restore."""
        if self._shutdown_task is not None and not self._shutdown_complete:
            raise RuntimeError("Previous source release retirement is incomplete")
        if self._started_at is not None:
            return
        from halo_server.release_execution import validate_runtime_state

        if self._source_guard_lease is not None:
            raise RuntimeError("Previous source release retirement is incomplete")
        for camera_id in tuple(self._captures.retiring):
            self._captures.can_admit(camera_id)
        if self._captures.retiring or self._expiry_tasks:
            raise RuntimeError("Previous Ring camera teardown is still pending")
        validate_media_compatibility()
        self.paths.prepare()
        from halo_server.release_guard import acquire_source_guard

        lease = acquire_source_guard(self.paths.state_directory)
        self._source_guard_lease = lease
        try:
            validate_runtime_state(self.paths.state_directory)
            if self.configuration.homekit_enabled:
                self.paths.prepare_homekit()
        except BaseException:
            lease.close()
            self._source_guard_lease = None
            raise
        self._main_loop = asyncio.get_running_loop()
        self._stop_requested.clear()
        self._shutdown_task = None
        self._repair_requested = False
        self._account_integrations_ready = False
        self._started_at = time.monotonic()
        self._shutdown_complete = False
        self._restoring = True

        async def open_endpoint(label: str, operation: Callable[[], Coroutine]) -> None:
            if self._stop_requested.is_set():
                return
            self._opening_endpoints[label] = asyncio.Event()
            try:
                await operation()
            finally:
                self._opening_endpoints.pop(label).set()

        try:
            if self._rtsp_gateway is not None:
                await open_endpoint("RTSP gateway", lambda: owned_thread(self._rtsp_gateway.start))
            if self._plugin_api is not None:
                await open_endpoint("plugin API", self._plugin_api.start)
            # The socket is the local readiness signal. In particular, the
            # first GStreamer plugin scan can take seconds on a cold system.
            await open_endpoint("admin API", self._admin.start)
        except BaseException:
            self._restoring = False
            with contextlib.suppress(Exception):
                await self.stop()  # Preserve the startup fault and any unretired guard.
            raise
        if self._stop_requested.is_set():
            self._restoring = False
            return
        self._tick_task = asyncio.create_task(self._tick_incidents(), name="incident-timer")
        self._tick_task.add_done_callback(self._timer_stopped)
        self._inventory_task = asyncio.create_task(
            self._refresh_inventory_loop(),
            name="ring-inventory-refresh",
        )
        self._initial_restore_task = asyncio.create_task(
            self._initial_restore(), name="initial-ring-session-restore"
        )
        if self._homekit_bridge is not None:
            self._homekit_bridge.start()

    async def _initial_restore(self) -> None:
        if await self._try_restore_ring_session():
            self._request_account_repair()

    async def stop(self) -> None:
        """Close admission immediately and join one owned shutdown pass."""
        self._stop_requested.set()
        self._repair_requested = False
        self._accept_events = False
        self._account_integrations_ready = False
        task = self._shutdown_task
        if task is None or (task.done() and not self._shutdown_complete):
            self._shutdown_complete = False
            self._listener_generation += 1
            self._media_epoch += 1
            task = self._shutdown_task = asyncio.create_task(
                self._shutdown_pass(), name="halo-shutdown"
            )
            task.add_done_callback(self._observe_shutdown)
        # A disconnected caller cannot cancel the worker or release its guard.
        await asyncio.shield(task)

    @staticmethod
    def _observe_shutdown(task: asyncio.Task) -> None:
        if not task.cancelled():
            task.exception()  # Retrieve even when every caller disconnected.

    async def _shutdown_pass(self) -> None:
        failures: list[Exception] = []
        loop = asyncio.get_running_loop()
        deadline = loop.time() + SHUTDOWN_TIMEOUT

        def remaining(limit: float) -> float:
            return max(0.0, min(limit, deadline - loop.time()))

        async def attempt(
            label: str, operation: Callable[[], Coroutine], *, limit: float = SHUTDOWN_STAGE_TIMEOUT
        ) -> bool:
            # wait_for cancels and then waits indefinitely for a reluctant
            # coroutine. Nor does cancelling a thread proxy stop its worker.
            # Keep the actual operation so a later pass joins it exactly once.
            async def retire():
                # A threaded gateway could otherwise publish after its stop.
                if opening := self._opening_endpoints.get(label):
                    await opening.wait()
                await operation()

            try:
                task = self._shutdown_stages.get(label)
                if task is None:
                    task = asyncio.create_task(retire(), name=f"shutdown-{label}")
                    self._shutdown_stages[label] = task
                    task.add_done_callback(self._observe_shutdown)
                if not task.done():
                    await asyncio.wait((task,), timeout=remaining(limit))
                if not task.done():
                    failures.append(RuntimeError(f"{label} retirement is still pending"))
                    _log.error("Shutdown still waiting for %s", label)
                    return False
                del self._shutdown_stages[label]
                if task.cancelled():
                    raise RuntimeError(f"{label} retirement was cancelled")
                task.result()
                return True
            except Exception as exc:
                failures.append(exc)
                _log.exception("Failed to stop %s", label)
                return False

        async def cancel_background(attribute: str) -> None:
            task = getattr(self, attribute)
            if task is not None:
                task.cancel()
                try:
                    with contextlib.suppress(asyncio.CancelledError):
                        await task
                finally:
                    if task.done() and getattr(self, attribute) is task:
                        setattr(self, attribute, None)

        async def drain(tasks: set[asyncio.Task]) -> None:
            if tasks:
                await asyncio.wait(tuple(tasks))

        # Fence active captures before waiting on any listener or adapter.
        for camera_id in tuple(self._media_sessions):
            try:
                self._fence_camera_privacy_changes((camera_id,), "service_stop")
            except Exception as exc:
                failures.append(exc)
                _log.exception("Failed to fence camera at shutdown")

        cancel_pending = getattr(self._sessions, "cancel_pending_operations", None)
        if callable(cancel_pending):
            await attempt("pending Ring authentication", lambda: owned_thread(cancel_pending))
        if self._homekit_bridge is not None:
            await attempt("HomeKit adapter", self._homekit_bridge.stop)
        await attempt("HomeKit resources", self.homekit.detach)

        if self._plugin_api is not None:
            await attempt("plugin API", self._plugin_api.stop)
        await attempt("admin API", self._admin.stop)
        # A restore or login may still be waiting on listener startup. Stop
        # the unpublished listener before waiting for that owner to retire.
        listener = self._listener if self._listener is not None else self._starting_listener
        if listener is not None:
            shutdown = getattr(listener, "shutdown", None)
            if callable(shutdown):
                # A slow TLS close may exceed the live replacement timeout.
                # Leave a normal stage for the session, within the same total.
                closed = await attempt(
                    "Ring event listener", shutdown, limit=EVENT_SHUTDOWN_TIMEOUT
                )
            else:
                closed = await attempt("Ring event listener", lambda: owned_thread(listener.stop))
            if closed:
                self._listener = None
                self._starting_listener = None
        await attempt("owner operations", lambda: drain(self._owner_tasks))
        await attempt("owner administration", self._owner_admin.close)
        await attempt("initial Ring restore", lambda: cancel_background("_initial_restore_task"))
        await attempt("account operations", lambda: drain(self._account_tasks))
        await attempt("Ring device monitoring", self._device_monitor.close)
        if self._rtsp_gateway is not None:
            await attempt("RTSP gateway", lambda: owned_thread(self._rtsp_gateway.stop))
        await attempt("incident timer", lambda: cancel_background("_tick_task"))
        if self._expiry_workers is not None:
            self._expiry_workers.close()
            self._expiry_workers = None
        await attempt("Ring restore", lambda: cancel_background("_restore_task"))
        await attempt("inventory refresh", lambda: cancel_background("_inventory_task"))
        for camera_id, coordinator in tuple(self._incidents.items()):
            try:
                self._handle_incident_actions(camera_id, coordinator.stop())
            except Exception as exc:
                failures.append(exc)
                _log.exception("Failed to stop incident camera_id=%s", camera_id)
        await attempt("media sessions", lambda: self._stop_media_sessions("service_stop"))
        await attempt("Ring session", lambda: owned_thread(self._sessions.shutdown))
        # A cancelled asyncio waiter cannot prove that a worker thread stopped.
        # Keep the source guard until all outstanding expiry calls really return.
        if self._expiry_tasks:
            _, pending = await asyncio.wait(
                tuple(self._expiry_tasks.values()), timeout=remaining(MEDIA_EXPIRY_TIMEOUT)
            )
            if pending:
                failures.append(RuntimeError("Ring camera expiry is still pending"))
        if "media sessions" not in self._shutdown_stages and not self._media_tasks:
            for camera_id, session in tuple(self._captures.retiring.items()):
                self._captures.finish_retirement(camera_id, session)
        if self._captures.retiring:
            failures.append(RuntimeError("Ring camera receiver teardown is still pending"))
        self._retire_account_observations()
        self._event_state = EventConnectionState.OFFLINE
        self._account_integrations_ready = False
        self._started_at = None
        self._main_loop = None
        if self._shutdown_stages and not failures:
            failures.append(RuntimeError("Shutdown operations are still pending"))
        if failures:
            raise ExceptionGroup("Halo Server shutdown failed", failures)
        if self._source_guard_lease is not None:
            self._source_guard_lease.close()
            self._source_guard_lease = None
        self._shutdown_complete = True

    async def _try_restore_ring_session(self) -> bool:
        """Attempt a cached login and report whether a later retry is warranted."""
        async with self._session_change_lock:
            if self._stop_requested.is_set():
                self._restoring = False
                return False
            active = self._sessions.active_client
            self._restoring = True
            # The worker can publish an authenticated client before listener
            # startup completes. Do not report the previous failure as current.
            self._last_account_error = None
            try:
                if self._sign_in_needed():
                    self._last_account_error = "Ring sign-in needed"
                    return False
                if (
                    active is not None
                    and active.is_authenticated
                    and self._account_integrations_ready
                    and self._account_authority_current()
                    and self._listener is None
                ):
                    # Only the receiver failed. Full reconciliation would
                    # temporarily fence every current HomeKit stream.
                    try:
                        await self._replace_listener(active)
                    except Exception:
                        if self._sign_in_needed():
                            self._last_account_error = "Ring sign-in needed"
                            return False
                        self._last_account_error = "Ring event listener unavailable; retrying"
                        _log.exception("Ring event listener repair failed")
                        return True
                    return False
                client = (
                    active
                    if active is not None and active.is_authenticated
                    else await owned_thread(
                        self._sessions.restore, **self._account_admission_options()
                    )
                )
                if self._stop_requested.is_set():
                    return False
                if client is not None:
                    return await self._reconcile_account_integrations(client)

                if self._sign_in_needed():
                    self._last_account_error = "Ring sign-in needed"
                    return False
                retry = await owned_thread(self._sessions.has_stored_credentials)
                self._last_account_error = (
                    "Ring session restore is temporarily unavailable; retrying" if retry else None
                )
                return retry
            except SessionSupersededError:
                return False
            except CredentialStoreError:
                self._last_account_error = "Stored Ring credentials could not be read safely"
                _log.exception("Ring credential restore failed")
                return False
            except Exception:
                self._last_account_error = "Ring session restore failed; retrying"
                _log.exception("Ring session restore failed")
                return True
            finally:
                self._restoring = False

    async def _reconcile_account_integrations(self, client) -> bool:
        """Bring media registration and Ring events in line with an authenticated client."""
        if self._stop_requested.is_set():
            return False
        # Hub discovery has its own health and does not require camera readiness.
        await self._device_monitor.reconcile()
        if self._stop_requested.is_set():
            return False
        self._account_integrations_ready = False
        if self._media_client is not client:
            self._media_epoch += 1
        self._media_client = client
        self._media_scope = self._current_account_scope()
        self._remember_camera_privacy(client)
        try:
            await self._sync_rtsp_cameras()
            await self._replace_listener(client)
        except Exception:
            if self._sign_in_needed():
                self._last_account_error = "Ring sign-in needed"
                return False
            self._last_account_error = "Ring account integrations are unavailable; retrying"
            _log.exception("Ring account integration reconciliation failed")
            return True
        if self._stop_requested.is_set():
            return False
        self._account_integrations_ready = True
        self._remember_control_observations(client)
        self._last_account_error = None
        await self.homekit.reconcile()
        self._notify_homekit_inventory()
        return False

    def _request_account_repair(self) -> None:
        if self._started_at is None or self._stop_requested.is_set():
            return
        self._repair_requested = True
        task = self._restore_task
        if task is not None and not task.done():
            return
        self._restore_task = asyncio.create_task(
            self._retry_ring_session_restore(),
            name="ring-session-restore",
        )

    async def _retry_ring_session_restore(self) -> None:
        delay = self._restore_retry_initial
        try:
            while not self._stop_requested.is_set():
                try:
                    await asyncio.wait_for(
                        self._stop_requested.wait(),
                        timeout=random.uniform(max(0.01, delay * 0.8), delay),
                    )
                    return
                except TimeoutError:
                    pass

                self._repair_requested = False
                retry = await self._try_restore_ring_session()
                if not retry and not self._repair_requested:
                    return
                delay = min(delay * 2, self._restore_retry_max)
        finally:
            if self._restore_task is asyncio.current_task():
                self._restore_task = None
            if self._repair_requested and not self._stop_requested.is_set():
                self._request_account_repair()

    async def wait_for_stop(self) -> None:
        await self._stop_requested.wait()

    def request_stop(self) -> None:
        self._stop_requested.set()

    async def handle_admin(self, method: str, params: dict[str, Any]) -> Any:
        """Dispatch one authenticated local admin request."""
        from halo_server.owner_activity import OWNER_ACTIONS

        if self._stop_requested.is_set() and method not in {"status", "shutdown"}:
            raise AdminProtocolError("service_stopping", "Halo Server is stopping")
        if method not in OWNER_ACTIONS:
            return await self._dispatch_admin(method, params)
        stop = method == "camera_control" and is_siren_stop(params)
        if len(self._owner_tasks) >= MAX_CONNECTIONS + (SIREN_STOP_RESERVE if stop else 0):
            raise AdminProtocolError("busy", "Owner operations are at capacity")
        scope = self._current_account_scope()
        target = params.get("camera_id")
        device_id = None
        if method.startswith("devices_"):
            device_id = self._device_monitor.activity_target(params)
            target = None
        if not isinstance(target, str) or not any(
            camera.scope.camera_id == target
            for camera in self._owner_admin.control_backend.inventory().cameras
        ):
            target = None

        async def owned():
            outcome = "unknown"
            try:
                result = await self._dispatch_admin(method, params)
                outcome = (
                    result.get("status", "accepted") if isinstance(result, dict) else "accepted"
                )
                outcome = {
                    "confirmed": "completed",
                    "uncertain": "unknown",
                    "busy": "rejected",
                }.get(outcome, outcome)
                if outcome not in {"accepted", "rejected", "unknown", "pending", "completed"}:
                    outcome = "accepted"
                return result
            except AdminProtocolError as error:
                # Storage/cleanup failures can follow an effect. Only proven
                # pre-effect rejections may be described as rejected.
                if error.code in {
                    "bad_params",
                    "authentication_failed",
                    "two_factor_required",
                    "configuration_conflict",
                    "pairing_not_available",
                    "homekit_disabled",
                    "unsupported",
                    "managed_mode_unsupported",
                    "operation_conflict",
                    "account_changed",
                    "busy",
                }:
                    outcome = "rejected"
                raise
            finally:
                self._owner_activity.record(
                    "owner",
                    method,
                    outcome,
                    camera_id=target,
                    device_id=device_id,
                    expected_scope=self._current_account_scope()
                    if method in {"login", "logout"}
                    else scope,
                )

        task = asyncio.create_task(owned(), name="owner-operation")
        self._owner_tasks.add(task)

        def completed(done):
            self._owner_tasks.discard(done)
            if not done.cancelled():
                done.exception()

        task.add_done_callback(completed)
        return await asyncio.shield(task)

    async def _dispatch_admin(self, method: str, params: dict[str, Any]) -> Any:
        if self._stop_requested.is_set() and method not in {"status", "shutdown"}:
            raise AdminProtocolError("service_stopping", "Halo Server is stopping")
        if method in self._owner_admin.methods:
            return await self._owner_admin.handle(method, params)
        if method == "status":
            _require_only(params, set())
            if self._plugin_tokens is not None:
                await self._refresh_plugin_clients()
            return self.status()
        if method == "login":
            _require_only(params, {"email", "password", "otp_code", "expected_epoch"})
            return await self._owned_account_operation(
                self._login(
                    _required_string(params, "email", max_length=320),
                    _required_string(params, "password", max_length=4096),
                    _optional_string(params, "otp_code", max_length=32),
                    expected_epoch=_optional_string(params, "expected_epoch", max_length=128),
                )
            )
        if method == "logout":
            _require_only(params, {"expected_epoch"})
            return await self._owned_account_operation(
                self._logout(
                    expected_epoch=_optional_string(params, "expected_epoch", max_length=128)
                )
            )
        if method == "plugin_pair":
            _require_only(params, {"label"})
            return await self._pair_plugin(_required_string(params, "label", max_length=80))
        if method == "plugin_revoke":
            _require_only(params, {"client_id"})
            return await self._revoke_plugin(_required_string(params, "client_id", max_length=32))
        if method == "plugin_list":
            _require_only(params, set())
            await self._refresh_plugin_clients()
            return self._plugin_status()
        if method in {
            "homekit_recording_list",
            "homekit_recording_permission",
            "homekit_recording_warm",
        }:
            bridge = self._homekit_bridge
            if bridge is None:
                raise AdminProtocolError(
                    "homekit_disabled", "Start a native HomeKit operating mode first"
                )
            try:
                if method == "homekit_recording_list":
                    _require_only(params, {"offset", "limit"})
                    offset, limit = params.get("offset", 0), params.get("limit", 32)
                    if (
                        type(offset) is not int
                        or not 0 <= offset <= 256
                        or type(limit) is not int
                        or not 1 <= limit <= 32
                    ):
                        raise AdminProtocolError("bad_params", "Recording page bounds are invalid")
                    registry, inventory = await bridge.cameras()
                    cameras = {camera.scope.camera_id: camera for camera in inventory.cameras}
                    rows = registry.selected(inventory.profile_id) if inventory.profile_id else ()
                    selected = {
                        camera.scope.camera_id: camera
                        for camera in bridge._broker.controller.inventory().cameras
                    }
                    return {
                        "profile_id": inventory.profile_id,
                        "account_generation": inventory.account_generation,
                        "revision": bridge._recording_settings.revision,
                        "available": bridge._recording_available,
                        "warm_budget": bridge._recording_policy.warm_budget,
                        "offset": offset,
                        "total": len(rows),
                        "cameras": [
                            {
                                "camera_id": row.camera_id,
                                "owner_warm": settings.owner_warm if settings else False,
                                "mains_confirmed": mains_confirmed(cameras.get(row.camera_id)),
                                "recording_supported": recording_supported(
                                    cameras.get(row.camera_id)
                                ),
                                "active": settings.preferences.active if settings else False,
                                "audio_active": settings.preferences.audio_active
                                if settings
                                else False,
                                "configuration": configuration_wire(
                                    settings.preferences.configuration
                                )
                                if settings
                                else None,
                                "trace": bridge._broker.recording_trace.snapshot(
                                    selected[row.camera_id].scope
                                )
                                if row.camera_id in selected
                                else None,
                                "warm_state": bridge._recording_policy.status(
                                    selected[row.camera_id].scope
                                ).state
                                if row.camera_id in selected
                                else "unavailable"
                                if settings and settings.owner_warm
                                else "disabled",
                            }
                            for row in rows[offset : offset + limit]
                            for settings in (
                                bridge._recording_settings.camera(row.profile_id, row.camera_id),
                            )
                        ],
                    }
                _require_only(
                    params,
                    {
                        "profile_id",
                        "account_generation",
                        "camera_id",
                        "expected_revision",
                        "enabled",
                    },
                )
                generation, revision, enabled = (
                    params.get("account_generation"),
                    params.get("expected_revision"),
                    params.get("enabled"),
                )
                if (
                    type(generation) is not int
                    or not 1 <= generation < 2**53
                    or type(revision) is not int
                    or not 0 <= revision < 2**53
                    or type(enabled) is not bool
                ):
                    raise AdminProtocolError(
                        "bad_params", "Recording opt-in parameters are invalid"
                    )
                saved = await bridge.set_recording_owner_warm(
                    _required_string(params, "profile_id", max_length=36),
                    generation,
                    _required_string(params, "camera_id", max_length=128),
                    revision,
                    enabled,
                )
                return {"saved": True, "revision": saved.revision}
            except RecordingSettingsConflict as error:
                raise AdminProtocolError(
                    "configuration_conflict", "Recording settings changed; reload before saving"
                ) from error
            except RecordingSettingsError as error:
                raise AdminProtocolError(
                    "configuration_unavailable",
                    "Recording preferences are unavailable; reload before retrying",
                ) from error
            except HomeKitOperationError as error:
                raise AdminProtocolError(
                    "unsupported" if error.code == "capability_unsupported" else "account_changed",
                    "Recording opt-in requires a selected, current, confirmed mains-only camera",
                ) from error
        if method in {"homekit_list", "homekit_select"}:
            if self._homekit_bridge is None:
                raise AdminProtocolError(
                    "homekit_disabled", "Start a native HomeKit operating mode first"
                )
            try:
                if method == "homekit_list":
                    _require_only(params, {"offset", "limit"})
                    offset, limit = params.get("offset", 0), params.get("limit", 32)
                    if (
                        type(offset) is not int
                        or not 0 <= offset <= 256
                        or type(limit) is not int
                        or not 1 <= limit <= 32
                    ):
                        raise AdminProtocolError("bad_params", "Camera page bounds are invalid")
                    registry, inventory = await self._homekit_bridge.cameras()
                    current = {camera.scope.camera_id: camera for camera in inventory.cameras}
                    rows = [
                        row for row in registry.entries if row.profile_id == inventory.profile_id
                    ]
                    return {
                        "profile_id": inventory.profile_id,
                        "account_generation": inventory.account_generation,
                        "revision": registry.revision,
                        "offset": offset,
                        "total": len(rows),
                        "cameras": [
                            {
                                "camera_id": row.camera_id,
                                "accessory_id": row.accessory_uuid,
                                "username": row.username,
                                "doorbell": row.doorbell,
                                "selected": row.selected,
                                "available": row.camera_id in current,
                                "name": current[row.camera_id].name
                                if row.camera_id in current
                                else "",
                            }
                            for row in rows[offset : offset + limit]
                        ],
                    }
                _require_only(
                    params, {"profile_id", "account_generation", "camera_ids", "expected_revision"}
                )
                identifiers = params.get("camera_ids")
                generation, revision = (
                    params.get("account_generation"),
                    params.get("expected_revision"),
                )
                if (
                    not isinstance(identifiers, list)
                    or len(identifiers) > 256
                    or any(
                        not isinstance(value, str) or not 1 <= len(value) <= 128
                        for value in identifiers
                    )
                    or type(generation) is not int
                    or generation < 1
                    or type(revision) is not int
                    or revision < 0
                ):
                    raise AdminProtocolError(
                        "bad_params", "Camera selection parameters are invalid"
                    )
                registry = await self._homekit_bridge.select(
                    _required_string(params, "profile_id", max_length=36),
                    generation,
                    identifiers,
                    revision,
                )
                return {"saved": True, "revision": registry.revision, "camera_ready": False}
            except RegistryConflictError as exc:
                raise AdminProtocolError(
                    "configuration_conflict",
                    "Camera selection changed; reload the current revision",
                ) from exc
            except RegistryError as exc:
                raise AdminProtocolError(
                    "configuration_unavailable",
                    "Camera selection could not be saved safely; reload before retrying",
                ) from exc
            except HomeKitOperationError as exc:
                raise AdminProtocolError(
                    "account_changed",
                    "Account authority changed; reload the current camera selection",
                ) from exc
        if method == "shutdown":
            _require_only(params, set())
            self.request_stop()
            return {"stopping": True}
        raise AdminProtocolError("unknown_method", "Unknown Halo Server admin method")

    async def _owned_account_operation(self, operation: Coroutine) -> Any:
        task = asyncio.create_task(operation, name="ring-account-operation")
        self._account_tasks.add(task)

        def completed(done: asyncio.Task) -> None:
            self._account_tasks.discard(done)
            if not done.cancelled():
                done.exception()  # Retrieve a failed operation after a client disconnects.

        task.add_done_callback(completed)
        return await asyncio.shield(task)

    def status(self) -> dict[str, Any]:
        client = self._sessions.active_client
        authority_current = self._account_authority_current()
        inventory = client.all_devices if client is not None else []
        devices = summarize_cameras(inventory)
        listener_health = getattr(self._listener, "diagnostics", None)
        event_health = listener_health() if authority_current and listener_health else None
        # A running supervisor may still be between registrations. Expose the
        # outage without revoking unrelated camera or device control authority.
        events_ready = (
            self._listener is not None
            and self._accept_events
            and (
                event_health is None
                or (
                    event_health.get("transport") == EventConnectionState.CONNECTED
                    and event_health.get("registration") == "registered"
                )
            )
        )
        account_error = self._last_account_error
        if self._sign_in_needed():
            account_error = "Ring sign-in needed"
        elif self._account_integrations_ready and not events_ready and not account_error:
            account_error = "Ring event delivery is not ready"
        incidents = {
            camera_id: {
                "phase": snapshot.phase,
                "generation": snapshot.generation,
                "media_ready": snapshot.media_ready,
                "motion_published": snapshot.motion_published,
                "failure": snapshot.failure,
            }
            for camera_id, coordinator in sorted(self._incidents.items())
            if authority_current
            if (snapshot := coordinator.snapshot()).phase != "idle"
        }
        uptime = None
        if self._started_at is not None:
            uptime = max(0.0, time.monotonic() - self._started_at)
        diagnostic_budget = DiagnosticBudget()
        media_sessions = {
            camera_id: {
                "state": snapshot.state,
                "generation": snapshot.generation,
                "lease_count": snapshot.lease_count,
                "lease_purposes": snapshot.lease_purposes,
                "buffer_ready": snapshot.buffer_ready,
                "buffer_packets": snapshot.buffer_packets,
                "buffer_bytes": snapshot.buffer_bytes,
                "diagnostics": diagnostic_budget.get(session),
                "opus_frame_duration_ms": snapshot.opus_frame_duration_ms,
                "failure": snapshot.failure,
            }
            for camera_id, session in sorted(self._media_sessions.items())
            if (snapshot := session.snapshot()).lease_count > 0
            or snapshot.state is not MediaSessionState.IDLE
        }
        from halo_server.release_execution import release_status

        return {
            "release": release_status(),
            "version": __version__,
            "service": "running" if self._started_at is not None else "stopped",
            "shutdown_complete": self._shutdown_complete,
            "configuration": {
                "mode": self.configuration.mode.value,
                "revision": self.configuration.revision,
            },
            "homekit": self._homekit_bridge.status()
            if self._homekit_bridge is not None
            else {
                "requested": False,
                "state": "disabled",
                "reason": None,
                "transport_ready": False,
                "camera_ready": False,
            },
            "uptime_seconds": uptime,
            "account": {
                "authenticated": bool(client and client.is_authenticated),
                "email": self._sessions.account_email,
                "restoring": self._restoring,
                "integrations_ready": bool(
                    client
                    and client.is_authenticated
                    and self._account_integrations_ready
                    and authority_current
                    and events_ready
                ),
                "last_error": account_error,
            },
            "events": {
                "connection": self._event_state
                if authority_current
                else EventConnectionState.OFFLINE,
                "expired": self._expired_events if authority_current else 0,
                "listener": event_health,
                "enrollment": summarize_push_enrollment(inventory) if authority_current else None,
                "processing": dict(self._event_counts) if authority_current else {},
                "recent": list(self._recent_events)[-25:] if authority_current else [],
            },
            "cameras": devices,
            "incidents": incidents,
            "media": {
                "control": "lease_controlled",
                "retiring_upstreams": len(self._captures.retiring),
                "maximum_session_seconds": maximum_session_seconds(),
                "gateway": {
                    "enabled": self._rtsp_gateway is not None,
                    "host": (self._rtsp_gateway.host if self._rtsp_gateway is not None else None),
                    "port": (
                        self._rtsp_gateway.bound_port if self._rtsp_gateway is not None else None
                    ),
                },
                "active_upstreams": sum(
                    snapshot["state"] in {MediaSessionState.STARTING, MediaSessionState.READY}
                    for snapshot in media_sessions.values()
                ),
                "sessions": media_sessions if authority_current else {},
                "diagnostic_coverage": diagnostic_budget.report() if authority_current else None,
            },
            "integrations": self._plugin_status(),
            "recent_actions": list(self._recent_actions)[-25:] if authority_current else [],
        }

    async def _plugin_store(self):
        # Direct HomeKit start and status do not depend on the optional
        # integration store. Explicit plugin administration can still open it.
        async with self._plugin_store_lock:
            if self._plugin_tokens is None:
                self._plugin_tokens = await owned_thread(
                    PluginTokenStore, self.paths.integration_directory
                )
            return self._plugin_tokens

    async def _pair_plugin(self, label: str) -> dict[str, Any]:
        try:
            tokens = await self._plugin_store()
            issued = await asyncio.to_thread(tokens.create, label)
        except (PluginTokenStoreError, ValueError) as exc:
            raise AdminProtocolError(
                "plugin_pairing_failed",
                "Plugin credentials could not be created safely",
            ) from exc
        await self._refresh_plugin_clients()
        return {
            "client": issued.identity.as_dict(),
            "token": issued.token,
        }

    async def _revoke_plugin(self, client_id: str) -> dict[str, Any]:
        try:
            tokens = await self._plugin_store()
            revoked = await asyncio.to_thread(tokens.revoke, client_id)
        except (PluginTokenStoreError, ValueError) as exc:
            raise AdminProtocolError(
                "plugin_revocation_failed",
                "Plugin credentials could not be revoked safely",
            ) from exc
        if revoked and self._plugin_api is not None:
            await self._plugin_api.revoke_client(client_id)
        if revoked and self._rtsp_gateway is not None:
            try:
                await asyncio.to_thread(self._rtsp_gateway.rotate_credentials)
            except Exception as exc:
                try:
                    await asyncio.to_thread(self._rtsp_gateway.stop)
                except Exception as stop_error:
                    raise AdminProtocolError(
                        "plugin_revocation_failed",
                        "Plugin media credentials could not be revoked safely. "
                        "Media gateway shutdown is incomplete.",
                    ) from stop_error
                raise AdminProtocolError(
                    "plugin_revocation_failed",
                    "Plugin media credentials could not be revoked safely. "
                    "The media gateway was stopped.",
                ) from exc
        await self._refresh_plugin_clients()
        return {
            "client_id": client_id,
            "revoked": revoked,
        }

    async def _refresh_plugin_clients(self):
        try:
            tokens = await self._plugin_store()
            self._plugin_clients = tuple(await owned_thread(tokens.list_identities))
            self._plugin_error = None
        except PluginTokenStoreError:
            self._plugin_clients = ()
            self._plugin_error = "Plugin credentials could not be read safely"

    def _plugin_status(self) -> dict[str, Any]:
        # Device and intercom requests use status() on the event loop. Client
        # summaries are for display only, never for admission or revocation.
        return {
            "protocol_version": PLUGIN_PROTOCOL_VERSION,
            "event_epoch": self._plugin_events.epoch,
            "latest_event_sequence": self._plugin_events.latest_sequence,
            "clients": [identity.as_dict() for identity in self._plugin_clients],
            "error": self._plugin_error,
            "api": {
                "enabled": self._plugin_api is not None,
                "host": self._plugin_api.host if self._plugin_api is not None else None,
                "port": (self._plugin_api.bound_port if self._plugin_api is not None else None),
            },
        }

    async def _login(
        self,
        email: str,
        password: str,
        otp_code: str | None,
        *,
        expected_epoch: str | None = None,
    ) -> dict[str, Any]:
        async with self._session_change_lock:
            self._check_owner_epoch(expected_epoch)
            if self._stop_requested.is_set():
                raise AdminProtocolError("service_stopping", "Halo Server is stopping")
            try:
                client = await owned_thread(
                    self._sessions.login,
                    email,
                    password,
                    otp_code,
                    **self._account_admission_options(),
                )
            except Requires2FAError as exc:
                raise AdminProtocolError(
                    "two_factor_required",
                    "Ring requires a two-factor code",
                ) from exc
            except AuthenticationError as exc:
                raise AdminProtocolError(
                    "authentication_failed",
                    "Ring rejected the email, password, or two-factor code",
                ) from exc
            except SessionSupersededError as exc:
                raise AdminProtocolError(
                    "session_superseded",
                    "A newer Ring account operation replaced this login",
                ) from exc
            except CredentialStoreError as exc:
                raise AdminProtocolError(
                    "credential_storage_failed",
                    "The Ring session was valid but could not be stored safely",
                ) from exc
            except Exception as exc:
                raise AdminProtocolError(
                    "ring_unavailable",
                    "Ring login could not be completed",
                ) from exc
            if self._stop_requested.is_set() or self._sessions.active_client is not client:
                await owned_thread(self._sessions.shutdown)
                raise AdminProtocolError("service_stopping", "Halo Server is stopping")
            self._invalidate_media_access()
            self._accept_events = False
            self._listener_generation += 1
            self._account_integrations_ready = False
            native_error = None
            try:
                await self.homekit.detach()
            except Exception as exc:
                native_error = exc
                _log.exception("Native resources could not retire after account replacement")
            for camera_id, coordinator in self._incidents.items():
                self._handle_incident_actions(
                    camera_id,
                    coordinator.stop("account_replaced"),
                )
            await self._sync_rtsp_cameras([])
            await self._drain_media_tasks()
            await self._stop_media_sessions("account_replaced")
            self._retire_account_observations()
            self._media_client = client
            self._media_scope = self._current_account_scope()
            if native_error is not None:
                self._last_account_error = "Previous native media cleanup is still pending"
                raise AdminProtocolError(
                    "media_cleanup_failed",
                    "Ring login changed accounts, but previous media cleanup needs repair",
                ) from native_error
            if await self._reconcile_account_integrations(client):
                self._request_account_repair()
            return self.status()

    def _check_owner_epoch(self, expected_epoch: str | None):
        if expected_epoch is not None and expected_epoch != (
            f"{self._owner_boot_id}:{self._owner_activity.epoch}"
        ):
            raise AdminProtocolError("account_changed", "The observed Ring account changed")

    async def _logout(
        self, *, expected_epoch: str | None = None, rejected_client=None
    ) -> dict[str, Any]:
        async with self._session_change_lock:
            if rejected_client is not None and (
                self._sessions.active_client is not rejected_client or not self._sign_in_needed()
            ):
                return self.status()
            self._check_owner_epoch(expected_epoch)
            self._invalidate_media_access()
            self._accept_events = False
            self._listener_generation += 1
            self._account_integrations_ready = False
            self._repair_requested = False
            failures = []

            async def retire(operation):
                try:
                    await operation
                except Exception as exc:
                    failures.append(exc)
                    _log.exception("Account resource cleanup failed during logout")

            await retire(self.homekit.detach())
            await retire(self._device_monitor.close())
            listener = self._listener
            self._listener = None
            if listener is not None:
                await retire(asyncio.to_thread(listener.stop))
            for camera_id, coordinator in self._incidents.items():
                self._handle_incident_actions(
                    camera_id,
                    coordinator.stop("logout"),
                )
            await retire(self._sync_rtsp_cameras([]))
            await retire(self._drain_media_tasks())
            await retire(self._stop_media_sessions("logout"))
            self._retire_account_observations()
            self._media_client = None
            self._media_scope = None
            self._repair_requested = False
            self._account_integrations_ready = False
            logout_error: CredentialStoreError | None = None
            try:
                if rejected_client is not None:
                    # Retire media, devices and listeners without erasing the
                    # saved profile, unlike an owner-requested sign-out.
                    await owned_thread(self._sessions.shutdown)
                else:
                    await owned_thread(self._sessions.logout)
            except CredentialStoreError as exc:
                logout_error = exc
            self._event_state = EventConnectionState.OFFLINE
            self._last_account_error = None
            if logout_error is not None:
                raise AdminProtocolError(
                    "credential_storage_failed",
                    "Ring credentials could not be cleared safely",
                ) from logout_error
            if failures:
                self._last_account_error = "Ring signed out; previous media cleanup needs repair"
                raise AdminProtocolError(
                    "media_cleanup_failed",
                    "Ring signed out, but previous media cleanup needs repair",
                ) from ExceptionGroup("Account cleanup failed", failures)
            return self.status()

    async def _replace_listener(self, client) -> None:
        if self._stop_requested.is_set():
            return
        self._accept_events = False
        self._listener_generation += 1
        generation = self._listener_generation
        previous = self._listener if self._listener is not None else self._starting_listener
        if previous is not None:
            # Keep ownership through a stop timeout. A repair must retry that
            # same stop before it may open a second push receiver.
            await owned_thread(previous.stop)
            self._listener = None
            self._starting_listener = None
            if self._stop_requested.is_set():
                return
        listener_args = (
            client,
            lambda event: self._receive_event(generation, event),
            lambda state: self._receive_event_state(generation, state),
        )
        prepare_credentials = getattr(
            self._sessions,
            "prepare_event_listener_credentials",
            None,
        )
        if callable(prepare_credentials):
            credentials, credentials_updated_callback = await owned_thread(
                prepare_credentials,
                client,
            )
            if self._stop_requested.is_set():
                return
            listener = self._listener_factory(
                *listener_args,
                credentials=credentials,
                credentials_updated_callback=credentials_updated_callback,
            )
        else:
            listener = self._listener_factory(*listener_args)
        # Keep an in-progress listener reachable by the shutdown owner even
        # while the thread waiting for startup has not returned.
        self._starting_listener = listener
        try:
            future = listener.start()
            wait_until_started = getattr(listener, "wait_until_started", None)
            if callable(wait_until_started):
                await owned_thread(wait_until_started)
        except BaseException:
            self._event_state = EventConnectionState.OFFLINE
            if not self._stop_requested.is_set() and self._starting_listener is listener:
                with contextlib.suppress(Exception):
                    await owned_thread(listener.stop)
                    self._starting_listener = None
            raise
        if self._stop_requested.is_set() or self._starting_listener is not listener:
            return
        self._starting_listener = None
        self._listener = listener
        self._accept_events = True
        add_done_callback = getattr(future, "add_done_callback", None)
        if callable(add_done_callback):
            add_done_callback(
                lambda completed: self._receive_listener_completion(
                    generation,
                    listener,
                    completed,
                )
            )

    def _receive_listener_completion(self, generation: int, listener, future) -> None:
        try:
            error = future.exception()
        except (asyncio.CancelledError, concurrent.futures.CancelledError):
            error = None
        except BaseException as exc:
            error = exc
        loop = self._main_loop
        if loop is None or loop.is_closed():
            return
        loop.call_soon_threadsafe(
            self._listener_completed,
            generation,
            listener,
            error,
        )

    def _listener_completed(self, generation: int, listener, error: BaseException | None) -> None:
        if (
            generation != self._listener_generation
            or listener is not self._listener
            or not self._accept_events
            or self._stop_requested.is_set()
        ):
            return
        self._listener = None
        self._accept_events = False
        self._event_state = EventConnectionState.OFFLINE
        client = self._sessions.active_client
        if client is None or not client.is_authenticated or not self._account_authority_current():
            self._account_integrations_ready = False
            self._notify_homekit_inventory()
        if self._sign_in_needed():
            self._last_account_error = "Ring sign-in needed"
            return
        self._last_account_error = "Ring event listener stopped; retrying"
        if error is None:
            _log.warning("Ring event listener stopped unexpectedly; repairing")
        else:
            _log.error(
                "Ring event listener terminated; repairing: %s",
                error,
                exc_info=(type(error), error, error.__traceback__),
            )
        self._request_account_repair()

    def _receive_event(
        self,
        generation: int,
        event: NormalizedRingEvent,
    ) -> None:
        loop = self._main_loop
        if (
            loop is None
            or loop.is_closed()
            or generation != self._listener_generation
            or not self._accept_events
        ):
            return
        counts = self._event_counts
        source_device = self._find_media_device(event.camera_id)
        if source_device is None:
            # Do not enqueue unknown camera traffic. The counter object is
            # retired with the account, including callbacks still in flight.
            if generation == self._listener_generation:
                counts["unknown_device"] += 1
            return
        loop.call_soon_threadsafe(self._process_listener_event, generation, event, source_device)

    def _receive_event_state(
        self,
        generation: int,
        state: EventConnectionState,
    ) -> None:
        loop = self._main_loop
        if loop is None or loop.is_closed() or generation != self._listener_generation:
            return
        loop.call_soon_threadsafe(self._set_event_state, generation, state)

    def _set_event_state(
        self,
        generation: int,
        state: EventConnectionState,
    ) -> None:
        if generation != self._listener_generation or not self._account_authority_current():
            return
        if self._event_state != state:
            self._owner_activity.record(
                "connection",
                "ring_events",
                str(state),
                expected_scope=self._current_account_scope(),
            )
        self._event_state = state
        self._notify_homekit_inventory()

    def _process_listener_event(
        self,
        generation: int,
        event: NormalizedRingEvent,
        source_device=None,
    ) -> None:
        if (
            generation != self._listener_generation
            or not self._accept_events
            or not self._account_authority_current()
        ):
            return
        if source_device is None or self._find_media_device(event.camera_id) is not source_device:
            self._event_counts["device_rejected"] += 1
            return
        self._process_event(event)

    def _process_event(self, event: NormalizedRingEvent) -> None:
        now = time.monotonic()
        wall_now = time.time()
        remaining = event.remaining_seconds(wall_now=wall_now, now=now)
        eligible = event.type in {RingEventType.MOTION, RingEventType.DOORBELL}
        if eligible and not remaining:
            self._expired_events += 1
            return
        self._recent_events.append(
            {
                "event_id": event.event_id,
                "camera_id": event.camera_id,
                "camera_name": event.camera_name,
                "type": event.type,
                "source_kind": event.source_kind,
                "occurred_at": event.occurred_at,
                "received_at": event.received_at,
                "is_update": event.is_update,
            }
        )
        if not eligible:
            self._event_counts["unsupported"] += 1
            return
        coordinator = self._incidents.setdefault(
            event.camera_id, IncidentCoordinator(capture=False)
        )
        previous = coordinator.snapshot()
        trigger_at = max(0, min(now, event.received_at, now - (wall_now - event.occurred_at)))
        if event.type is RingEventType.MOTION:
            actions = coordinator.on_motion(
                event.event_id,
                is_update=event.is_update,
                trigger_at=trigger_at,
                expires_in=remaining,
                now=now,
            )
        else:
            actions = coordinator.on_doorbell(
                event.event_id, is_update=event.is_update, trigger_at=trigger_at, now=now
            )
        # A notification is not a media consumer. Compatibility clients request
        # their own lease, and HomeKit handles recording admission separately.
        self._handle_incident_actions(
            event.camera_id, actions, source_received_at=event.received_at
        )
        snapshot = coordinator.snapshot()
        if snapshot.distinct_signals == previous.distinct_signals:
            self._event_counts["update" if event.is_update else "duplicate"] += 1
            return
        self._event_counts["distinct"] += 1
        # Recording grants ignore older triggers. Activity still represents
        # every distinct physical event accepted by the coordinator.
        self._owner_activity.record(
            "event",
            str(event.type),
            "received",
            camera_id=event.camera_id,
            expected_scope=self._current_account_scope(),
        )
        if self._homekit_bridge is not None and self._account_authority_current():
            if not actions:
                # A retrigger extends the source expiry even without a new edge.
                self._homekit_bridge.notify_event()
            from halo_server.media.recording_policy import EVENT_OPEN_SECONDS

            expires = min(now + remaining, trigger_at + EVENT_OPEN_SECONDS)
            if snapshot.trigger_number == previous.trigger_number:
                self._event_counts["recording_too_late" if expires <= now else "out_of_order"] += 1
            elif expires > now:
                offered = self._homekit_bridge.offer_recording(
                    event.camera_id,
                    started_at=trigger_at,
                    expires=expires,
                    received_at=event.received_at,
                )
                self._event_counts["recording_offered" if offered else "recording_not_armed"] += 1
            else:
                self._event_counts["recording_too_late"] += 1
                self._homekit_bridge.expired_trigger(
                    event.camera_id, started_at=trigger_at, received_at=event.received_at
                )

    def _timer_stopped(self, task: asyncio.Task) -> None:
        if task is self._tick_task and not self._stop_requested.is_set():
            # A global fault must not leave a running service without expiry.
            _log.error("Incident timer stopped unexpectedly, requesting service shutdown")
            self.request_stop()

    def _expiry_failed(self, camera_id: str, session: CameraMediaSession, reason: str) -> None:
        if self._media_sessions.get(camera_id) is not session:
            return
        _log.error("Retiring camera after expiry failure camera_id=%s reason=%s", camera_id, reason)
        self._fence_camera_privacy_changes((camera_id,), reason)

    def _expire_camera(self, camera_id: str, session: CameraMediaSession) -> None:
        if self._expiry_workers is None:
            self._expiry_workers = ExpiryWorkers()
        try:
            worker = self._expiry_workers.submit(session.expire)
        except Exception:
            self._expiry_failed(camera_id, session, "expiry_unavailable")
            return

        def timeout() -> None:
            if not worker.done():
                worker.cancel()  # Only queued work can be cancelled.
                self._expiry_failed(camera_id, session, "expiry_timeout")

        def finished(task: asyncio.Future) -> None:
            deadline.cancel()
            self._expiry_tasks.pop(camera_id, None)
            if not task.cancelled() and (failure := task.result()) is not None:
                _log.error("Camera expiry failed camera_id=%s error_class=%s", camera_id, failure)
                self._expiry_failed(camera_id, session, "expiry_failed")

        deadline = asyncio.get_running_loop().call_later(MEDIA_EXPIRY_TIMEOUT, timeout)
        task = self._expiry_tasks[camera_id] = asyncio.wrap_future(worker)
        task.add_done_callback(finished)

    def _schedule_media_expiry(self) -> None:
        # One outstanding worker per camera, even if a native stop stalls.
        # Never let one slow camera delay another camera's lease or privacy check.
        if self._stop_requested.is_set():
            return
        for camera_id, session in tuple(self._media_sessions.items()):
            if camera_id not in self._expiry_tasks:
                self._expire_camera(camera_id, session)

    async def _tick_incidents(self) -> None:
        while not self._stop_requested.is_set():
            await asyncio.sleep(TICK_INTERVAL)
            if self._stop_requested.is_set():
                return
            self._fence_camera_privacy_changes(self._camera_privacy.expire())
            try:
                await self._owner_admin.stream_capture.reconcile()
            except Exception:
                _log.exception("Diagnostic capture cleanup failed")
            for camera_id, coordinator in list(self._incidents.items()):
                self._handle_incident_actions(camera_id, coordinator.tick())
            self._schedule_media_expiry()

    async def _refresh_inventory_loop(self) -> None:
        failures = 0
        while not self._stop_requested.is_set():
            delay = INVENTORY_REFRESH_INTERVAL_SECONDS
            if 0 < failures <= len(INVENTORY_RETRY_DELAYS):
                limit = INVENTORY_RETRY_DELAYS[failures - 1]
                delay = min(delay, random.uniform(0.9 * limit, limit))
            try:
                await asyncio.wait_for(
                    self._stop_requested.wait(),
                    timeout=delay,
                )
                return
            except TimeoutError:
                pass
            await self._device_monitor.reconcile()
            # Only a real inventory receipt can renew camera permissions.
            # After the short retry sequence, fall back to normal polling.
            if await self._refresh_active_inventory():
                failures = min(failures + 1, len(INVENTORY_RETRY_DELAYS) + 1)
            else:
                failures = 0

    async def _retire_rejected_session(self, client) -> None:
        try:
            await self._logout(rejected_client=client)
        except Exception:
            _log.exception("Rejected Ring session cleanup failed")

    async def _refresh_active_inventory(self) -> bool:
        """Return whether the same session needs a retry after a failed read."""
        if self._stop_requested.is_set():
            return False
        client = self._sessions.active_client
        if client is not None and self._sign_in_needed():
            await self._retire_rejected_session(client)
            return False
        refresh = getattr(client, "refresh_devices", None)
        if (
            client is None
            or not client.is_authenticated
            or self._media_client is not client
            or not callable(refresh)
        ):
            return False
        epoch = self._media_epoch
        try:
            devices = await owned_thread(refresh)
        except asyncio.CancelledError:
            raise
        except Exception:
            if self._sessions.active_client is client:
                if self._sign_in_needed():
                    await self._retire_rejected_session(client)
                else:
                    _log.exception("Ring camera inventory refresh failed")
                    return self._media_client is client and epoch == self._media_epoch
            return False

        receipt = getattr(client, "_last_device_update_receipt", None)
        if (
            type(receipt) is tuple
            and len(receipt) == 2
            and type(receipt[1]) is int
            and receipt[1] >= 0
        ):
            refreshed_at, lighting_revision = receipt
        else:
            # Injected/older clients cannot prove when their cached rows were
            # read relative to a mutation. Keep light state unknown.
            refreshed_at = getattr(client, "_last_device_update_at", None)
            lighting_revision = -1

        async with self._session_change_lock:
            if (
                epoch != self._media_epoch
                or self._sessions.active_client is not client
                or self._media_client is not client
            ):
                return False
            camera_ids = [device["id"] for device in summarize_cameras(devices)]
            self._remember_camera_privacy(client)
            try:
                await self._sync_rtsp_cameras(camera_ids)
                await self._reconcile_refreshed_media(camera_ids)
                await self.homekit.reconcile()
                self._remember_control_observations(
                    client,
                    refreshed_at=refreshed_at,
                    lighting_revision=lighting_revision,
                )
                self._notify_homekit_inventory()
            except asyncio.CancelledError:
                raise
            except Exception:
                if self._sessions.active_client is client:
                    self._account_integrations_ready = False
                    self._last_account_error = (
                        "Ring camera inventory integrations are unavailable; retrying"
                    )
                    _log.exception("Ring camera inventory integration failed")
                    self._request_account_repair()
        return False

    async def _reconcile_refreshed_media(self, camera_ids: list[str]) -> None:
        available = set(camera_ids)

        def source_current(camera_id: str, session: CameraMediaSession) -> bool:
            owns_source = getattr(session, "owns_source", None)
            return camera_id in available and (
                not callable(owns_source)
                or owns_source(self._media_client, self._find_media_device(camera_id))
            )

        async def reconcile(camera_id: str, session: CameraMediaSession) -> None:
            snapshot = session.snapshot()
            if source_current(camera_id, session) and (
                snapshot.lease_count > 0 or snapshot.state is not MediaSessionState.IDLE
            ):
                return
            async with self._camera_media_lock(camera_id):
                if self._media_sessions.get(camera_id) is not session:
                    return
                snapshot = session.snapshot()
                if source_current(camera_id, session) and (
                    snapshot.lease_count > 0 or snapshot.state is not MediaSessionState.IDLE
                ):
                    return
                self._captures.retire(camera_id, session)
                self._intercom_leases.pop(camera_id, None)
                await owned_thread(session.stop_all, "inventory_refreshed")
                self._captures.finish_retirement(camera_id, session)

        await asyncio.gather(
            *(
                reconcile(camera_id, session)
                for camera_id, session in list(self._media_sessions.items())
            )
        )

    def _handle_incident_actions(
        self,
        camera_id: str,
        actions: list[IncidentAction],
        *,
        source_received_at: float | None = None,
    ) -> None:
        for action in actions:
            if not self._account_authority_current():
                continue
            self._recent_actions.append(
                {
                    "camera_id": camera_id,
                    "type": action.type,
                    "generation": action.generation,
                    "reason": action.reason,
                    "event_id": action.event_id,
                }
            )
            if action.type in {
                IncidentActionType.MEDIA_READY,
                IncidentActionType.MEDIA_FAILED,
                IncidentActionType.MOTION_ON,
                IncidentActionType.MOTION_OFF,
                IncidentActionType.DOORBELL,
            }:
                scope = (
                    self._media_scope
                    if hasattr(self._sessions, "active_scope")
                    else id(self._media_client)
                    if self._media_client is not None
                    else None
                )
                try:
                    published = self._plugin_events.publish(
                        action.type,
                        camera_id=camera_id,
                        payload={
                            "generation": action.generation,
                            "reason": action.reason,
                            "event_id": action.event_id,
                        },
                        expected_scope=scope,
                    )
                    if self._homekit_bridge is not None:
                        self._homekit_bridge.notify_event(published, received_at=source_received_at)
                except EventJournalError:
                    # A manager thread can publish a replacement while this
                    # event-loop callback serializes an old source fact.
                    continue

    def _create_media_session(self, camera_id: str) -> CameraMediaSession | None:
        if camera_id in self._expiry_tasks or not self._captures.can_admit(camera_id):
            return None
        client = self._media_client
        if client is None or not self._account_authority_current():
            return None
        device = self._find_media_device(camera_id)
        if device is None:
            return None
        trace = self._owner_admin.stream_capture.trace_for(camera_id)
        session = self._media_session_factory(
            client,
            device,
            legacy_audio_enabled=self.configuration.compatibility_enabled,
            **(
                {"source_budget": self._source_budget}
                if self._media_session_factory is CameraMediaSession
                else {}
            ),
            **({"diagnostic_trace": trace} if trace is not None else {}),
        )
        audio_gate = getattr(session, "set_source_audio_admission", None)
        if callable(audio_gate):
            privacy_epoch = self._camera_privacy_epoch(camera_id, homekit=True)
            audio_gate(lambda: self._camera_source_audio_current(camera_id, privacy_epoch))
        self._media_sessions[camera_id] = session
        return session

    def _camera_source_audio_current(self, camera_id, epoch):
        # Ring's receive callbacks must not wait behind account persistence or
        # policy updates. A contended authority read drops audio, never permits it.
        acquired = []
        try:
            for lock in (getattr(self._sessions, "_lock", None), self._camera_privacy._lock):
                if lock is not None:
                    if not lock.acquire(blocking=False):
                        return False
                    acquired.append(lock)
            return epoch == self._camera_privacy_epoch(
                camera_id, homekit=True
            ) and self._camera_privacy_allowed(camera_id, "audio", homekit=True)
        finally:
            for lock in reversed(acquired):
                lock.release()

    def _remember_camera_privacy(self, client):
        if client is not self._media_client or not self._account_authority_current():
            self._fence_camera_privacy_changes(self._camera_privacy.invalidate())
            return
        from halo_server.ring.devices import CAMERA_FAMILIES

        devices = [
            device
            for device in client.all_devices
            if getattr(device, "family", None) in CAMERA_FAMILIES
        ]
        changed = self._camera_privacy.observe(
            self._current_account_scope(),
            client,
            devices,
            getattr(client, "_camera_privacy_receipt", None),
        )
        self._fence_camera_privacy_changes(changed)

    def _camera_privacy_allowed(self, camera_id, purpose, *, homekit=False):
        client = self._media_client
        return bool(
            client is not None
            and self._account_authority_current()
            and self._account_integrations_ready
            and client.is_authenticated
            and self._camera_privacy.current(
                self._current_account_scope(), client, camera_id, self._find_media_device(camera_id)
            )
            and self._camera_privacy.allowed(camera_id, purpose, homekit=homekit)
        )

    def _camera_privacy_epoch(self, camera_id, *, homekit=False):
        return (self._media_epoch, self._camera_privacy.epoch(camera_id, homekit=homekit))

    def _camera_privacy_admission(self, camera_id, purpose, homekit, admission):
        if purpose in {LeasePurpose.SCRYPTED_LIVE, LeasePurpose.EVENT}:
            homekit = False
        epoch = self._camera_privacy_epoch(camera_id, homekit=homekit)
        return lambda: (
            epoch == self._camera_privacy_epoch(camera_id, homekit=homekit)
            and self._camera_privacy_allowed(camera_id, purpose, homekit=homekit)
            and (admission is None or admission())
        )

    def _fence_camera_privacy_changes(self, camera_ids, reason="camera_privacy_changed"):
        if not camera_ids:
            return
        for camera_id in camera_ids:
            session = self._media_sessions.get(camera_id)
            if session is None:
                continue
            self._captures.retire(camera_id, session)
            self._intercom_leases.pop(camera_id, None)
            fence = getattr(session, "fence", None)
            requests = fence(reason) if callable(fence) else None

            async def stop(camera_id=camera_id, session=session, requests=requests):
                async with self._camera_media_lock(camera_id):
                    if requests is None:
                        await owned_thread(session.stop_all, reason)
                    else:
                        await owned_thread(session.finish_fence, requests)
                    self._captures.finish_retirement(camera_id, session)

            task = asyncio.create_task(stop(), name="camera-privacy-cleanup")
            self._media_tasks.add(task)
            task.add_done_callback(self._media_task_done)
        self._notify_homekit_inventory()

    def camera_privacy_list(self):
        scope = self._current_account_scope()
        available = (
            isinstance(scope, AccountScope)
            and self._media_client is not None
            and self._account_authority_current()
            and self._account_integrations_ready
            and self._media_client.is_authenticated
            and self._camera_privacy.available
        )
        cameras = []
        if available:
            for camera in summarize_cameras(self._media_client.all_devices):
                camera_id = camera["id"]
                if self._camera_privacy.current(
                    scope, self._media_client, camera_id, self._find_media_device(camera_id)
                ):
                    cameras.append(self._camera_privacy.view(camera_id))
        return {
            "profile_id": scope.profile_id if isinstance(scope, AccountScope) else None,
            "account_generation": scope.generation if isinstance(scope, AccountScope) else None,
            "available": bool(available),
            "cameras": cameras,
        }

    async def camera_privacy_set(
        self, *, profile_id, account_generation, camera_id, mode, expected_revision
    ):
        try:
            Preference(profile_id, camera_id, mode, expected_revision)
        except (CameraPrivacyError, TypeError):
            raise AdminProtocolError("bad_params", "Camera privacy settings are invalid") from None
        if (
            not valid_profile_id(profile_id)
            or type(account_generation) is not int
            or account_generation < 1
        ):
            raise AdminProtocolError("bad_params", "Camera privacy account is invalid")
        async with self._session_change_lock:
            scope = self._current_account_scope()
            if (
                not isinstance(scope, AccountScope)
                or scope.profile_id != profile_id
                or scope.generation != account_generation
                or not self._account_integrations_ready
                or not self._account_authority_current()
                or not self._camera_privacy.current(
                    scope, self._media_client, camera_id, self._find_media_device(camera_id)
                )
            ):
                raise AdminProtocolError(
                    "account_changed", "Camera privacy account changed; refresh first"
                )
            current = self._camera_privacy.view(camera_id)
            if current["revision"] != expected_revision:
                raise AdminProtocolError(
                    "configuration_conflict", "Camera privacy changed; refresh first"
                )
            changing = current["mode"] != mode
            # Reject a known stale CAS without disrupting viewers. A genuine
            # change fences before durable I/O; an idempotent save still checks
            # disk CAS, but keeps current captures when no authority changed.
            if changing:
                self._fence_camera_privacy_changes(self._camera_privacy.begin_change(camera_id))
            saved_changes = set()
            try:
                saved_changes = await owned_thread(
                    self._camera_privacy.set_mode,
                    profile_id,
                    camera_id,
                    mode,
                    expected_revision=expected_revision,
                )
            except CameraPrivacyConflict:
                raise AdminProtocolError(
                    "configuration_conflict", "Camera privacy changed; refresh first"
                ) from None
            except CameraPrivacyError:
                raise AdminProtocolError(
                    "configuration_unavailable", "Camera privacy could not be saved"
                ) from None
            finally:
                self._fence_camera_privacy_changes(
                    saved_changes | self._camera_privacy.finish_change(camera_id)
                )
            if self._current_account_scope() != scope or not self._account_authority_current():
                raise AdminProtocolError(
                    "account_changed", "Camera privacy account changed; refresh first"
                )
            row = self._camera_privacy.view(camera_id)
            return {
                "status": "completed",
                "profile_id": profile_id,
                "account_generation": account_generation,
                "camera_id": camera_id,
                "revision": row["revision"],
                "mode": row["mode"],
            }

    def _camera_source_current(self, camera_id: str, session: CameraMediaSession) -> bool:
        owns_source = getattr(session, "owns_source", None)
        return self._account_authority_current() and (
            not callable(owns_source)
            or owns_source(self._media_client, self._find_media_device(camera_id))
        )

    def _find_media_device(self, camera_id: str):
        client = self._media_client
        if client is None or not self._account_authority_current():
            return None
        return unique_device(client, camera_id)

    async def _drain_media_tasks(self) -> None:
        while self._media_tasks:
            await asyncio.gather(*list(self._media_tasks), return_exceptions=True)

    def _media_task_done(self, task: asyncio.Task) -> None:
        self._media_tasks.discard(task)
        if task.cancelled():
            return
        try:
            error = task.exception()
        except asyncio.CancelledError:
            return
        if error is not None:
            _log.error(
                "Background media action failed: %s",
                error,
                exc_info=(type(error), error, error.__traceback__),
            )

    async def _stop_media_sessions(self, reason: str) -> None:
        self._invalidate_media_access(reason)
        # Join privacy retirement already scheduled by invalidation; do not
        # issue a second stop for a receiver whose first teardown is in flight.
        await self._drain_media_tasks()
        sessions = list((self._captures.retiring | self._media_sessions).items())
        for camera_id, session in sessions:
            self._captures.retire(camera_id, session)
        self._intercom_leases.clear()
        if sessions:

            async def stop_session(
                camera_id: str,
                session: CameraMediaSession,
            ) -> None:
                async with self._camera_media_lock(camera_id):
                    await owned_thread(session.stop_all, reason)
                    self._captures.finish_retirement(camera_id, session)

            results = await asyncio.gather(
                *(stop_session(camera_id, session) for camera_id, session in sessions),
                return_exceptions=True,
            )
            failures = [result for result in results if isinstance(result, Exception)]
            if failures:
                raise ExceptionGroup("Halo media session shutdown failed", failures)

    async def _sync_rtsp_cameras(self, camera_ids: list[str] | None = None) -> None:
        gateway = self._rtsp_gateway
        if gateway is None:
            return
        if camera_ids is None:
            client = self._media_client
            devices = summarize_cameras(client.all_devices if client is not None else [])
            camera_ids = [device["id"] for device in devices]
        await owned_thread(gateway.sync_cameras, camera_ids)

    def _open_rtsp_consumer(self, camera_id: str) -> BufferedMediaConsumer:
        session, lease_id = self._run_gateway_call(self._acquire_rtsp_consumer(camera_id))
        return BufferedMediaConsumer(
            buffer=session.buffer,
            renew_callback=lambda: self._renew_rtsp_consumer(camera_id, lease_id),
            close_callback=lambda: self._close_rtsp_consumer(camera_id, lease_id),
            validity_callback=lambda: (
                self._account_authority_current()
                and self._media_sessions.get(camera_id) is session
                and self._camera_source_current(camera_id, session)
                and self._camera_privacy_allowed(camera_id, LeasePurpose.SCRYPTED_LIVE)
                and (
                    not callable(getattr(session, "is_lease_active", None))
                    or session.is_lease_active(lease_id)
                )
            ),
        )

    async def _acquire_rtsp_consumer(
        self,
        camera_id: str,
    ) -> tuple[CameraMediaSession, str]:
        return await self._acquire_camera_consumer(camera_id, LeasePurpose.SCRYPTED_LIVE)

    async def _acquire_camera_consumer(
        self,
        camera_id: str,
        purpose: LeasePurpose,
        *,
        admission: Callable[[], bool] | None = None,
        homekit: bool = False,
    ) -> tuple[CameraMediaSession, str]:
        admission = self._camera_privacy_admission(camera_id, purpose, homekit, admission)
        prefixes = {
            LeasePurpose.HOMEKIT_LIVE: "homekit",
            LeasePurpose.SCRYPTED_LIVE: "rtsp",
            LeasePurpose.HOMEKIT_RECORDING: "homekit-recording",
        }
        if purpose not in prefixes:
            raise ValueError(
                "camera consumer purpose must be a supported native or live integration"
            )
        async with self._camera_media_lock(camera_id):
            _require_source_admission(admission)
            epoch = self._media_epoch
            if self._media_client is None or not self._account_authority_current():
                raise RuntimeError("camera account authority is unavailable")
            session = self._media_sessions.get(camera_id)
            if session is None:
                session = self._create_media_session(camera_id)
            if session is None:
                raise RuntimeError("camera is unavailable")
            if not self._camera_source_current(camera_id, session):
                raise RuntimeError("camera source reconciliation is pending")
            lease_id = f"{prefixes[purpose]}-{uuid.uuid4().hex}"
            await acquire_owned(session, purpose, lease_id)
            if (
                epoch != self._media_epoch
                or self._media_sessions.get(camera_id) is not session
                or not self._account_authority_current()
                or (admission is not None and not admission())
                or not self._camera_source_current(camera_id, session)
            ):
                await owned_thread(session.release, lease_id)
                raise RuntimeError("camera media ownership changed")
            return session, lease_id

    async def _renew_camera_consumer(
        self,
        camera_id: str,
        session: CameraMediaSession,
        lease_id: str,
        *,
        admission: Callable[[], bool],
    ) -> bool:
        async with self._camera_media_lock(camera_id):
            if (
                self._media_sessions.get(camera_id) is not session
                or not self._camera_source_current(camera_id, session)
                or not admission()
            ):
                return False
            lease = await owned_thread(session.renew, lease_id)
            return (
                lease is not None
                and self._media_sessions.get(camera_id) is session
                and self._camera_source_current(camera_id, session)
                and admission()
            )

    async def _release_camera_consumer(
        self,
        camera_id: str,
        session: CameraMediaSession,
        lease_id: str,
    ) -> None:
        async with self._camera_media_lock(camera_id):
            await owned_thread(session.release, lease_id)
            self._captures.finish_retirement(camera_id, session)

    def _renew_rtsp_consumer(self, camera_id: str, lease_id: str) -> bool:
        try:
            return bool(
                self._run_gateway_call(self._renew_rtsp_consumer_async(camera_id, lease_id))
            )
        except Exception:
            _log.exception("Could not renew RTSP media lease for camera %s", camera_id)
            return False

    async def _renew_rtsp_consumer_async(self, camera_id: str, lease_id: str) -> bool:
        async with self._camera_media_lock(camera_id):
            epoch = self._media_epoch
            session = self._media_sessions.get(camera_id)
            if session is None or not self._account_authority_current():
                return False
            if not self._camera_source_current(
                camera_id, session
            ) or not self._camera_privacy_allowed(camera_id, LeasePurpose.SCRYPTED_LIVE):
                return False
            lease = await asyncio.to_thread(session.renew, lease_id)
            return bool(
                lease is not None
                and epoch == self._media_epoch
                and self._media_sessions.get(camera_id) is session
                and self._camera_source_current(camera_id, session)
                and self._camera_privacy_allowed(camera_id, LeasePurpose.SCRYPTED_LIVE)
            )

    def _close_rtsp_consumer(self, camera_id: str, lease_id: str) -> None:
        try:
            self._run_gateway_call(self._close_rtsp_consumer_async(camera_id, lease_id))
        except Exception:
            _log.exception("Could not release RTSP media lease for camera %s", camera_id)

    async def _close_rtsp_consumer_async(self, camera_id: str, lease_id: str) -> None:
        async with self._camera_media_lock(camera_id):
            session = self._media_sessions.get(camera_id)
            if session is not None:
                await owned_thread(session.release, lease_id)

    async def _open_plugin_intercom(
        self, camera_id: str, *, admission: Callable[[], bool] | None = None
    ) -> PluginIntercomStream:
        return await self._open_camera_speaker(camera_id, admission=admission)

    async def _open_camera_speaker(
        self,
        camera_id: str,
        *,
        admission: Callable[[], bool] | None = None,
        homekit: bool = False,
    ) -> PluginIntercomStream:
        admission = self._camera_privacy_admission(camera_id, "talkback", homekit, admission)
        async with self._camera_media_lock(camera_id):
            _require_plugin_admission(admission, intercom=True)
            epoch = self._media_epoch
            if camera_id in self._intercom_leases:
                raise PluginIntercomOpenError(
                    "intercom_busy",
                    "Another intercom session is already active for this camera",
                    status=409,
                )
            device = self._find_media_device(camera_id)
            if device is None:
                raise PluginIntercomOpenError(
                    "camera_unavailable",
                    "Ring camera is unavailable",
                    status=404,
                )
            if not supports_ring_camera_intercom(device):
                raise PluginIntercomOpenError(
                    "intercom_unsupported",
                    "This Ring camera does not support Halo intercom",
                    status=404,
                )
            session = self._media_sessions.get(camera_id)
            if session is None:
                session = self._create_media_session(camera_id)
            if session is None:
                raise PluginIntercomOpenError(
                    "camera_unavailable",
                    "Ring camera is unavailable",
                    status=404,
                )
            if not self._camera_source_current(camera_id, session):
                raise PluginIntercomOpenError(
                    "camera_unavailable",
                    "Camera source reconciliation is pending",
                    status=503,
                )
            lease_id = f"intercom-{uuid.uuid4().hex}"
            self._intercom_leases[camera_id] = lease_id
            try:
                await acquire_owned(session, LeasePurpose.INTERCOM, lease_id)
                _require_plugin_admission(admission, intercom=True)
                intercom_generation = session.intercom_generation(lease_id)
                if intercom_generation is None:
                    raise RuntimeError("intercom lease did not become active")
                if (
                    epoch != self._media_epoch
                    or self._media_sessions.get(camera_id) is not session
                    or not self._account_authority_current()
                    or not self._camera_source_current(camera_id, session)
                ):
                    raise RuntimeError("camera media ownership changed")
            except BaseException as exc:
                await owned_thread(session.release, lease_id)
                if self._intercom_leases.get(camera_id) == lease_id:
                    self._intercom_leases.pop(camera_id, None)
                if isinstance(exc, (asyncio.CancelledError, PluginIntercomOpenError)):
                    raise
                _log.exception("Could not start intercom for Ring camera %s", camera_id)
                raise PluginIntercomOpenError(
                    "intercom_start_failed",
                    "Halo Server could not start camera intercom",
                    status=503,
                ) from exc
            _log.info("Halo intercom service lease active camera_id=%s", camera_id)
            return _ServiceIntercomStream(
                self,
                camera_id,
                lease_id,
                intercom_generation,
                session,
                admission,
            )

    async def _renew_plugin_intercom(
        self,
        camera_id: str,
        lease_id: str,
        session: CameraMediaSession,
    ) -> bool:
        async with self._camera_media_lock(camera_id):
            epoch = self._media_epoch
            if (
                self._intercom_leases.get(camera_id) != lease_id
                or self._media_sessions.get(camera_id) is not session
                or not self._account_authority_current()
                or not self._camera_source_current(camera_id, session)
            ):
                return False
            lease = await asyncio.to_thread(session.renew, lease_id)
            if (
                lease is None
                or epoch != self._media_epoch
                or self._media_sessions.get(camera_id) is not session
            ):
                self._intercom_leases.pop(camera_id, None)
                return False
            return True

    async def _close_plugin_intercom(
        self,
        camera_id: str,
        lease_id: str,
        session: CameraMediaSession,
    ) -> None:
        async with self._camera_media_lock(camera_id):
            await owned_thread(session.release, lease_id)
            if session.intercom_generation(lease_id) is not None:
                raise RuntimeError("intercom lease is still active after release")
            if self._intercom_leases.get(camera_id) == lease_id:
                self._intercom_leases.pop(camera_id, None)
            _log.info("Halo intercom service lease released camera_id=%s", camera_id)

    def _remember_control_observations(
        self, client, *, refreshed_at=None, lighting_revision=None, observations=None
    ):
        # Preserve the read's provenance through copying. Ring-loop mutations
        # may race this daemon-loop code; never stamp old rows with a new revision.
        if lighting_revision is None:
            receipt = getattr(client, "_last_device_update_receipt", None)
            if type(receipt) is tuple and len(receipt) == 2:
                lighting_revision = receipt[1]
                if refreshed_at is None:
                    refreshed_at = receipt[0]
            else:
                lighting_revision = -1
        if type(lighting_revision) is not int or lighting_revision < 0:
            lighting_revision = -1
        if client is not self._media_client or not self._account_authority_current():
            self._control_observations = None
            return
        if refreshed_at is None:
            refreshed_at = getattr(client, "_last_device_update_at", None)
        if (
            type(refreshed_at) not in {int, float}
            or not math.isfinite(refreshed_at)
            or not 0 <= time.monotonic() - refreshed_at <= CONTROL_STATE_TTL
        ):
            self._control_observations = None
            return
        try:
            rows = (
                _camera_control_observations(tuple(client.all_devices))
                if observations is None
                else observations
            )
            self._control_observations = (
                client,
                self._current_account_scope(),
                refreshed_at,
                rows,
            )
            self._control_lighting_revision = lighting_revision
            window = getattr(client, "_last_device_read_window", None)
            self._control_read_started = window[0] if window and window[1] == refreshed_at else None
        except Exception:
            self._control_observations = None

    async def _refresh_control_observation(
        self, camera_id, client, device, epoch, acknowledgement, deadline, admission, siren=None
    ):
        """Confirm an acknowledged write using one later GET, never another write.

        Copy fields and their GET receipt on Ring's loop in one uninterrupted
        turn. Cached SDK wrappers alone cannot prove post-command state.
        """
        refresh = getattr(client, "_async_refresh_devices", None)
        if not callable(refresh):
            return
        acknowledged_revision, acknowledged_at = acknowledgement
        reservation = client_lighting(client)

        def current():
            return (
                epoch == self._media_epoch
                and self._sessions.active_client is client
                and self._media_client is client
                and self._account_authority_current()
                and self._account_integrations_ready
                and self._find_media_device(camera_id) is device
                and has_ring_camera_capability(device, "siren" if siren else "light")
                and (
                    siren.read_after == acknowledged_at
                    if siren
                    else reservation.observation_current(acknowledged_revision, camera_id)
                )
                and (admission is None or admission())
            )

        async def read():
            if not current():
                return None
            began = time.monotonic()
            # Forced refresh waits behind an older GET, then performs its own
            # GET. It must never share a request begun before the write's ACK.
            devices = await refresh(None, -1)
            receipt = getattr(client, "_last_device_update_receipt", None)
            if (
                not current()
                or type(receipt) is not tuple
                or len(receipt) != 2
                or type(receipt[0]) not in {int, float}
                or not math.isfinite(receipt[0])
                or not acknowledged_at <= began <= receipt[0] <= time.monotonic()
                or type(receipt[1]) is not int
                or (siren is None and receipt[1] < acknowledged_revision)
                or (siren is None and not reservation.observation_current(receipt[1], camera_id))
            ):
                return None
            return receipt, _camera_control_observations(tuple(devices))

        remaining = min(CONTROL_CONFIRMATION_TIMEOUT_SECONDS, deadline - time.monotonic())
        if remaining <= 0 or not current():
            return
        try:
            future = _submit_ring_coroutine(client, read())
            async with asyncio.timeout(remaining):
                result = await _await_concurrent_future(future)
        except asyncio.CancelledError:
            raise
        except Exception:
            # The write was acknowledged. An unavailable/late read is not a
            # safely-unsent failure and must never trigger another setter.
            return
        if result is None:
            return
        receipt, observations = result
        async with self._session_change_lock:
            if not current():
                return
            # The same actual GET may reveal a privacy revocation. Fence media
            # immediately; a control confirmation never grants capture demand.
            self._remember_camera_privacy(client)
            previous = self._control_observations
            if (
                previous is not None
                and previous[0] is client
                and previous[1] == self._current_account_scope()
                and previous[2] >= receipt[0]
            ):
                # A later periodic/other read may already contain an external
                # Ring-app Off. Do not replace it with an older confirmation.
                return
            self._remember_control_observations(
                client,
                refreshed_at=receipt[0],
                lighting_revision=receipt[1],
                observations=observations,
            )

    def _observed_camera_controls(self, camera_id, device):
        proof = self._control_observations
        if (
            proof is None
            or not self._account_authority_current()
            or not self._account_integrations_ready
        ):
            return None, None
        client, account, received_at, rows = proof
        row = rows.get(camera_id)
        if (
            client is not self._media_client
            or account != self._current_account_scope()
            or not 0 <= time.monotonic() - received_at <= CONTROL_STATE_TTL
            or row is None
            or row[0] is not device
        ):
            return None, None
        light = (
            row[1]
            if client_lighting(client).observation_current(
                self._control_lighting_revision, camera_id
            )
            else None
        )
        countdown = row[2]
        siren = self._camera_sirens.get(camera_id)
        if siren and siren.epoch == self._media_epoch and siren.read_after:
            started = self._control_read_started
            if started is None or started < siren.read_after:
                return light, None
        if countdown is None or (countdown > 0 and time.monotonic() - received_at >= countdown):
            return light, None
        return light, countdown > 0

    async def _set_plugin_camera_control(
        self,
        camera_id: str,
        control: str,
        on: bool,
        *,
        admission: Callable[[], bool] | None = None,
    ) -> None:
        await self._set_camera_control(camera_id, control, on, admission=admission)

    async def _set_camera_control(
        self,
        camera_id: str,
        control: str,
        on: bool,
        *,
        admission: Callable[[], bool] | None = None,
    ) -> None:
        if control != "light":
            return await self._set_camera_control_owned(camera_id, control, on, admission=admission)
        deadline = time.monotonic() + RING_CONTROL_TIMEOUT_SECONDS
        lighting = None
        if self._camera_light_pending >= CAMERA_LIGHT_PENDING_LIMIT:
            raise PluginCameraOperationError(
                "lighting_busy", "The camera lighting queue is full", status=409
            )
        self._camera_light_pending += 1
        try:
            # One deadline includes queueing, both ownership locks, the single
            # setter and readback. Waiting never renews the request's lifetime.
            async with asyncio.timeout(max(0.0, deadline - time.monotonic())):
                async with self._session_change_lock:
                    client, device = self._active_ring_camera(camera_id)
                    epoch, account = self._media_epoch, self._current_account_scope()
                    _require_plugin_admission(admission)
                    if not has_ring_camera_capability(device, "light") or not callable(
                        getattr(device, "async_set_light", None)
                    ):
                        raise PluginCameraOperationError(
                            "light_unsupported",
                            "This Ring camera does not support that control",
                            status=404,
                        )

                    def authority():
                        return (
                            epoch == self._media_epoch
                            and self._sessions.active_client is client
                            and self._media_client is client
                            and self._current_account_scope() == account
                            and self._account_authority_current()
                            and self._account_integrations_ready
                            and client.is_authenticated
                            and self._find_media_device(camera_id) is device
                            and has_ring_camera_capability(device, "light")
                            and (admission is None or admission())
                        )

                    reservation = client_lighting(client)
                    lighting = _CameraLightHandoff(client, reservation, deadline, authority)
                # The existing camera lock is FIFO. Capture authority before
                # waiting, so later same-camera On/Off requests neither reorder
                # nor silently switch to a replacement account or SDK wrapper.
                async with self._camera_control_lock(camera_id):
                    while True:
                        if time.monotonic() >= deadline:
                            raise TimeoutError
                        _require_plugin_admission(lighting.current)
                        lighting.token = reservation.try_acquire(camera_id=camera_id)
                        if lighting.token is not None:
                            break
                        try:
                            available = await reservation.wait_available(
                                deadline - time.monotonic(), camera_id=camera_id
                            )
                        except LightingRetiredError as exc:
                            raise PluginCameraOperationError(
                                "control_superseded",
                                "Camera light authority changed before sending",
                                status=409,
                            ) from exc
                        if not available:
                            raise PluginCameraOperationError(
                                "lighting_timeout",
                                "Camera light request expired before sending",
                                status=504,
                            )
                    return await self._set_camera_control_owned(
                        camera_id, control, on, admission=admission, lighting=lighting
                    )
        except TimeoutError as exc:
            sent = lighting.close() if lighting is not None else False
            raise PluginCameraOperationError(
                "control_timeout" if sent else "lighting_timeout",
                "Ring camera control request timed out"
                if sent
                else "Camera light request expired before sending",
                status=504,
            ) from exc
        except PluginCameraOperationError as exc:
            if (lighting is None or not lighting.sent) and exc.code in {
                "unauthorized",
                "ring_unavailable",
                "camera_unavailable",
            }:
                raise PluginCameraOperationError(
                    "control_superseded",
                    "Camera light authority changed before sending",
                    status=409,
                ) from exc
            raise
        finally:
            self._camera_light_pending -= 1
            if lighting is not None:
                lighting.close()
                # Once entered, Ring owns release through actual SDK cleanup.
                # Caller timeout/cancellation must not free its slot.
                if not lighting.started.is_set():
                    lighting.reservation.release(lighting.token)

    async def _set_camera_control_owned(
        self, camera_id, control, on, *, admission=None, lighting=None
    ) -> None:
        siren = None
        if control == "siren":
            # Capture the target before queueing. A stale caller must not
            # cancel an authorized start on a replacement camera.
            _require_plugin_admission(admission)
            owner, target = self._active_ring_camera(camera_id)
            siren = self._camera_sirens.get(camera_id)
            if siren is None or siren.epoch != self._media_epoch:
                siren = self._camera_sirens[camera_id] = _CameraSiren(self._media_epoch)
            if not on:
                siren.generation += 1
            generation = siren.generation

        def superseded():
            return siren is not None and on and generation != siren.generation

        # Light requests already hold their own lock, including readback.
        # Only an earlier siren write may delay the corresponding Stop.
        async with siren.lock if siren is not None else contextlib.nullcontext():
            async with self._session_change_lock:
                if lighting is not None:
                    _require_plugin_admission(lighting.current)
                client, device = self._active_ring_camera(camera_id)
                epoch = self._media_epoch
                if siren is not None and (
                    superseded()
                    or owner is not client
                    or target is not device
                    or siren.epoch != epoch
                ):
                    raise PluginCameraOperationError(
                        "control_superseded", "Siren request superseded before sending", status=409
                    )
                if control not in {"light", "siren"} or not has_ring_camera_capability(
                    device, control
                ):
                    raise PluginCameraOperationError(
                        f"{control}_unsupported",
                        "This Ring camera does not support that control",
                        status=404,
                    )
                method_name = "async_set_light" if control == "light" else "async_set_siren"
                setter = getattr(device, method_name, None)
                if not callable(setter):
                    raise PluginCameraOperationError(
                        f"{control}_unsupported",
                        "This Ring camera does not support that control",
                        status=404,
                    )
                value = on if control == "light" else SIREN_ON_DURATION_SECONDS if on else 0
                _require_plugin_admission(admission)

                async def guarded_control():
                    if siren is None:
                        return await send()
                    # Cancelling a cross-thread future can release the daemon
                    # lock before the SDK coroutine has finished unwinding.
                    # Serialize actual setters on the Ring loop as well.
                    async with siren.setter_lock:
                        return await send()

                async def send():
                    if lighting is not None:
                        lighting.started.set()
                    try:
                        _require_plugin_admission(
                            lambda: (
                                epoch == self._media_epoch
                                and self._media_client is client
                                and self._account_authority_current()
                                and self._find_media_device(camera_id) is device
                                and (admission is None or admission())
                                and (
                                    lighting is None
                                    or lighting.client is client
                                    and lighting.admit()
                                )
                            )
                        )
                        if superseded():
                            raise PluginCameraOperationError(
                                "control_superseded", "Siren start superseded by Stop", status=409
                            )
                        if siren is not None:
                            siren.read_after = math.inf
                        try:
                            await setter(value)
                        finally:
                            if siren is not None:
                                siren.read_after = time.monotonic()
                        # A GET begun during the setter must remain invalid
                        # even if it publishes after this acknowledgement.
                        acknowledged_revision = (
                            lighting.reservation.acknowledge(lighting.token)
                            if lighting is not None
                            else None
                        )
                        return (
                            acknowledged_revision,
                            siren.read_after if siren else time.monotonic(),
                        )
                    finally:
                        if lighting is not None:
                            lighting.reservation.release(lighting.token)

                try:
                    if siren is not None:
                        # Invalidate before submission, including a failed submission.
                        # The actual SDK call fences all overlapping reads as well.
                        siren.read_after = time.monotonic()
                    future = _submit_ring_coroutine(client, guarded_control())
                except Exception as exc:
                    _log.exception(
                        "Ring camera control submission failed camera_id=%s control=%s",
                        camera_id,
                        control,
                    )
                    raise PluginCameraOperationError(
                        "lighting_unavailable" if lighting is not None else "control_failed",
                        "Ring camera control could not be completed",
                        status=502,
                    ) from exc
            try:
                deadline = (
                    lighting.deadline
                    if lighting is not None
                    else time.monotonic() + RING_CONTROL_TIMEOUT_SECONDS
                )
                async with asyncio.timeout(max(0.0, deadline - time.monotonic())):
                    acknowledgement = await _await_concurrent_future(future)
            except TimeoutError as exc:
                sent = lighting.close() if lighting is not None else True
                raise PluginCameraOperationError(
                    "control_timeout" if sent else "lighting_timeout",
                    "Ring camera control request timed out",
                    status=504,
                ) from exc
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if isinstance(exc, PluginCameraOperationError) and exc.code == "control_superseded":
                    raise
                _log.exception(
                    "Ring camera control failed camera_id=%s control=%s",
                    camera_id,
                    control,
                )
                raise PluginCameraOperationError(
                    "control_superseded"
                    if lighting is not None and not lighting.sent
                    else "control_failed",
                    "Ring camera control could not be completed",
                    status=502,
                ) from exc
        # A slow confirmation must never hold the setter lane against Stop.
        await self._refresh_control_observation(
            camera_id, client, device, epoch, acknowledgement, deadline, admission, siren
        )
        async with self._session_change_lock:
            if (
                epoch != self._media_epoch
                or self._sessions.active_client is not client
                or self._media_client is not client
                or not self._account_integrations_ready
            ):
                raise PluginCameraOperationError(
                    "ring_unavailable",
                    "Ring camera operations are temporarily unavailable",
                    status=503,
                )

    async def _get_plugin_snapshot(
        self,
        camera_id: str,
        fresh: bool,
        *,
        admission: Callable[[], bool] | None = None,
    ) -> bytes:
        return await self._get_camera_snapshot(camera_id, fresh, admission=admission)

    async def _get_camera_snapshot(
        self,
        camera_id: str,
        fresh: bool,
        *,
        admission: Callable[[], bool] | None = None,
        homekit: bool = False,
    ) -> bytes | SnapshotSource:
        admission = self._camera_privacy_admission(camera_id, "snapshot", homekit, admission)
        async with self._session_change_lock:
            client, device = self._active_ring_camera(camera_id)
            epoch = self._media_epoch
            if not supports_ring_camera_snapshot(device):
                raise PluginCameraOperationError(
                    "snapshot_unsupported",
                    "This Ring camera does not support snapshots",
                    status=404,
                )
            submit = getattr(client, "submit_snapshot_for_device", None)
            if not callable(submit):
                raise PluginCameraOperationError(
                    "snapshot_unavailable",
                    "Ring snapshots are unavailable",
                    status=503,
                )
            _require_plugin_admission(admission)
            options = {"fresh": fresh}
            if getattr(client, "supports_snapshot_admission", False):
                if homekit:
                    options["homekit"] = True
                options["admission"] = lambda: (
                    epoch == self._media_epoch
                    and self._media_client is client
                    and self._account_authority_current()
                    and self._find_media_device(camera_id) is device
                    and (admission is None or admission())
                )
            try:
                future = submit(device, **options)
            except Exception as exc:
                _log.exception("Ring snapshot submission failed camera_id=%s", camera_id)
                raise PluginCameraOperationError(
                    "snapshot_failed",
                    "Ring snapshot could not be completed",
                    status=502,
                ) from exc
        try:
            snapshot = await _await_concurrent_future(future)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            _log.exception("Ring snapshot failed camera_id=%s fresh=%s", camera_id, fresh)
            raise PluginCameraOperationError(
                "snapshot_failed",
                "Ring snapshot could not be completed",
                status=502,
            ) from exc
        async with self._session_change_lock:
            if (
                epoch != self._media_epoch
                or self._sessions.active_client is not client
                or self._media_client is not client
                or not self._account_integrations_ready
            ):
                raise PluginCameraOperationError(
                    "ring_unavailable",
                    "Ring camera operations are temporarily unavailable",
                    status=503,
                )
        _require_plugin_admission(admission)
        if not snapshot:
            raise PluginCameraOperationError(
                "snapshot_unavailable",
                "Ring did not return a snapshot image",
                status=502,
            )
        if homekit and isinstance(snapshot, SnapshotSource):
            return snapshot
        return bytes(snapshot)

    def _active_ring_camera(self, camera_id: str):
        client = self._sessions.active_client
        if (
            client is None
            or not client.is_authenticated
            or client is not self._media_client
            or not self._account_integrations_ready
            or not self._account_authority_current()
        ):
            raise PluginCameraOperationError(
                "ring_unavailable",
                "Ring camera operations are temporarily unavailable",
                status=503,
            )
        device = unique_device(client, camera_id)
        if device is None:
            raise PluginCameraOperationError(
                "camera_unavailable",
                "Ring camera is unavailable",
                status=404,
            )
        return client, device

    def _camera_control_lock(self, camera_id: str) -> asyncio.Lock:
        lock = self._camera_control_locks.get(camera_id)
        if lock is None:
            lock = asyncio.Lock()
            self._camera_control_locks[camera_id] = lock
        return lock

    def _camera_media_lock(self, camera_id: str) -> asyncio.Lock:
        lock = self._camera_media_locks.get(camera_id)
        if lock is None:
            lock = asyncio.Lock()
            self._camera_media_locks[camera_id] = lock
        return lock

    def _notify_homekit_inventory(self) -> None:
        if self._homekit_bridge is not None and not self._stop_requested.is_set():
            self._homekit_bridge.notify_inventory()
            self._homekit_bridge.notify_event()

    def _invalidate_media_access(self, reason="camera_privacy_changed") -> None:
        self._fence_camera_privacy_changes(self._camera_privacy.invalidate(), reason)
        self._notify_homekit_inventory()
        self._media_epoch += 1
        self._media_client = None

    def _run_gateway_call(self, coroutine: Coroutine[Any, Any, Any]) -> Any:
        loop = self._main_loop
        if loop is None or loop.is_closed():
            coroutine.close()
            raise RuntimeError("Halo Server event loop is unavailable")
        try:
            running_loop = asyncio.get_running_loop()
        except RuntimeError:
            running_loop = None
        if running_loop is loop:
            coroutine.close()
            raise RuntimeError("RTSP gateway call cannot block the Halo Server event loop")
        future = asyncio.run_coroutine_threadsafe(coroutine, loop)
        try:
            return future.result(timeout=GATEWAY_CALL_TIMEOUT)
        except BaseException:
            future.cancel()
            raise


def _require_source_admission(admission: Callable[[], bool] | None) -> None:
    if admission is not None and not admission():
        raise RuntimeError("camera consumer authority is no longer current")


def _require_plugin_admission(
    admission: Callable[[], bool] | None, *, intercom: bool = False
) -> None:
    if admission is not None and not admission():
        error_type = PluginIntercomOpenError if intercom else PluginCameraOperationError
        raise error_type("unauthorized", "Plugin authentication failed", status=401)


def _camera_control_observations(devices):
    rows, duplicates = {}, set()
    for device in devices:
        identifier = getattr(device, "id", None)
        if type(identifier) not in {str, int}:
            continue
        identifier = str(identifier).strip()
        if identifier in rows:
            duplicates.add(identifier)
        rows[identifier] = (device, *observed_control_values(device))
    return {key: row for key, row in rows.items() if key not in duplicates}


def _submit_ring_coroutine(
    client,
    coroutine: Coroutine[Any, Any, Any],
) -> concurrent.futures.Future:
    try:
        return client.submit(coroutine)
    except BaseException:
        coroutine.close()
        raise


async def _await_concurrent_future(future: concurrent.futures.Future) -> Any:
    try:
        return await asyncio.wrap_future(future)
    except asyncio.CancelledError:
        future.cancel()
        raise


def _require_only(params: dict[str, Any], allowed: set[str]) -> None:
    if unknown := set(params) - allowed:
        raise AdminProtocolError(
            "bad_params",
            f"Unknown admin parameter: {sorted(unknown)[0]}",
        )


def _required_string(
    params: dict[str, Any],
    name: str,
    *,
    max_length: int,
) -> str:
    value = params.get(name)
    if not isinstance(value, str) or not value or len(value) > max_length:
        raise AdminProtocolError("bad_params", f"Admin parameter {name} is invalid")
    return value


def _optional_string(
    params: dict[str, Any],
    name: str,
    *,
    max_length: int,
) -> str | None:
    value = params.get(name)
    if value is None:
        return None
    if not isinstance(value, str) or not value or len(value) > max_length:
        raise AdminProtocolError("bad_params", f"Admin parameter {name} is invalid")
    return value
