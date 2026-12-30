"""Ring inventory, per-location hub monitoring, and guarded normal Alarm modes.

The authenticated SDK session remains owned by RingClient. This provider owns
only bounded GET requests and ticket sockets; it never opens a second login.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import math
import random
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace

from halo_server.devices.alarm_commands import AlarmCommands
from halo_server.devices.chime_commands import ChimeCommands, chime_values
from halo_server.devices.group_commands import REPORT_INTERVAL, GroupCommands
from halo_server.devices.groups import (
    MAX_LOCATIONS as MAX_GROUP_LOCATIONS,
)
from halo_server.devices.groups import (
    GroupSchemaError,
    api_id,
    require_complete_inventory,
)
from halo_server.devices.groups import (
    identifier as group_identifier,
)
from halo_server.devices.keypad_commands import KeypadCommands
from halo_server.devices.light_commands import BEAMS_TYPES, LightCommands
from halo_server.devices.models import DeviceIdentity, DeviceObservation, DeviceRecord
from halo_server.homekit.text import literal_text
from halo_server.ring.device_rest import RingDeviceRestGateway
from halo_server.ring.hub.models import (
    AlarmCapability,
    AlarmConnectionStatus,
    AlarmDeviceKind,
    AlarmInventoryStatus,
    AlarmPhase,
    AlarmSignal,
    AlarmWriteAuthorization,
    TriState,
)
from halo_server.ring.hub.protocol import (
    AssetSessionInfo,
    DeviceInfoDocList,
    DeviceInfoDocUpdate,
    SessionInfo,
)
from halo_server.ring.hub.provider import AlarmLocationSeed, location_seeds_from_base_stations
from halo_server.ring.hub.rest import DEVICES_ENDPOINT, LOCATIONS_ENDPOINT, RingAlarmRestGateway
from halo_server.ring.hub.store import AlarmStateStore, detector_readings, panel_inventory_baseline
from halo_server.ring.hub.transport import AlarmTransportError, RingAlarmTransport
from halo_server.ring.lighting import LightingReservation

_CAMERA_FAMILIES = frozenset({"doorbots", "authorized_doorbots", "stickup_cams"})
_HUB_FAMILIES = frozenset({"base_stations", "beams_bridges"})
_MAX_RECORDS = 1024
_MAX_LOCATIONS = 128
_CHIME_INTERVAL = 20.0
# Allow a normal five-minute discovery to complete, but never keep ownership
# beyond two discovery cycles, even if a server retry window lasts an hour.
_DISCOVERY_MAX_AGE = 600.0
_DISCOVERY_RETRIES = (5, 15, 30, 60)
_ALLOWED_ERRORS = frozenset(
    {
        "authentication-required",
        "permission-denied",
        "rate-limited",
        "invalid-response",
        "invalid-discovery",
        "timeout",
        "network-unavailable",
        "no-supported-assets",
        "unsupported-auth-contract",
        "authentication-coordination-unavailable",
        "device-limit-exceeded",
        "asset-limit-exceeded",
    }
)


class ReadOnlyDeviceError(RuntimeError):
    """No device control is available in the monitoring wave."""

    def __init__(self):
        super().__init__("device-controls-disabled")
        self.code = "device-controls-disabled"


_KEYPAD_MOTION_SECONDS = 20.0


@dataclass
class _KeypadMotion:
    runtime: object
    epoch: int
    deadline: float
    observed_at: float
    active: bool = True
    source: str = "hub-keypad-motion-impulse"
    task: asyncio.Task | None = None


@dataclass
class _LocationRuntime:
    seed: AlarmLocationSeed
    transport: object
    epoch: int = 0
    task: asyncio.Task | None = None
    maintenance: asyncio.Task | None = None
    error: str | None = None
    assets: frozenset[str] = frozenset()


class NoncameraProvider:
    """Run on RingClient's event loop; callbacks contain normalized data only."""

    def __init__(
        self,
        auth,
        *,
        profile_id: str,
        account_generation: int,
        provider_generation: int = 1,
        on_snapshot: Callable | None = None,
        admission: Callable[[], bool] = lambda: True,
        refresh_interval: float = 300.0,
        gateway=None,
        transport_factory=RingAlarmTransport,
        clock=time.time,
        monotonic_clock=time.monotonic,
        health_interval: float = 60.0,
        command_timeout: float = 10.0,
        lighting_reservation: LightingReservation | None = None,
    ):
        for value in (refresh_interval, health_interval, command_timeout):
            if (
                isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not math.isfinite(value)
                or value <= 0
            ):
                raise ValueError("Provider intervals must be positive finite numbers")
        # Validate scope even when the account has no non-camera devices.
        DeviceIdentity(profile_id, "ring-rest", "scope", "", "scope")
        if any(
            type(value) is not int or not 1 <= value < 2**53
            for value in (account_generation, provider_generation)
        ):
            raise ValueError("Provider generations must be positive safe integers")
        self.profile_id = profile_id
        self._auth = auth
        self.account_generation = account_generation
        self.provider_generation = provider_generation
        self._gateway = (
            gateway if gateway is not None else RingAlarmRestGateway(auth, admission=self._active)
        )
        self._transport_factory = (
            (lambda gateway, seed: RingAlarmTransport(gateway, seed, admission=self._active))
            if transport_factory is RingAlarmTransport
            else transport_factory
        )
        self._admission = admission
        self._callback = on_snapshot
        self._clock = clock
        self._monotonic = monotonic_clock
        self._refresh_interval = refresh_interval
        self._health_interval = health_interval
        self._store = AlarmStateStore(
            provider_generation, clock=clock, monotonic_clock=monotonic_clock
        )
        self._runtimes: dict[str, _LocationRuntime] = {}
        self._rest_records: tuple[DeviceRecord, ...] = ()
        self._hub_records = {}
        self._records: tuple[DeviceRecord, ...] = ()
        self._retired_records: dict[str, DeviceRecord] = {}
        self._observation_times: dict[tuple[str, str, str], dict[str, float]] = {}
        self._revision = 0
        self._discovery_observed_at: float | None = None
        self._closed = False
        self._stop = asyncio.Event()
        self._refresh_lock = asyncio.Lock()
        self._task: asyncio.Task | None = None
        self._close_task: asyncio.Task | None = None
        self._error: str | None = None
        self._alarm_commands = AlarmCommands(self, timeout=command_timeout)
        self._beams_owners: dict[tuple[str, str], bool] = {}
        self._lighting_reservation = lighting_reservation or LightingReservation()
        self._light_commands = LightCommands(self, timeout=command_timeout)
        self._keypad_commands = KeypadCommands(self, timeout=command_timeout)
        self._keypad_motion: dict[tuple[str, str, str], _KeypadMotion] = {}
        self._keypad_motion_tasks: set[asyncio.Task] = set()
        self._device_gateway = None
        self._chime_commands = ChimeCommands(self, timeout=command_timeout)
        self._chime_locations = {}
        self._discovery_retry_at = 0.0
        self._hub_authority = None
        self._discovery_sequence = 0
        self._command_timeout = command_timeout
        self._groups: GroupCommands | None = None
        self._group_task: asyncio.Task | None = None
        self._group_wake = asyncio.Event()
        self._group_locations: dict[str, str] = {}
        self._group_ownership: dict[tuple[str, str, str], bool] = {}
        self._group_camera_members = set()
        self._lighting_unsubscribe = None
        self._lighting_reports = set()
        self._lighting_assets = {}
        self._lighting_readback_task = None
        self._group_context_valid = False
        self._group_discovery_at = 0.0
        self._group_report_at = 0.0

    def _get_device_gateway(self):
        if self._device_gateway is None:
            core = getattr(self._gateway, "shared_transport", None)
            if core is None:
                return None
            self._device_gateway = RingDeviceRestGateway(
                self._auth, transport=core, admission=self._active
            )
        return self._device_gateway

    def _update_group_context(self, devices=None, locations=None):
        # Authority must change synchronously, before any transport cleanup or
        # callback yields. A crossed group GET cannot restore an earlier owner.
        cameras = set()
        try:
            names, ownership = _group_context(devices, locations, camera_members=cameras)
            valid = self._rest_valid
        except (ValueError, TypeError):
            names, ownership, valid = {}, {}, False
        self._set_group_context(names, ownership, cameras, valid)

    def _restrict_group_context(self, *, devices=None, locations=None):
        """Partial evidence can revoke, never grant or renew, a group write."""
        if self._groups is None or not self._group_context_valid:
            return
        names, ownership = self._group_locations, self._group_ownership
        cameras = self._group_camera_members
        try:
            if devices is not None:
                # Cameras can be light group members even though they play
                # no part in alarm, keypad or physical bridge authorization.
                current = set()
                _, members = _group_context(devices, self._chime_locations, camera_members=current)
                ownership = {
                    key: owned and members[key]
                    for key, owned in ownership.items()
                    if key in members and (key in current) == (key in cameras)
                }
            if locations is not None:
                remaining, _ = _group_context({}, locations)
                names = {key: name for key, name in names.items() if key in remaining}
                ownership = {key: owned for key, owned in ownership.items() if key[0] in names}
        except (ValueError, TypeError):
            self._set_group_context({}, {}, set(), False)
            return
        if names != self._group_locations or ownership != self._group_ownership:
            self._set_group_context(names, ownership, cameras, True)

    def _set_group_context(self, names, ownership, cameras, valid):
        if names.keys() != self._group_locations.keys() or valid and not self._group_context_valid:
            self._group_discovery_at = 0.0
        self._group_locations, self._group_ownership = names, ownership
        self._group_camera_members = cameras.intersection(ownership)
        self._group_context_valid = valid
        if self._groups is None:
            gateway = self._get_device_gateway()
            if gateway is not None and all(
                callable(getattr(gateway, method, None))
                for method in ("read_light_groups", "read_light_group_report", "set_light_group")
            ):
                self._groups = GroupCommands(self, gateway, timeout=self._command_timeout)
                loop = asyncio.get_running_loop()
                self._lighting_unsubscribe = self._lighting_reservation.observe_releases(
                    lambda scope: loop.call_soon_threadsafe(self._lighting_changed, scope)
                )
        if self._groups is not None:
            self._groups.update_ownership(ownership, locations=names, valid=valid)
        self._group_wake.set()

    def _lighting_changed(self, scope):
        """Coalesce overlapping readbacks without holding an actuator reservation."""
        if not self._active() or not self._group_context_valid:
            return
        for key in self._groups.affected_reports(scope):
            if len(self._lighting_reports) >= 4:
                break
            self._lighting_reports.add(key)
        for location in self._store.snapshot.locations:
            if scope is not None and ("group-write", location.location_id) not in scope.writes:
                continue
            runtime = self._runtimes.get(location.location_id)
            if runtime is None or not self._valid_runtime(runtime, location.epoch):
                continue
            for asset in location.assets:
                if len(self._lighting_assets) >= 4:
                    break
                if asset.kind == "beams_bridge_v1":
                    self._lighting_assets[(location.location_id, asset.asset_id)] = (
                        runtime,
                        location.epoch,
                    )
        if (self._lighting_assets or self._lighting_reports) and (
            self._lighting_readback_task is None or self._lighting_readback_task.done()
        ):
            self._lighting_readback_task = asyncio.create_task(
                self._lighting_readback(), name="ring-lighting-readback"
            )

    async def _lighting_readback(self):
        while self._active() and (self._lighting_assets or self._lighting_reports):
            assets, self._lighting_assets = self._lighting_assets, {}
            reports, self._lighting_reports = self._lighting_reports, set()
            # Immediately withdraw crossed observations. Ordinary inventory
            # polling remains the fallback when this bounded readback fails.
            await self._publish()
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(10):
                    for (_, asset), (runtime, epoch) in assets.items():
                        if self._valid_runtime(runtime, epoch) and runtime.transport.connected:
                            with contextlib.suppress(AlarmTransportError):
                                await runtime.transport.request_inventory(asset, epoch=epoch)
                    for key in reports:
                        await self._groups.refresh_affected(key)
            await self._publish()

    async def _refresh_groups(self):
        if not self._active() or self._groups is None or not self._group_context_valid:
            return
        now = self._monotonic()
        if now >= self._group_discovery_at:
            self._group_discovery_at = now + 300
            # Copies fence this poll's location and owner context from a later
            # REST receipt. The manager additionally checks its context token.
            self._group_report_at = now + REPORT_INTERVAL
            await self._groups.refresh(dict(self._group_locations), dict(self._group_ownership))
        elif now >= self._group_report_at:
            self._group_report_at = now + REPORT_INTERVAL
            await self._groups.refresh_reports()
        else:
            return
        self._group_report_at = self._groups.next_report_at(now)
        await self._publish()

    async def _group_loop(self):
        while self._active():
            self._group_wake.clear()
            try:
                await self._refresh_groups()
            except asyncio.CancelledError:
                raise
            except Exception:
                # Keep the independent monitor alive after an invalid source;
                # no failure may preserve command authority from an old poll.
                if self._groups is not None:
                    self._groups.update_ownership({}, valid=False)
                await self._publish()
            delay = (
                max(0.1, min(self._group_report_at, self._group_discovery_at) - self._monotonic())
                if self._groups is not None and self._group_context_valid
                else REPORT_INTERVAL
            )
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._group_wake.wait(), timeout=delay)

    async def set_chime(
        self, device_id, action, value, *, expected_revision, expected_epoch, admission=None
    ):
        return await self._chime_commands.request(
            device_id,
            action,
            value,
            expected_revision=expected_revision,
            expected_epoch=expected_epoch,
            admission=admission,
        )

    async def start(self):
        if self._closed:
            raise RuntimeError("Provider is closed")
        if self._task is None:
            self._task = asyncio.create_task(self._discovery_loop(), name="ring-device-discovery")
            self._group_task = asyncio.create_task(self._group_loop(), name="ring-light-groups")

    def snapshot(self) -> tuple[DeviceRecord, ...]:
        return self._records

    def group_polling(self):
        return self._groups.polling_status() if self._groups is not None else None

    def status(self) -> dict:
        return {
            "read_only": True,
            "discovery_complete": self._rest_valid
            and (self._groups is None or self._groups.complete),
            "locations": len(self._runtimes),
            "error": self._error,
        }

    async def execute(self, *_args, **_kwargs):
        raise ReadOnlyDeviceError()

    async def set_alarm_mode(
        self, device_id, target, *, expected_revision, expected_epoch, admission=None
    ):
        """Apply an explicitly admitted normal mode; all other controls stay disabled."""
        return await self._alarm_commands.request(
            device_id,
            target,
            expected_revision=expected_revision,
            expected_epoch=expected_epoch,
            admission=admission,
        )

    def _active(self):
        return not self._closed and self._admission() is True

    @property
    def _rest_valid(self):
        """Recheck full discovery at projection and at the final write guard."""
        return (
            self._discovery_observed_at is not None
            and 0 <= self._monotonic() - self._discovery_observed_at < _DISCOVERY_MAX_AGE
        )

    async def set_light(
        self,
        device_id,
        target,
        *,
        expected_revision,
        expected_epoch,
        duration_seconds,
        admission=None,
    ):
        """Dispatch only exact qualified physical-light or canonical group IDs."""
        commands = (
            self._groups
            if self._groups is not None
            and any(record.key == device_id for record in self._groups.records())
            else self._light_commands
        )
        return await commands.request(
            device_id,
            target,
            expected_revision=expected_revision,
            expected_epoch=expected_epoch,
            duration_seconds=duration_seconds,
            admission=admission,
        )

    async def set_keypad_brightness(
        self, device_id, target, *, expected_revision, expected_epoch, admission=None
    ):
        """Change only a qualified keypad LED brightness under owner admission."""
        return await self._keypad_commands.request(
            device_id,
            target,
            expected_revision=expected_revision,
            expected_epoch=expected_epoch,
            admission=admission,
        )

    async def _discovery_loop(self):
        next_inventory = 0.0
        failures = 0
        while self._active():
            now = self._monotonic()
            if now >= next_inventory or not self._rest_valid:
                next_inventory = now + self._refresh_interval
                if await self.refresh() is False:
                    delay = _DISCOVERY_RETRIES[failures]
                    failures = min(failures + 1, len(_DISCOVERY_RETRIES) - 1)
                    next_inventory = self._monotonic() + random.uniform(0.9 * delay, delay)
                else:
                    failures = 0
            else:
                await self._refresh_chimes()
            wake = next_inventory
            if any(record.family == "chimes" for record in self._rest_records):
                wake = min(wake, now + _CHIME_INTERVAL)
            wake = max(wake, self._discovery_retry_at)
            if self._discovery_observed_at is not None:
                # Publish the loss of authority even if no hub sends a packet.
                wake = min(wake, self._discovery_observed_at + _DISCOVERY_MAX_AGE)
            delay = max(0.1, wake - self._monotonic())
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stop.wait(), timeout=delay)

    def _discovery_backoff(self, exc):
        retry = getattr(exc, "retry_after", None)
        if type(retry) in (int, float) and math.isfinite(retry) and retry > 0:
            delay = min(3600, retry)
        elif getattr(exc, "code", None) == "rate-limited":
            delay = 60
        else:
            return
        self._discovery_retry_at = max(self._discovery_retry_at, self._monotonic() + delay)

    async def _invalidate_discovery(self, reason):
        self._discovery_observed_at = None
        self._chime_commands.invalidate()
        self._update_group_context()
        self._error = reason
        self._rest_records = tuple(_stale(record, reason) for record in self._rest_records)
        await self._publish()

    async def _refresh_chimes(self):
        """Refresh Chime settings and ownership without another locations request.

        Ring supplies ownership, connection and settings together on ring_devices.
        Keep the short Chime clock separate from location and hub discovery.
        """
        async with self._refresh_lock:
            if (
                not self._active()
                or not self._rest_valid
                or self._monotonic() < self._discovery_retry_at
            ):
                return
            started = self._monotonic()
            self._discovery_sequence += 1
            sequence = self._discovery_sequence
            try:
                devices = await self._gateway.request_json(DEVICES_ENDPOINT)
                if not self._same_hub_authority(devices):
                    await self._invalidate_discovery("invalid-discovery")
                    return
                self._restrict_group_context(devices=devices)
                if (
                    not isinstance(devices, Mapping)
                    or "chimes" not in devices
                    or any(not isinstance(rows, (list, dict)) for rows in devices.values())
                ):
                    raise ValueError("invalid-discovery")
                rows, _, _, _ = self._discover({"chimes": devices["chimes"]}, self._chime_locations)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if not self._active():
                    return
                self._discovery_backoff(exc)
                if not _transient_read(exc) and not isinstance(exc, ValueError):
                    await self._invalidate_discovery(_error_code(exc))
                    return
                self._chime_commands.invalidate()
                self._rest_records = tuple(
                    _stale(record, _error_code(exc)) if record.family == "chimes" else record
                    for record in self._rest_records
                )
            else:
                if not self._active():
                    return
                self._chime_commands.observe(devices, started=started, sequence=sequence)
                current = {record.key for record in rows}
                for record in self._rest_records:
                    if record.family == "chimes" and record.key not in current:
                        self._retired_records[record.key] = replace(
                            _stale(record, "device-removed"), source_health="unavailable"
                        )
                self._rest_records = (
                    tuple(record for record in self._rest_records if record.family != "chimes")
                    + rows
                )
            await self._publish()

    def _same_hub_authority(self, devices):
        scope = _hub_authority_rows(devices)
        return scope is not None and scope == self._hub_authority

    def _retain_discovery(self, devices, locations):
        # Neither a concurrent timeout nor a successful read of the other
        # endpoint can hide lost ownership. Never advance the evidence clock.
        if not self._rest_valid:
            return False
        if not isinstance(devices, Exception):
            if not self._same_hub_authority(devices):
                return False
            self._restrict_group_context(devices=devices)
        if not isinstance(locations, Exception):
            try:
                _, _, _, names = self._discover({"base_stations": []}, locations)
            except ValueError:
                return False
            if not self._runtimes.keys() <= names.keys():
                return False
            # Do not reauthorize a Chime at a removed location on the next
            # short poll, or add a new location until full discovery.
            self._chime_locations["user_locations"] = [
                row
                for row in self._chime_locations["user_locations"]
                if row["location_id"] in names
            ]
            self._restrict_group_context(locations=locations)
        return True

    async def refresh(self):
        async with self._refresh_lock:
            if not self._active():
                return
            if self._monotonic() < self._discovery_retry_at:
                if self._discovery_observed_at is not None and not self._rest_valid:
                    await self._invalidate_discovery("rate-limited")
                return
            started = self._monotonic()
            self._discovery_sequence += 1
            sequence = self._discovery_sequence
            try:
                devices, locations = await asyncio.gather(
                    self._gateway.request_json(DEVICES_ENDPOINT),
                    self._gateway.request_json(LOCATIONS_ENDPOINT),
                    return_exceptions=True,
                )
                failures = []
                for result in (devices, locations):
                    if isinstance(result, Exception):
                        self._discovery_backoff(result)
                        failures.append(result)
                    elif isinstance(result, BaseException):
                        raise result
                if failures:
                    if not self._active():
                        return
                    denial = next((e for e in failures if not _transient_read(e)), None)
                    if denial is not None or not self._retain_discovery(devices, locations):
                        await self._invalidate_discovery(_error_code(denial or failures[0]))
                    else:
                        # Chime settings have their own, shorter readback contract.
                        self._chime_commands.invalidate()
                        self._error = _error_code(failures[0])
                        await self._publish()
                    return False
                rows, seeds, beams_owners, names = self._discover(devices, locations)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if not self._active():
                    return
                self._discovery_backoff(exc)
                await self._invalidate_discovery(_error_code(exc))
                return False
            if not self._active():
                return
            self._error = None
            self._discovery_observed_at = started
            self._hub_authority = _hub_authority_rows(devices)
            self._chime_locations = {
                "user_locations": [
                    {"location_id": key, "name": name} for key, name in names.items()
                ]
            }
            self._rest_records = rows
            self._beams_owners = beams_owners
            self._update_group_context(devices, locations)
            # A concurrent Chime write may have received Retry-After while
            # this discovery was in flight. Its deadline expires on its own.
            self._chime_commands.observe(devices, started=started, sequence=sequence)
            current = {seed.location_id: seed for seed in seeds}
            rest_keys = {record.key for record in rows}
            # An offline location makes the aggregate inventory partial. Still
            # publish explicit unavailability for removals this REST read proved;
            # otherwise the catalog would keep another location's old values
            # current until its age limit expired.
            for record in self._records:
                rest_removed = (
                    record.identity.provider == "ring-rest" and record.key not in rest_keys
                )
                hub_removed = (
                    record.identity.provider == "ring-hub"
                    and record.identity.location_id not in current
                )
                if rest_removed or hub_removed:
                    self._retired_records[record.key] = replace(
                        _stale(record, "source-removed" if hub_removed else "device-removed"),
                        source_health="unavailable",
                    )
            # Apply all removals and owner changes before the first socket
            # cleanup yields. A new discovery must never briefly reauthorize
            # an expired station while a different location is retiring.
            retiring = []
            for location_id, runtime in tuple(self._runtimes.items()):
                seed = current.get(location_id)
                if seed is None:
                    self._runtimes.pop(location_id, None)
                    self._store.remove_location(location_id)
                    self._alarm_commands.invalidate(location_id)
                    self._light_commands.invalidate(location_id)
                    self._keypad_commands.invalidate(location_id)
                    retiring.append(runtime)
                else:
                    runtime.seed = seed
                    location = self._store.snapshot.find_location(seed.location_id)
                    self._store.register_location(
                        seed.location_id,
                        seed.name,
                        ((asset.asset_id, asset.kind) for asset in location.assets)
                        if location
                        else (),
                        write_authorization=seed.write_authorization,
                    )
            if retiring:
                self._observation_times = {
                    key: value
                    for key, value in self._observation_times.items()
                    if key[0] in current
                }
                await asyncio.gather(*(self._stop_runtime(runtime) for runtime in retiring))
                if not self._active():
                    return
            for seed in seeds:
                if seed.location_id not in self._runtimes:
                    self._store.register_location(
                        seed.location_id, seed.name, write_authorization=seed.write_authorization
                    )
                    runtime = _LocationRuntime(seed, self._transport_factory(self._gateway, seed))
                    self._runtimes[seed.location_id] = runtime
                    runtime.task = asyncio.create_task(
                        self._supervise(runtime), name="ring-device-location"
                    )
                    runtime.maintenance = asyncio.create_task(
                        self._maintain(runtime), name="ring-device-health"
                    )
            await self._publish()

    def _discover(self, devices, locations):
        if not isinstance(devices, Mapping) or not devices or not isinstance(locations, Mapping):
            raise ValueError("invalid-discovery")
        location_rows = locations.get("user_locations")
        if not isinstance(location_rows, list) or len(location_rows) > _MAX_LOCATIONS:
            raise ValueError("invalid-discovery")
        names = {}
        for row in location_rows:
            if not isinstance(row, Mapping):
                raise ValueError("invalid-discovery")
            location = _identifier(row.get("location_id", row.get("locationId")))
            if location in names:
                raise ValueError("invalid-discovery")
            names[location] = _text(row.get("name"), 256)
        records = []
        hub_rows = []
        alarm_ownership: dict[str, list[bool]] = {}
        beams_owners = {}
        seen = set()
        count = 0
        now = self._clock()
        for family, rows in devices.items():
            if not isinstance(family, str) or len(family) > 128:
                raise ValueError("invalid-discovery")
            if not isinstance(rows, (list, dict)):
                raise ValueError("invalid-discovery")
            rows = rows.values() if isinstance(rows, dict) else rows
            for row in rows:
                count += 1
                if count > _MAX_RECORDS or not isinstance(row, Mapping):
                    raise ValueError("invalid-discovery")
                if family in _CAMERA_FAMILIES:
                    continue
                device_id = _identifier(row.get("id"))
                location = _identifier(row.get("location_id", row.get("locationId")))
                if location not in names:
                    raise ValueError("invalid-discovery")
                key = (family, device_id)
                if key in seen:
                    raise ValueError("invalid-discovery")
                seen.add(key)
                kind = {
                    "base_stations": "base-station",
                    "beams_bridges": "lighting-bridge",
                    "chimes": "chime",
                    "intercoms": "intercom",
                }.get(family, "unknown")
                raw_kind = _text(row.get("kind"), 128)
                if raw_kind.startswith("intercom"):
                    kind = "intercom"
                supported = kind != "unknown"
                capabilities = ("device-health",) if supported else ()
                connection = row.get("connection_status")
                if connection is None:
                    connection = row.get("online")
                connected = (
                    connection
                    if type(connection) is bool
                    else (
                        True
                        if connection == "online"
                        else False
                        if connection == "offline"
                        else None
                    )
                )
                values = chime_values(row) if family == "chimes" else {"connected": connected}
                connected = values["connected"]
                observations = tuple(
                    DeviceObservation(
                        name,
                        value,
                        now if value is not None else None,
                        status="current" if value is not None else "unknown",
                        source="rest",
                    )
                    for name, value in values.items()
                )
                records.append(
                    DeviceRecord(
                        identity=DeviceIdentity(
                            self.profile_id, "ring-rest", location, family, device_id
                        ),
                        account_generation=self.account_generation,
                        provider_generation=self.provider_generation,
                        name=_text(row.get("description") or row.get("name"), 256) or kind,
                        family=family,
                        kind=kind,
                        model=raw_kind,
                        location_name=names[location],
                        capabilities=capabilities,
                        capability_evidence=("ring-rest-schema",) if capabilities else (),
                        observations=observations,
                        source_health=(
                            "online"
                            if connected is True
                            else "offline"
                            if connected is False
                            else "unknown"
                        ),
                        supported=supported,
                        unsupported_reason=None if supported else "unrecognized-ring-device",
                    )
                )
                if family in _HUB_FAMILIES:
                    hub_rows.append(row)
                if family == "base_stations":
                    alarm_ownership.setdefault(location, []).append(row.get("owned") is True)
                if family == "beams_bridges":
                    # REST role belongs to this bridge, not every asset at its
                    # location. Ticket doorbotId establishes the exact match.
                    beams_owners[(location, device_id)] = (
                        row.get("role") == "owner" and row.get("owned", True) is True
                    )
        seeds = location_seeds_from_base_stations(hub_rows, raw_locations=location_rows)
        # Explicit owner role is documented authority for ordinary Alarm modes.
        # It does not prove subscription entitlement. Ring enforces entitlement
        # on each admitted request; shared/unknown roles remain read-only.
        return (
            tuple(records),
            tuple(
                replace(
                    seed,
                    write_authorization=(
                        AlarmWriteAuthorization.ALLOWED
                        if alarm_ownership.get(seed.location_id)
                        and all(alarm_ownership[seed.location_id])
                        else AlarmWriteAuthorization.UNKNOWN
                    ),
                )
                for seed in seeds
            ),
            beams_owners,
            names,
        )

    async def _supervise(self, runtime):
        backoff = 1.0
        while self._active() and self._runtimes.get(runtime.seed.location_id) is runtime:
            runtime.epoch = self._store.begin_epoch(runtime.seed.location_id)
            self._alarm_commands.invalidate(runtime.seed.location_id)
            self._light_commands.invalidate(runtime.seed.location_id)
            self._keypad_commands.invalidate(runtime.seed.location_id)
            epoch = runtime.epoch
            began = self._monotonic()
            await self._publish()
            try:
                await runtime.transport.connect_once(
                    epoch=epoch,
                    stop_event=self._stop,
                    on_open=lambda assets, epoch=epoch: self._opened(runtime, epoch, assets),
                    on_message=lambda message, epoch=epoch: self._message(runtime, epoch, message),
                )
                error = AlarmTransportError("websocket-closed")
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                error = exc
            if not self._valid_runtime(runtime, epoch):
                return
            runtime.error = _error_code(error)
            self._store.mark_location_stale(runtime.seed.location_id, epoch)
            self._alarm_commands.invalidate(runtime.seed.location_id)
            self._light_commands.invalidate(runtime.seed.location_id)
            self._keypad_commands.invalidate(runtime.seed.location_id)
            await self._publish()
            if self._monotonic() - began >= 60:
                backoff = 1.0
            retry = getattr(error, "retry_after", None)
            delay = (
                min(300.0, retry)
                if isinstance(retry, (int, float)) and math.isfinite(retry) and retry >= 0
                else random.uniform(backoff * 0.8, backoff * 1.2)
            )
            backoff = min(60.0, backoff * 2)
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stop.wait(), timeout=delay)

    def _valid_runtime(self, runtime, epoch):
        return (
            self._active()
            and self._runtimes.get(runtime.seed.location_id) is runtime
            and runtime.epoch == epoch
        )

    async def _opened(self, runtime, epoch, assets):
        if not self._valid_runtime(runtime, epoch):
            return
        other_assets = sum(
            len(location.assets)
            for location in self._store.snapshot.locations
            if location.location_id != runtime.seed.location_id
        )
        if other_assets + len(assets) > _MAX_RECORDS:
            raise AlarmTransportError("asset-limit-exceeded")
        runtime.error = None
        runtime.assets = frozenset(asset.asset_id for asset in assets)
        self._store.register_location(
            runtime.seed.location_id,
            runtime.seed.name,
            ((asset.asset_id, asset.kind) for asset in assets),
            write_authorization=runtime.seed.write_authorization,
        )
        sessions = tuple(
            AssetSessionInfo(
                asset.asset_id,
                AlarmConnectionStatus.ONLINE
                if asset.status == "online"
                else AlarmConnectionStatus.OFFLINE
                if asset.status == "offline"
                else AlarmConnectionStatus.UNKNOWN,
                asset.kind,
            )
            for asset in assets
        )
        self._store.apply_message(runtime.seed.location_id, SessionInfo(sessions), epoch)
        for asset in assets:
            self._store.record_ticket_power(
                runtime.seed.location_id, asset.asset_id, epoch, asset.on_battery
            )
        await self._publish()

    async def _message(self, runtime, epoch, message):
        if not self._valid_runtime(runtime, epoch):
            return
        lighting_revision = self._lighting_reservation.revision
        if (
            isinstance(message, (DeviceInfoDocList, DeviceInfoDocUpdate))
            and message.asset_id not in runtime.assets
        ):
            return
        if isinstance(message, SessionInfo):
            message = replace(
                message,
                sessions=tuple(
                    item for item in message.sessions if item.asset_id in runtime.assets
                ),
            )
        previous = self._store.snapshot.find_location(runtime.seed.location_id)
        if isinstance(message, (DeviceInfoDocList, DeviceInfoDocUpdate)):
            existing = previous.find_asset(message.asset_id) if previous else None
            incoming = {document.zid for document in message.devices}
            if isinstance(message, DeviceInfoDocUpdate) and existing is not None:
                incoming.update(device.zid for device in existing.devices)
            other_devices = sum(
                len(asset.devices)
                for location in self._store.snapshot.locations
                for asset in location.assets
                if (location.location_id, asset.asset_id)
                != (runtime.seed.location_id, message.asset_id)
            )
            if len(self._rest_records) + other_devices + len(incoming) > _MAX_RECORDS:
                raise AlarmTransportError("device-limit-exceeded")
        self._store.apply_message(runtime.seed.location_id, message, epoch)
        if isinstance(message, DeviceInfoDocList):
            # An accepted full list proves removal for this asset alone, even
            # while another hub keeps the aggregate inventory incomplete.
            location = self._store.snapshot.find_location(runtime.seed.location_id)
            asset = location.find_asset(message.asset_id) if location else None
            if asset is not None and asset.inventory is AlarmInventoryStatus.COMPLETE:
                for record in self._records:
                    identity = record.identity
                    if (
                        identity.provider == "ring-hub"
                        and identity.location_id == runtime.seed.location_id
                        and identity.asset_id == message.asset_id
                        and identity.device_id not in incoming
                    ):
                        self._retired_records[record.key] = replace(
                            _stale(record, "device-removed"), source_health="unavailable"
                        )
        if isinstance(message, (DeviceInfoDocList, DeviceInfoDocUpdate)):
            self._record_receipts(runtime.seed.location_id, message)
        self._alarm_commands.observe(runtime, epoch, message)
        self._light_commands.observe(runtime, epoch, message, lighting_revision=lighting_revision)
        self._keypad_commands.observe(runtime, epoch, message)
        self._record_keypad_motion(runtime, epoch, message, previous)
        if isinstance(message, SessionInfo):
            for session in message.sessions:
                asset = previous.find_asset(session.asset_id) if previous else None
                if session.connection is AlarmConnectionStatus.ONLINE and (
                    asset is None
                    or asset.stale
                    or asset.connection is not AlarmConnectionStatus.ONLINE
                ):
                    self._store.mark_asset_stale(
                        runtime.seed.location_id,
                        session.asset_id,
                        epoch,
                        connection=AlarmConnectionStatus.ONLINE,
                    )
                    await runtime.transport.request_inventory(session.asset_id, epoch=epoch)
        await self._publish()

    def _keypad_motion_current(self, key, event):
        location = self._store.snapshot.find_location(key[0])
        asset = location.find_asset(key[1]) if location else None
        device = asset.find_device(key[2]) if asset else None
        return bool(
            self._valid_runtime(event.runtime, event.epoch)
            and event.runtime.transport.connected
            and location is not None
            and location.epoch == event.epoch
            and asset is not None
            and asset.connection is AlarmConnectionStatus.ONLINE
            and not asset.stale
            and asset.inventory is AlarmInventoryStatus.COMPLETE
            and asset.inventory_monotonic is not None
            and 0 <= self._monotonic() - asset.inventory_monotonic <= 120
            and device is not None
            and device.raw_type == "security-keypad"
            and not device.stale
            and device.connection is AlarmConnectionStatus.ONLINE
        )

    def _prune_keypad_motion(self):
        for key, event in tuple(self._keypad_motion.items()):
            if not self._keypad_motion_current(key, event):
                self._keypad_motion.pop(key)
                if event.task is not None and event.task is not asyncio.current_task():
                    event.task.cancel()

    def _record_keypad_motion(self, runtime, epoch, message, previous):
        self._prune_keypad_motion()
        if not isinstance(message, DeviceInfoDocUpdate):
            return
        previous_asset = previous.find_asset(message.asset_id) if previous else None
        for document in message.devices:
            previous_device = previous_asset.find_device(document.zid) if previous_asset else None
            if (
                not document.keypad_motion
                or previous_device is None
                or previous_device.raw_type != "security-keypad"
            ):
                continue
            key = (runtime.seed.location_id, message.asset_id, document.zid)
            event = _KeypadMotion(
                runtime, epoch, self._monotonic() + _KEYPAD_MOTION_SECONDS, self._clock()
            )
            if not self._keypad_motion_current(key, event):
                continue
            old = self._keypad_motion.get(key)
            if old is not None and old.task is not None:
                old.task.cancel()
            self._keypad_motion[key] = event
            event.task = asyncio.create_task(
                self._expire_keypad_motion(key, event), name="ring-keypad-proximity"
            )
            self._keypad_motion_tasks.add(event.task)
            event.task.add_done_callback(self._keypad_motion_tasks.discard)

    async def _expire_keypad_motion(self, key, event):
        while self._keypad_motion.get(key) is event and self._keypad_motion_current(key, event):
            remaining = event.deadline - self._monotonic()
            if remaining > 0:
                await asyncio.sleep(remaining)
                continue
            # Ring reports an impulse, not a clear. Label the timeout honestly
            # while retaining the proven capability for this connection epoch.
            event.active = False
            event.source = "hub-keypad-motion-expiry"
            await self._publish()
            return
        # Source freshness may expire while the timer sleeps. Publish the lost
        # evidence now, rather than leaving a last active value until another
        # device happens to report. Never retire a newer replacement event.
        if self._keypad_motion.get(key) is event:
            self._keypad_motion.pop(key)
            await self._publish()

    def _record_receipts(self, location_id, message):
        if isinstance(message, DeviceInfoDocList):
            self._observation_times = {
                key: value
                for key, value in self._observation_times.items()
                if key[:2] != (location_id, message.asset_id)
            }
        now = self._clock()
        for document in message.devices:
            key = (location_id, message.asset_id, document.zid)
            # Repeated equal readings still carry a new receipt time.
            self._hub_records.pop(key, None)
            receipts = self._observation_times.setdefault(key, {})
            for name, source_fields in _OBSERVATION_FIELDS.items():
                if source_fields.intersection(document.data):
                    receipts[name] = now
            raw_type = document.device_type
            if "alarmStatus" in document.data and "deviceType" not in document.data:
                location = self._store.snapshot.find_location(location_id)
                asset = location.find_asset(message.asset_id) if location else None
                device = asset.find_device(document.zid) if asset else None
                if device is not None:
                    raw_type = device.raw_type
            for field, reading in detector_readings(document.data, raw_type).items():
                if reading is not None:
                    receipts[f"{field}_detected"] = now
            if isinstance(message, DeviceInfoDocList) and panel_inventory_baseline(document.data):
                # A complete panel document reports normal state by omitting the
                # optional alarm fields. A sparse mode/health patch cannot do so.
                receipts["alarm_state"] = now
                receipts["alarm_signal"] = now
            elif "transitionDelayEndTimestamp" in document.data:
                location = self._store.snapshot.find_location(location_id)
                asset = location.find_asset(message.asset_id) if location else None
                device = asset.find_device(document.zid) if asset else None
                if (
                    device is not None
                    and device.kind is AlarmDeviceKind.SECURITY_PANEL
                    and device.phase in {AlarmPhase.IDLE, AlarmPhase.EXIT_DELAY}
                ):
                    # A transition-only patch observes that phase, not a retained
                    # entry/alarm/unknown state and not the separate alarm signal.
                    receipts["alarm_state"] = now

    async def _maintain(self, runtime):
        while self._active():
            await asyncio.sleep(self._health_interval)
            if not self._valid_runtime(runtime, runtime.epoch):
                return
            location = self._store.snapshot.find_location(runtime.seed.location_id)
            if location is None:
                continue
            for asset in location.assets:
                if (
                    asset.inventory_monotonic is None
                    or self._monotonic() - asset.inventory_monotonic > self._health_interval * 2
                ):
                    self._store.mark_asset_stale(
                        location.location_id,
                        asset.asset_id,
                        runtime.epoch,
                        connection=asset.connection,
                    )
                if runtime.transport.connected:
                    with contextlib.suppress(AlarmTransportError):
                        await runtime.transport.request_inventory(
                            asset.asset_id, epoch=runtime.epoch
                        )
            await self._publish()

    async def _publish(self):
        if not self._active():
            return
        self._prune_keypad_motion()
        records = list(self._rest_records)
        complete = self._rest_valid
        group_records = self._groups.records() if self._groups is not None else ()
        if self._groups is not None:
            complete &= self._groups.complete
            records.extend(group_records)
        group_keys = {record.key for record in group_records}
        suppressed = set()
        hub_records = {}
        for location in self._store.snapshot.locations:
            runtime = self._runtimes.get(location.location_id)
            error = runtime.error if runtime else "unavailable"
            complete &= location.inventory is AlarmInventoryStatus.COMPLETE
            for device in location.devices:
                if (
                    self._groups is not None
                    and device.raw_type == "group.light-group.beams"
                    and device.group_id is not None
                    and self._groups.has_group(location.location_id, device.group_id)
                ):
                    suppressed.add(
                        DeviceIdentity(
                            self.profile_id,
                            "ring-hub",
                            device.location_id,
                            device.asset_id,
                            device.zid,
                        ).key
                    )
                    continue
                try:
                    key = (device.location_id, device.asset_id, device.zid)
                    previous = self._hub_records.get(key)
                    if (
                        previous is not None
                        and previous[0] is device
                        and previous[1] == location.name
                        and previous[2] == error
                    ):
                        record = previous[3]
                    else:
                        record = self._device_record(device, location.name, error)
                    records.append(record)
                    # Keypad impulses and lamp write fences can change between
                    # hub packets and are deliberately evaluated every time.
                    if device.raw_type not in BEAMS_TYPES and device.raw_type != "security-keypad":
                        hub_records[key] = device, location.name, error, record
                except ValueError:
                    complete = False
                    self._error = "invalid-device-state"
        self._hub_records = hub_records
        # A healthy group list can prove absence while an unrelated hub is
        # offline. Emit an unavailable tombstone in that partial batch instead
        # of letting the catalog retain the removed group's last current value.
        for previous in self._records:
            if (
                previous.identity.provider == "ring-light-group"
                and previous.key not in group_keys
                or suppressed
                and previous.key in suppressed
            ):
                self._retired_records[previous.key] = replace(
                    _stale(
                        previous, "group-alias" if previous.key in suppressed else "device-removed"
                    ),
                    source_health="unavailable",
                )
        if complete:
            # The catalog can now reconcile absence normally.
            self._retired_records.clear()
        elif self._retired_records:
            live_keys = {record.key for record in records}
            self._retired_records = {
                key: record for key, record in self._retired_records.items() if key not in live_keys
            }
            records.extend(self._retired_records.values())
        if len(records) > _MAX_RECORDS:
            records = [_stale(record, "device-limit-exceeded") for record in self._records]
            complete = False
            self._error = "device-limit-exceeded"
        self._records = tuple(records)
        self._revision += 1
        alarms = self._alarm_commands.snapshots()
        lights = self._light_commands.snapshots()
        if self._groups is not None:
            lights += self._groups.snapshots()
        if self._error == "device-limit-exceeded":
            # No current write capability may escape a rejected inventory.
            lights = ()
        if self._callback is not None:
            result = self._callback(
                records=self._records,
                complete=bool(complete),
                revision=self._revision,
                observed_at=self._clock(),
                alarms=alarms,
                lights=lights,
                chimes=self._chime_commands.snapshots(),
                keypads=self._keypad_commands.snapshots()
                if self._error != "device-limit-exceeded"
                else (),
            )
            if inspect.isawaitable(result):
                await result

    def _device_record(self, device, location_name, error):
        fields = {
            "contact": "contact_open",
            "motion": "motion_detected",
            "battery_level": "battery_percent",
            "battery_low": "battery_low",
            "tamper": "tampered",
            "mode": "alarm_mode",
            "phase": "alarm_state",
            "signal": "alarm_signal",
            "switch_on": "light_on",
            "flood": "leak_detected",
            "freeze": "freeze_detected",
            "smoke": "smoke_detected",
            "carbon_monoxide": "co_detected",
            "lock_state": "lock_state",
            "temperature_celsius": "temperature_celsius",
            "keypad_brightness": "keypad_brightness",
            "ac_power": "ac_power",
            "siren_on": "siren_active",
            "bypassed": "bypassed",
            "faulted": "faulted",
            "glass_break": "glass_break_detected",
            "tilt": "tilt_detected",
            "valve_open": "valve_open",
        }
        observations = []
        receipts = self._observation_times.get(
            (device.location_id, device.asset_id, device.zid), {}
        )
        keypad_motion = self._keypad_motion.get((device.location_id, device.asset_id, device.zid))
        for attribute, name in fields.items():
            value = getattr(device, attribute)
            if isinstance(value, TriState):
                value = (
                    True
                    if value is TriState.ACTIVE
                    else False
                    if value is TriState.INACTIVE
                    else None
                )
            elif isinstance(value, str):
                value = None if value == "unknown" else str(value)
            observed = receipts.get(name)
            if name == "alarm_signal" and device.kind is not AlarmDeviceKind.SECURITY_PANEL:
                observed = _detector_signal_time(device, receipts)
            if name == "motion_detected" and device.kind is AlarmDeviceKind.MOTION_SENSOR:
                observed = receipts.get("sensor_motion")
            source = "hub"
            if name == "motion_detected" and device.raw_type == "security-keypad":
                value = keypad_motion.active if keypad_motion else None
                observed = (
                    keypad_motion.observed_at
                    if keypad_motion and keypad_motion.active
                    else self._clock()
                    if keypad_motion
                    else None
                )
                # An ended impulse window is a current derived "no recent
                # detection" value only while its qualified connection survives.
                # This is not a fresh Ring clear; preserve both its distinct
                # provenance and the genuine last event time in the event state.
                source = keypad_motion.source if keypad_motion else "hub"
            status = (
                "unknown"
                if value is None
                else "stale"
                if device.stale
                or observed is None
                or (
                    name == "light_on"
                    and device.raw_type in BEAMS_TYPES
                    and not self._light_commands.evidence_current(device)
                )
                else "current"
            )
            observations.append(
                DeviceObservation(
                    name,
                    value,
                    observed if value is not None else None,
                    status=status,
                    source=source,
                )
            )
        connected = (
            True
            if device.connection is AlarmConnectionStatus.ONLINE
            else False
            if device.connection is AlarmConnectionStatus.OFFLINE
            else None
        )
        observations.append(
            DeviceObservation(
                "connected",
                connected,
                receipts.get("connected") if connected is not None else None,
                status="unknown"
                if connected is None
                else "stale"
                if device.stale or "connected" not in receipts
                else "current",
                source="hub",
            )
        )
        supported = device.kind is not AlarmDeviceKind.UNKNOWN
        capability_values = {str(capability) for capability in device.capabilities}
        evidence = ["ring-hub-device-schema"] if capability_values else []
        if keypad_motion is not None:
            capability_values.add("motion")
            evidence.append("ring-keypad-motion-impulse")
        capabilities = tuple(sorted(capability_values))
        return DeviceRecord(
            identity=DeviceIdentity(
                self.profile_id, "ring-hub", device.location_id, device.asset_id, device.zid
            ),
            account_generation=self.account_generation,
            provider_generation=self.provider_generation,
            name=device.name or str(device.kind),
            family="hub",
            source_epoch=device.epoch,
            kind="beams-light" if device.raw_type in BEAMS_TYPES else str(device.kind),
            model=device.raw_type,
            location_name=location_name,
            capabilities=capabilities,
            capability_evidence=tuple(evidence),
            observations=tuple(observations),
            source_health="stale"
            if device.stale
            else "online"
            if device.connection is AlarmConnectionStatus.ONLINE
            else "offline"
            if device.connection is AlarmConnectionStatus.OFFLINE
            else "unknown",
            unavailable_reason=error if device.stale else None,
            supported=supported,
            unsupported_reason=None if supported else "unrecognized-ring-device",
        )

    async def _stop_runtime(self, runtime):
        tasks = tuple(task for task in (runtime.task, runtime.maintenance) if task is not None)
        for task in tasks:
            task.cancel()
        await runtime.transport.close()
        await asyncio.gather(*tasks, return_exceptions=True)

    async def close(self):
        if self._close_task is None:
            self._closed = True
            for location_id in self._runtimes:
                self._alarm_commands.invalidate(location_id)
                self._light_commands.invalidate(location_id)
                self._keypad_commands.invalidate(location_id)
            self._close_task = asyncio.create_task(self._close_impl(), name="ring-device-close")
        await asyncio.shield(self._close_task)

    async def _close_impl(self):
        self._stop.set()
        if self._lighting_unsubscribe is not None:
            self._lighting_unsubscribe()
        if self._lighting_readback_task is not None:
            self._lighting_readback_task.cancel()
            await asyncio.gather(self._lighting_readback_task, return_exceptions=True)
        motion_tasks = tuple(self._keypad_motion_tasks)
        self._keypad_motion.clear()
        for task in motion_tasks:
            task.cancel()
        await asyncio.gather(*motion_tasks, return_exceptions=True)
        if self._task is not None:
            self._task.cancel()
        if self._group_task is not None:
            self._group_task.cancel()
        if self._groups is not None:
            await self._groups.close()
        if self._group_task is not None:
            await asyncio.gather(self._group_task, return_exceptions=True)
        await self._chime_commands.close()
        if self._device_gateway is not None:
            await self._device_gateway.close()
        await asyncio.gather(*(self._stop_runtime(runtime) for runtime in self._runtimes.values()))
        self._runtimes.clear()
        await self._gateway.close()
        if self._task is not None:
            await asyncio.gather(self._task, return_exceptions=True)


def _group_context(devices, locations, *, camera_members=None):
    """Exact REST member ownership; never infer it from a location or hub."""
    if not isinstance(devices, Mapping) or not isinstance(locations, Mapping):
        raise ValueError("invalid-group-context")
    rows = locations.get("user_locations")
    if type(rows) is not list or len(rows) > MAX_GROUP_LOCATIONS:
        raise ValueError("invalid-group-context")
    require_complete_inventory(locations, len(rows))
    names = {}
    for row in rows:
        if not isinstance(row, Mapping):
            raise ValueError("invalid-group-context")
        location = group_identifier(row.get("location_id", row.get("locationId")))
        if location in names:
            raise ValueError("invalid-group-context")
        names[location] = _text(row.get("name"), 256)
    candidates, seen, ambiguous = {}, set(), set()
    count = 0
    for family, rows in devices.items():
        if not isinstance(family, str) or not isinstance(rows, (list, dict)):
            raise ValueError("invalid-group-context")
        for row in rows.values() if isinstance(rows, dict) else rows:
            count += 1
            if count > _MAX_RECORDS or not isinstance(row, Mapping):
                raise ValueError("invalid-group-context")
            # Validate cameras too: the noncamera inventory intentionally skips
            # their projection, but they can still be members of a REST group.
            location = group_identifier(row.get("location_id", row.get("locationId")))
            if location not in names:
                raise ValueError("invalid-group-context")
            try:
                raw_id = row.get("id")
                device_id = api_id(raw_id, report=type(raw_id) is str)
            except GroupSchemaError:
                # Reject ambiguous/noncanonical source identity, including
                # camera rows omitted by the noncamera record projection.
                raise ValueError("invalid-group-member-context") from None
            key = (location, device_id)
            if key in seen:
                ambiguous.add(key)
            seen.add(key)
            kind = row.get("kind")
            if family in _HUB_FAMILIES or not literal_text(kind, 128, empty=False):
                continue
            # Only the exact physical row's authority counts. A contradictory
            # explicit ownership field cannot be overridden by its role label.
            owned = row.get("owned") is True or ("owned" not in row and row.get("role") == "owner")
            member = (location, device_id, kind)
            candidates[member] = owned
            if camera_members is not None and family in _CAMERA_FAMILIES:
                camera_members.add(member)
    return names, {key: value for key, value in candidates.items() if key[:2] not in ambiguous}


def _identifier(value):
    if type(value) is int and value > 0:
        value = str(value)
    if (
        not isinstance(value, str)
        or not value
        or len(value) > 128
        or any(ord(char) <= 32 or ord(char) == 127 for char in value)
    ):
        raise ValueError("invalid-discovery")
    return value


def _text(value, limit):
    if not isinstance(value, str):
        return ""
    return "".join(char for char in value if ord(char) >= 32 and ord(char) != 127)[:limit]


def _transient_read(error):
    code = getattr(error, "code", None)
    status = getattr(error, "status", None)
    if code in {"authentication-required", "permission-denied"} or status in (401, 403):
        return False
    return (
        isinstance(error, OSError)
        or code in {"network-unavailable", "timeout", "rate-limited", "invalid-response"}
        or type(status) is int
        and (status in (408, 429) or 500 <= status < 600)
    )


def _hub_authority_rows(devices):
    """Compare the hubs used by discovery for alarm, keypad and bridge writes.

    Chimes and light group members have separate ownership checks. In
    particular, camera identity is not required to discover a hub.
    """
    if not isinstance(devices, Mapping) or not devices:
        return None
    scope = {}
    for family, rows in devices.items():
        if family not in _HUB_FAMILIES:
            continue
        if not isinstance(rows, (list, dict)):
            return None
        for row in rows.values() if isinstance(rows, dict) else rows:
            if not isinstance(row, Mapping) or len(scope) >= _MAX_RECORDS:
                return None
            try:
                key = (family, _identifier(row.get("id")))
                location = _identifier(row.get("location_id", row.get("locationId")))
                owner = row.get("owner_id", row.get("ownerId"))
                if owner is not None:
                    owner = _identifier(owner)
            except ValueError:
                return None
            if key in scope:
                return None
            scope[key] = (
                location,
                owner,
                "owned" in row,
                row.get("owned") is True,
                row.get("role") == "owner",
            )
    return scope


def _error_code(error):
    code = getattr(error, "code", None)
    return (
        code
        if code in _ALLOWED_ERRORS
        else "invalid-discovery"
        if isinstance(error, ValueError)
        else "source-unavailable"
    )


def _stale(record, reason):
    return replace(
        record,
        source_health="stale",
        unavailable_reason=reason,
        observations=tuple(
            replace(observation, status="stale") if observation.value is not None else observation
            for observation in record.observations
        ),
    )


def _detector_signal_time(device, receipts):
    """A combined signal can be only as fresh as the readings it depends on."""
    if device.signal is AlarmSignal.FIRE:
        return receipts.get("smoke_detected")
    if device.signal is AlarmSignal.CARBON_MONOXIDE:
        return receipts.get("co_detected")
    if device.signal is AlarmSignal.UNKNOWN:
        return None
    times = []
    if AlarmCapability.SMOKE in device.capabilities:
        times.append(receipts.get("smoke_detected"))
    if AlarmCapability.CARBON_MONOXIDE in device.capabilities:
        times.append(receipts.get("co_detected"))
    return min(times) if times and None not in times else None


# Receipt freshness follows fields actually reported, not arbitrary device patches.
_OBSERVATION_FIELDS = {
    "contact_open": {"faulted"},
    "motion_detected": {"motionStatus"},
    "sensor_motion": {"motionStatus", "faulted"},
    "battery_percent": {"batteryLevel"},
    "battery_low": {"batteryStatus"},
    "tampered": {"tamperStatus"},
    "alarm_mode": {"mode"},
    "alarm_state": {"alarmStatus", "alarmInfo"},
    "alarm_signal": {"alarmStatus", "alarmInfo"},
    "light_on": {"on"},
    "leak_detected": {"flood"},
    "freeze_detected": {"freeze"},
    "lock_state": {"locked"},
    "temperature_celsius": {"celsius"},
    "keypad_brightness": {"brightness"},
    "ac_power": {"acStatus"},
    "siren_active": {"siren"},
    "bypassed": {"bypassed", "bypassStatus"},
    "faulted": {"faulted"},
    "glass_break_detected": {"faulted"},
    "tilt_detected": {"faulted"},
    "valve_open": {"valveState"},
    "connected": {"commStatus"},
}
