"""Local owner operations; never exported through the compatibility plugin."""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from dataclasses import replace
from uuid import UUID

from halo_server.api.admin import AdminProtocolError
from halo_server.configuration import (
    MAX_REVISION,
    ConfigurationConflictError,
    ConfigurationError,
    ConfigurationStore,
)
from halo_server.homekit.models import HomeKitOperationError, MediaScope
from halo_server.homekit.service_backend import ServiceHomeKitBackend
from halo_server.live_smoothing import LiveSmoothing, LiveSmoothingStore
from halo_server.media.manager import owned_thread, settle_owned
from halo_server.operation_history import SeenIds, reserve_receipt


class OwnerAdministration:
    methods = frozenset(
        {
            "owner_state",
            "identity_review",
            "identity_reclaim",
            "owner_page",
            "devices_monitoring_set",
            "devices_keypad_policy_set",
            "devices_keypad_brightness_set",
            "devices_keypad_lock_set",
            "devices_light_policy_set",
            "devices_light_set",
            "devices_chime_policy_set",
            "devices_chime_set",
            "devices_alarm_policy_set",
            "devices_alarm_mode_set",
            "devices_bridge_set",
            "devices_bridge_publication_set",
            "devices_bridge_pairing_get",
            "devices_bridge_pairing_reveal",
            "devices_bridge_pairing_reset",
            "configuration_get",
            "live_smoothing_get",
            "live_smoothing_set",
            "configuration_set",
            "camera_control_list",
            "camera_control",
            "camera_privacy_list",
            "camera_privacy_set",
            "homekit_pairing_list",
            "homekit_pairing_reveal",
            "homekit_pairing_reset",
            "doctor",
            "support_report",
            "stream_capture_start",
            "stream_capture_status",
            "stream_capture_mark",
            "stream_capture_stop",
        }
    )

    def __init__(self, service):
        self.service = service
        self.configuration = ConfigurationStore(service.paths.configuration_file)
        self.live_smoothing = LiveSmoothingStore(service.paths.state_directory)
        self.configuration_lock = asyncio.Lock()
        self.probe_lock = asyncio.Lock()
        self.control_backend = ServiceHomeKitBackend(service, owner_controls=True)
        self.controls = OrderedDict()
        self._retired_controls = SeenIds()
        self.siren_stops = {}
        from halo_server.owner_capture import OwnerCapture

        self.stream_capture = OwnerCapture(self)

    async def handle(self, method, params):
        if method in {"identity_review", "identity_reclaim"}:
            from halo_server.owner_retention import retention

            return await retention(self, method, params)
        if method == "owner_page":
            from halo_server.owner_state import project_owner_page

            if set(params) != {"resource", "offset", "version"}:
                raise AdminProtocolError("bad_params", "Owner page parameters are required")
            return project_owner_page(self.service, **params)
        if method == "owner_state":
            _only(params, set())
            from halo_server.owner_state import project_owner_state

            return project_owner_state(self.service)
        if method.startswith("stream_capture_"):
            return await self.stream_capture.handle(method, params)
        if method in {"devices_alarm_policy_set", "devices_alarm_mode_set"}:
            from halo_server.devices.alarm import MODE_FIELDS, POLICY_FIELDS

            required = MODE_FIELDS if method.endswith("mode_set") else POLICY_FIELDS
            _only(params, required)
            if set(params) != required:
                raise AdminProtocolError("bad_params", "Alarm parameters are required")
            alarm = self.service._device_monitor.alarm
            action = alarm.set_mode if method.endswith("mode_set") else alarm.configure
            return await action(**params)
        if method in {
            "devices_keypad_policy_set",
            "devices_keypad_brightness_set",
            "devices_keypad_lock_set",
        }:
            from halo_server.devices.keypad import LOCK_FIELDS, POLICY_FIELDS, SET_FIELDS

            keypad = self.service._device_monitor.keypad
            required, action = {
                "devices_keypad_policy_set": (POLICY_FIELDS, keypad.configure),
                "devices_keypad_brightness_set": (SET_FIELDS, keypad.set_brightness),
                "devices_keypad_lock_set": (LOCK_FIELDS, keypad.set_lock),
            }[method]
            _only(params, required)
            if set(params) != required:
                raise AdminProtocolError("bad_params", "Keypad parameters are required")
            return await action(**params)
        if method in {"devices_light_policy_set", "devices_light_set"}:
            from halo_server.devices.light import POLICY_FIELDS, SET_FIELDS

            required = SET_FIELDS if method == "devices_light_set" else POLICY_FIELDS
            _only(params, required)
            if set(params) != required:
                raise AdminProtocolError("bad_params", "Light parameters are required")
            light = self.service._device_monitor.light
            action = light.set_light if method == "devices_light_set" else light.configure
            return await action(**params)
        if method in {"devices_chime_policy_set", "devices_chime_set"}:
            from halo_server.devices.chime import POLICY_FIELDS, SET_FIELDS

            required = SET_FIELDS if method == "devices_chime_set" else POLICY_FIELDS
            _only(params, required)
            if set(params) != required:
                raise AdminProtocolError("bad_params", "Chime parameters are required")
            chime = self.service._device_monitor.chime
            action = chime.set_chime if method == "devices_chime_set" else chime.configure
            return await action(**params)
        if method == "devices_bridge_pairing_get":
            _only(params, set())
            return await self.service._device_monitor.bridge.publisher.pairing()
        if method in {"devices_bridge_pairing_reveal", "devices_bridge_pairing_reset"}:
            from halo_server.devices.publication import PAIRING_FIELDS

            required = PAIRING_FIELDS | ({"operation_id"} if method.endswith("reset") else set())
            _only(params, required)
            if set(params) != required:
                raise AdminProtocolError("bad_params", "Bridge pairing identity is required")
            publisher = self.service._device_monitor.bridge.publisher
            action = publisher.reset if method.endswith("reset") else publisher.reveal
            return await action(**params)
        if method == "devices_bridge_publication_set":
            required = {
                "profile_id",
                "account_generation",
                "expected_registry_revision",
                "expected_revision",
                "enabled",
            }
            _only(params, required)
            if set(params) != required:
                raise AdminProtocolError(
                    "bad_params", "Bridge publication preferences are required"
                )
            return await self.service._device_monitor.bridge.publisher.configure(**params)
        if method == "devices_bridge_set":
            from halo_server.devices.bridge import PREFERENCE_FIELDS

            required = PREFERENCE_FIELDS | {"profile_id", "account_generation", "expected_revision"}
            _only(params, required)
            if set(params) != required:
                raise AdminProtocolError("bad_params", "Bridge preferences are required")
            return await self.service._device_monitor.bridge.configure(**params)
        if method == "devices_monitoring_set":
            _only(params, {"profile_id", "account_generation", "expected_revision", "enabled"})
            required = {"profile_id", "account_generation", "expected_revision", "enabled"}
            if set(params) != required:
                raise AdminProtocolError("bad_params", "Device monitoring parameters are required")
            return await self.service._device_monitor.set_enabled(**params)
        if method in {"live_smoothing_get", "live_smoothing_set"}:
            return await self._live_smoothing(method, params)
        if method.startswith("configuration_"):
            return await self._configuration(method, params)
        if method == "camera_privacy_list":
            _only(params, set())
            return self.service.camera_privacy_list()
        if method == "camera_privacy_set":
            required = {
                "profile_id",
                "account_generation",
                "camera_id",
                "expected_revision",
                "mode",
            }
            _only(params, required)
            if set(params) != required:
                raise AdminProtocolError("bad_params", "Camera privacy preferences are required")
            return await self.service.camera_privacy_set(**params)
        if method == "camera_control_list":
            from halo_server.camera_lighting import camera_lighting_view

            _only(params, set())
            inventory = self.control_backend.inventory()
            cameras = []
            for camera in inventory.cameras:
                source = self.control_backend._present.get(camera.scope.camera_id)
                device = source[0] if source is not None else None
                light, siren = self.service._observed_camera_controls(
                    camera.scope.camera_id, device
                )
                cameras.append(
                    {
                        "camera_id": camera.scope.camera_id,
                        "device_generation": camera.scope.device_generation,
                        "name": camera.name,
                        "has_light": camera.capabilities.light,
                        "has_siren": camera.capabilities.siren,
                        "light": light,
                        "siren": siren,
                        **(
                            {
                                "lighting": camera_lighting_view(
                                    self.service, camera.scope.camera_id, device
                                )
                            }
                            if camera.capabilities.light
                            else {}
                        ),
                    }
                )
            return {
                "profile_id": inventory.profile_id,
                "account_generation": inventory.account_generation,
                "cameras": cameras,
            }
        if method == "camera_control":
            return await self._control(params)
        if method.startswith("homekit_pairing_"):
            bridge = self.service._homekit_bridge
            if bridge is None:
                raise AdminProtocolError("homekit_disabled", "Start a native HomeKit mode first")
            return await bridge.owner_pairing(method, params)
        if method in {"doctor", "support_report"}:
            return await self._diagnostics(method, params)
        raise AdminProtocolError("unknown_method", "Unknown owner method")

    async def close(self):
        tasks = tuple(
            task
            for history in (self.controls, self.siren_stops)
            for _, task in history.values()
            if not task.done()
        )
        failures = []
        try:
            await self.stream_capture.close()
        except Exception as error:
            failures.append(error)
        if tasks:
            _, pending = await asyncio.wait(tasks, timeout=5)
            if pending:
                failures.append(RuntimeError("Camera owner control retirement is pending"))
        bridge = self.service._homekit_bridge
        if bridge is not None:
            try:
                await bridge._pairing_admin.close()
            except Exception as error:
                failures.append(error)
        if failures:
            raise ExceptionGroup("Owner administration retirement incomplete", failures)

    async def _diagnostics(self, method, params):
        from halo_server.diagnostics import local_doctor

        _only(params, {"probe"} if method == "doctor" else set())
        probe = params.get("probe", False)
        if type(probe) is not bool:
            raise AdminProtocolError("bad_params", "Diagnostic probe must be a boolean")
        bridge = self.service._homekit_bridge
        if probe:
            if self.probe_lock.locked():
                raise AdminProtocolError("busy", "A diagnostic probe is already running")
            async with self.probe_lock:
                local = await local_doctor(
                    self.service.paths,
                    probe=True,
                    resources=bridge._resources if bridge is not None else None,
                )
        else:
            local = await local_doctor(
                self.service.paths, resources=bridge._resources if bridge is not None else None
            )
        # Build a new whitelist; never sanitize arbitrary status/store/log data.
        native = bridge.status() if bridge is not None else {}
        boolean_keys = (
            "transport_ready",
            "camera_ready",
            "live_video_ready",
            "live_audio_ready",
            "snapshots_ready",
            "recording_samples_ready",
            "recording_delivery_ready",
            "pairing_maintenance_available",
            "pairing_storage_recovery_required",
        )
        count_keys = (
            "selected_cameras",
            "unavailable_selected_cameras",
            "live_video_resources",
            "live_video_cleanup_failures",
            "snapshot_resources",
            "snapshot_cleanup_failures",
            "recording_resources",
            "recording_cleanup_failures",
            "recording_capture_resources",
            "recording_capture_cleanup_failures",
            "recording_broker_resources",
            "recording_warm_resources",
            "recording_warm_cleanup_failures",
            "bulk_resources",
            "bulk_cleanup_pending",
            "pairing_maintenance_pending",
        )
        runtime = {key: native[key] for key in boolean_keys if type(native.get(key)) is bool}
        runtime.update(
            {
                key: native[key]
                for key in count_keys
                if type(native.get(key)) is int and native[key] >= 0
            }
        )
        try:
            saved = await self._configuration("configuration_get", {})
            runtime["configuration_available"] = True
        except AdminProtocolError:
            saved = {"saved": {"mode": "unavailable"}, "restart_required": True}
            runtime["configuration_available"] = False
        smoothing = await self._live_smoothing("live_smoothing_get", {})
        runtime.update(
            {
                "mode": self.service.configuration.mode.value,
                "saved_mode": saved["saved"]["mode"],
                "restart_required": saved["restart_required"]
                or smoothing.get("restart_required", False),
                "account_authenticated": self.service._sessions.active_client is not None
                and self.service._account_authority_current(),
                "event_connected": str(self.service._event_state) == "connected",
            }
        )
        return {
            "schema": 1,
            "kind": "daemon" if method == "doctor" else "support",
            "local": local,
            "runtime": runtime,
            "limitations": ["real-ring-apple-not-qualified"],
        }

    async def _live_smoothing(self, method, params):
        writing = method == "live_smoothing_set"
        _only(params, {"expected_revision", "enabled"} if writing else set())
        applied = self.service.live_smoothing
        try:
            if writing:
                revision = params.get("expected_revision")
                enabled = params.get("enabled")
                if (
                    type(revision) is not int
                    or not 0 <= revision <= MAX_REVISION
                    or type(enabled) is not bool
                ):
                    raise AdminProtocolError("bad_params", "Invalid live smoothing settings")
                saved = await owned_thread(
                    self.live_smoothing.save, LiveSmoothing(revision, enabled)
                )
            else:
                saved = await owned_thread(self.live_smoothing.load)
        except ConfigurationConflictError as error:
            raise AdminProtocolError(
                "configuration_conflict", "Live smoothing changed. Reload before saving."
            ) from error
        except ConfigurationError as error:
            if not writing:
                return {"available": False, "code": "unreadable", "applied": applied}
            raise AdminProtocolError(
                "configuration_unavailable", "Could not confirm live smoothing. Reload to check."
            ) from error
        return {
            "available": True,
            "revision": saved.revision,
            "saved": saved.enabled,
            "applied": applied,
            "restart_required": saved.enabled != applied,
        }

    async def _configuration(self, method, params):
        allowed = set() if method == "configuration_get" else {"expected_revision", "configuration"}
        _only(params, allowed)
        async with self.configuration_lock:
            try:
                saved = await owned_thread(self.configuration.load)
                if method == "configuration_set":
                    revision, value = params.get("expected_revision"), params.get("configuration")
                    if (
                        type(revision) is not int
                        or not 0 <= revision < 2**53
                        or not isinstance(value, dict)
                        or set(value)
                        != {"mode", "plugin_host", "plugin_port", "rtsp_host", "rtsp_port"}
                    ):
                        raise AdminProtocolError(
                            "bad_params", "Server configuration parameters are invalid"
                        )
                    proposed = replace(saved, **value)
                    from halo_server.release_execution import validate_operating_mode

                    try:
                        validate_operating_mode(proposed)
                    except ConfigurationError as error:
                        raise AdminProtocolError("managed_mode_unsupported", str(error)) from error
                    task = asyncio.create_task(
                        owned_thread(self.configuration.save, proposed, expected_revision=revision),
                        name="owner-configuration-save",
                    )
                    try:
                        saved = await asyncio.shield(task)
                    except asyncio.CancelledError:
                        await settle_owned(task)
                        raise
            except ConfigurationConflictError as error:
                raise AdminProtocolError(
                    "configuration_conflict", "Server configuration changed; reload before saving"
                ) from error
            except ConfigurationError as error:
                raise AdminProtocolError(
                    "configuration_unavailable",
                    "Server configuration could not be read or saved safely",
                ) from error
            applied = self.service.configuration

            def comparable(row):
                return {
                    key: value
                    for key, value in row.as_dict().items()
                    if key not in {"revision", "version"}
                }

            return {
                "saved": saved.as_dict(),
                "applied": applied.as_dict(),
                "restart_required": comparable(saved) != comparable(applied),
            }

    async def _control(self, params):
        _only(
            params,
            {
                "profile_id",
                "account_generation",
                "camera_id",
                "device_generation",
                "operation_id",
                "control",
                "enabled",
            },
        )
        try:
            operation = params["operation_id"]
            if not isinstance(operation, str) or str(UUID(operation)) != operation:
                raise ValueError
            scope = MediaScope(
                params["profile_id"],
                params["camera_id"],
                params["account_generation"],
                params["device_generation"],
                1,
            )
            control, enabled = params["control"], params["enabled"]
            if control not in {"light", "siren"} or type(enabled) is not bool:
                raise ValueError
        except (KeyError, TypeError, ValueError) as error:
            raise AdminProtocolError(
                "bad_params", "Camera control parameters are invalid"
            ) from error
        identity = scope, control, enabled
        existing = self.controls.get(operation) or self.siren_stops.get(operation)
        if existing is not None:
            if existing[0] != identity:
                raise AdminProtocolError("operation_conflict", "Camera operation identity changed")
            return await asyncio.shield(existing[1])
        # Never evict a running operation or replay a possibly-sent command.
        history = self.siren_stops if control == "siren" and not enabled else self.controls
        reserve_receipt(history, self._retired_controls, operation, limit=4096)
        self.control_backend.inventory()

        async def apply():
            try:
                await self.control_backend.set_control(
                    scope,
                    control,
                    enabled,
                    admission=lambda: not self.service._stop_requested.is_set(),
                )
            except HomeKitOperationError as error:
                return {
                    "status": "unknown" if error.possibly_sent else "rejected",
                    "code": error.code,
                }
            return {"status": "accepted", "code": "ok"}

        task = asyncio.create_task(apply(), name="owner-camera-control")
        task.add_done_callback(lambda done: done.exception() if not done.cancelled() else None)
        history[operation] = identity, task
        return await asyncio.shield(task)


def _only(params, allowed):
    if not isinstance(params, dict) or set(params) - allowed:
        raise AdminProtocolError("bad_params", "Owner parameters are invalid")
