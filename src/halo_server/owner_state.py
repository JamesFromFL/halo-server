"""Small management projection; never traverses media diagnostics or opens media."""

from __future__ import annotations

import hashlib
import json
import time

from halo_server import __version__
from halo_server.api.admin import AdminProtocolError
from halo_server.homekit.models import CAPABILITIES
from halo_server.homekit.power import recording_supported
from halo_server.release_execution import release_status

MAX_OWNER_STATE_BYTES = 128 * 1024


def _cameras(service, context, inventory, scope, epoch):
    bridge = service._homekit_bridge
    homekit = (
        bridge.owner_summary(inventory)
        if bridge is not None
        else {
            "enabled": False,
            "adapter_boot_id": None,
            "state": "disabled",
            "registry_revision": None,
            "selected_count": 0,
            "unavailable_count": None,
            "published_count": None,
            "recording_revision": None,
        }
    )
    selected = (
        {row.camera_id for row in bridge._registry.selected(inventory.profile_id)}
        if bridge is not None and inventory.profile_id is not None
        else set()
    )
    all_published = homekit["state"] == "published"
    policies = bridge._broker.controller.recording_observations() if bridge and selected else {}
    devices = []
    for camera in inventory.cameras:
        source = service._owner_admin.control_backend._present.get(camera.scope.camera_id)
        light, siren = service._observed_camera_controls(
            camera.scope.camera_id, source[0] if source else None
        )
        settings = (
            bridge._recording_settings.camera(inventory.profile_id, camera.scope.camera_id)
            if bridge
            else None
        )
        camera_id = camera.scope.camera_id
        privacy = {}
        if source and service._camera_privacy.current(
            context, service._media_client, camera_id, source[0]
        ):
            privacy = service._camera_privacy.view(camera_id)
        capture = policies.get((inventory.profile_id, inventory.account_generation, camera_id))
        eligible = stage = failure = live_failure = None
        if capture and camera_id in selected:
            native_scope, video_allowed, audio_allowed = capture
            live_failure = bridge._live.live_failure(native_scope)
            current = bridge._recording_row(native_scope)
            eligible = bool(
                current
                and current.owner_warm
                and current.preferences.active
                and current.preferences.configuration
                and recording_supported(camera)
                and video_allowed
                and (not current.preferences.audio_active or audio_allowed)
            )
            trace = bridge._broker.recording_trace.snapshot(native_scope)
            if trace:
                stages = trace["stages"]
                if stages:
                    latest = max(stages, key=lambda key: stages[key]["at"])
                    stage = {"stage": latest, "outcome": stages[latest]["outcome"]}
                failure = trace.get("failure_code")
        devices.append(
            {
                "id": camera.scope.camera_id,
                "camera_id": camera.scope.camera_id,
                "name": camera.name,
                "source": "ring",
                "kind": "doorbell" if camera.capabilities.doorbell else "camera",
                "model": camera.model,
                "scope": scope | {"device_generation": camera.scope.device_generation},
                "capabilities": sorted(
                    key for key in CAPABILITIES if getattr(camera.capabilities, key)
                ),
                "observed": {
                    "source_available": camera.connection_state,
                    "battery_percent": camera.battery_percent,
                    "light": light,
                    "siren": siren,
                    "privacy_revision": privacy.get("revision"),
                    "live_allowed": privacy.get("effective_live_allowed"),
                    "recording_allowed": privacy.get("effective_recording_allowed"),
                },
                "homekit": {
                    "selected": camera.scope.camera_id in selected,
                    # Aggregate publication proves individual publication only when all match.
                    "published": (True if all_published else None)
                    if camera.scope.camera_id in selected
                    else False,
                    "paired": None,
                    "recording_eligible": eligible,
                    "latest_delivery": stage,
                    "delivery_failure": failure,
                    "live_failure": live_failure,
                    "owner_warm": settings.owner_warm if settings else False,
                    "recording_active": settings.preferences.active if settings else False,
                    "recording_audio_active": settings.preferences.audio_active
                    if settings
                    else False,
                },
            }
        )
    # Live controls, privacy and recording evidence can all change without
    # an inventory revision. Bind each continuation to the complete ordered
    # projection (at most 256 cameras), including rows outside the summary.
    version = _version(epoch, "cameras", inventory.revision, devices)
    return homekit, devices, version


def _version(epoch, resource, *revisions):
    # A continuation is valid only in this publication and account epoch.
    return hashlib.sha256(json.dumps([epoch, resource, *revisions]).encode()).hexdigest()


def _size(value):
    return len(json.dumps(value, ensure_ascii=True, separators=(",", ":")).encode())


def _fit(rows, budget, newest=False):
    size = _size(rows)
    while size > budget and rows:
        size -= _size(rows.pop(0 if newest else -1))
    if size > budget:
        raise ValueError("Owner data row exceeds its byte budget")


def _page(version, total, offset, rows):
    end = offset + len(rows)
    if end < total and not rows:
        raise ValueError("Owner data row exceeds its byte budget")
    return {"version": version, "total": total, "next": end if end < total else None}


def _monitor_version(epoch, monitor, view, resource):
    return _version(
        epoch,
        resource,
        monitor._generation,
        view["total"],
        view["bridge"]["total"] if resource == "bridge" else None,
        view["revision"],
        view["policy_revision"],
        view["bridge"]["revision"] if resource == "bridge" else None,
    )


def project_owner_page(service, *, resource, version, offset):
    if (
        resource not in ("cameras", "noncamera", "bridge", "activity")
        or type(offset) is not int
        or not 0 < offset <= 4096
        or not isinstance(version, str)
        or len(version) != 64
    ):
        raise AdminProtocolError("bad_params", "Invalid owner page")
    context = service._current_account_scope()
    epoch = f"{service._owner_boot_id}:{service._owner_activity.epoch}"
    if resource == "cameras":
        inventory = service._owner_admin.control_backend.inventory()
        total = len(inventory.cameras)
        scope = {
            "profile_id": inventory.profile_id,
            "account_generation": inventory.account_generation,
        }
        _, devices, current = _cameras(service, context, inventory, scope, epoch)
        rows = devices[offset : offset + 64]
    elif resource == "activity":
        activity = service._owner_activity.snapshot(offset=offset, limit=128)
        current = _version(epoch, resource, activity["cursor"])
        total = min(activity["capacity"], activity["cursor"])
        rows = activity["entries"]
    else:
        monitor = service._device_monitor
        view = monitor.snapshot(
            offset=offset,
            limit=64 if resource == "noncamera" else 0,
            bridge_offset=offset,
            bridge_limit=128 if resource == "bridge" else 0,
        )
        current = _monitor_version(epoch, monitor, view, resource)
        source = view if resource == "noncamera" else view["bridge"]
        rows, total = source["devices"], source["total"]
    if current != version or context != service._current_account_scope() or offset >= total:
        raise AdminProtocolError("operation_conflict", "Owner data changed, refresh the summary")
    _fit(rows, MAX_OWNER_STATE_BYTES - 1024, resource == "activity")
    return {
        "epoch": epoch,
        "resource": resource,
        "offset": offset,
        "rows": rows,
        **_page(current, total, offset, rows),
    }


def project_owner_state(service):
    context = service._current_account_scope()
    inventory = service._owner_admin.control_backend.inventory()
    scope = {"profile_id": inventory.profile_id, "account_generation": inventory.account_generation}
    activity = service._owner_activity.snapshot(limit=12)
    epoch = f"{service._owner_boot_id}:{activity['epoch']}"
    homekit, cameras, camera_version = _cameras(service, context, inventory, scope, epoch)
    devices = cameras[:16]
    monitor = service._device_monitor
    view = monitor.snapshot(limit=16, bridge_limit=32)
    bridge = view["bridge"]
    if len(view["devices"]) < view["total"]:
        view.update(truncated=True, complete=False)
    bridge["truncated"] = len(bridge["devices"]) < bridge["total"]
    pages = {
        "cameras": _page(camera_version, len(cameras), 0, devices) | {"content_versioned": True},
        "activity": _page(
            _version(epoch, "activity", activity["cursor"]),
            min(activity["capacity"], activity["cursor"]),
            0,
            activity["entries"],
        ),
        **{
            resource: _page(
                _monitor_version(epoch, monitor, view, resource),
                section["total"],
                0,
                section["devices"],
            )
            for resource, section in (("noncamera", view), ("bridge", bridge))
        },
    }
    result = {
        "schema": 1,
        "epoch": epoch,
        "pages": pages,
        "observed_at": time.time(),
        "daemon": {
            "boot_id": service._owner_boot_id,
            "version": __version__,
            "uptime_seconds": max(0, time.monotonic() - service._started_at)
            if service._started_at is not None
            else None,
            "stopping": service._stop_requested.is_set(),
            "release": release_status(),
        },
        "ring": {
            "authenticated": inventory.profile_id is not None
            and service._account_authority_current(),
            "restoring": service._restoring,
            "events": str(service._event_state)
            if service._account_authority_current()
            else "offline",
            "inventory_complete": inventory.complete,
        },
        "scope": scope,
        "homekit": homekit,
        "devices": devices,
        "noncamera": view,
        "activity": activity,
        "truncated": any(page["next"] is not None for page in pages.values()),
    }

    # Account for large bridge preference sets and escaped Unicode. Retain
    # at least one row per nonempty section so each continuation advances.
    sections = {
        "cameras": devices,
        "noncamera": view["devices"],
        "bridge": bridge["devices"],
        "activity": activity["entries"],
    }
    size = _size(result)
    if size > MAX_OWNER_STATE_BYTES:
        costs = {name: _size(rows) for name, rows in sections.items()}
        while size > MAX_OWNER_STATE_BYTES - 128:
            candidates = [name for name, rows in sections.items() if len(rows) > 1]
            if not candidates:
                raise ValueError("Owner state metadata exceeds its byte budget")
            name = max(candidates, key=costs.get)
            rows = sections[name]
            removed = _size(rows.pop(0 if name == "activity" else -1))
            costs[name] -= removed
            size -= removed
            pages[name]["next"] = len(rows)
            result["truncated"] = True
            if name == "noncamera":
                view.update(truncated=True, complete=False)
            if name == "bridge":
                bridge["truncated"] = True
    if context != service._current_account_scope():
        raise AdminProtocolError("account_changed", "Ring account changed during observation")
    return result
