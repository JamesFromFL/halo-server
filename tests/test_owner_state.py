"""The web management projection must stay small, truthful, and media-free."""

import asyncio
import json
import time
from dataclasses import replace
from uuid import uuid4

import pytest
from test_native_service import Camera, service_fixture

from halo_server.api.admin import AdminProtocolError
from halo_server.configuration import ServerMode
from halo_server.owner_activity import OwnerActivity
from halo_server.owner_state import MAX_OWNER_STATE_BYTES
from halo_server.ring.events import EventConnectionState, NormalizedRingEvent, RingEventType


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", list(ServerMode))
async def test_management_read_never_calls_media_or_heavy_status(tmp_path, monkeypatch, mode):
    service, client, _ = service_fixture(tmp_path, mode=mode)

    def forbidden(*args, **kwargs):
        raise AssertionError("Management state acquired media or full diagnostics")

    monkeypatch.setattr(service, "status", forbidden)
    if service._homekit_bridge:
        monkeypatch.setattr(service._homekit_bridge, "status", forbidden)
        monkeypatch.setattr(service._homekit_bridge, "cameras", forbidden)
    for _ in range(10):
        state = await service.handle_admin("owner_state", {})
        assert state["schema"] == 1
        assert state["devices"][0]["observed"]["source_available"] is None
        assert state["devices"][0]["homekit"]["paired"] is None
        assert state["devices"][0]["scope"]["device_generation"] == 1
        assert state["ring"]["authenticated"]
        assert not state["truncated"]
    assert client.submissions == 0 and client.all_devices[0].snapshot_calls == 0
    assert not service._media_sessions
    assert not service.paths.state_directory.exists()


@pytest.mark.asyncio
async def test_activity_records_settled_control_after_client_disconnect(tmp_path):
    service, client, _ = service_fixture(tmp_path)
    entered, release = asyncio.Event(), asyncio.Event()

    async def set_light(enabled):
        entered.set()
        await release.wait()

    client.all_devices[0].async_set_light = set_light
    state = await service.handle_admin("owner_state", {})
    camera = state["devices"][0]
    params = camera["scope"] | {
        "camera_id": camera["id"],
        "control": "light",
        "enabled": True,
        "operation_id": str(uuid4()),
    }
    task = asyncio.create_task(service.handle_admin("camera_control", params))
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    release.set()
    await asyncio.gather(*service._owner_tasks)
    events = (await service.handle_admin("owner_state", {}))["activity"]["entries"]
    assert events[-1]["action"] == "camera_control"
    assert events[-1]["outcome"] == "accepted"
    assert set(events[-1]) == {"sequence", "at", "category", "action", "outcome", "camera_id"}


@pytest.mark.asyncio
async def test_account_transition_fences_activity_without_waiting_for_login_cleanup(tmp_path):
    service, _, sessions = service_fixture(tmp_path)
    service._set_event_state(service._listener_generation, EventConnectionState.CONNECTED)
    before = await service.handle_admin("owner_state", {})
    assert before["activity"]["entries"][-1]["outcome"] == "connected"
    sessions.active_scope = replace(sessions.active_scope, generation=2)
    after = await service.handle_admin("owner_state", {})
    assert after["epoch"] != before["epoch"]
    assert not after["activity"]["entries"] and not after["devices"]
    assert not after["ring"]["authenticated"]


def test_owner_activity_is_bounded_and_rejects_arbitrary_content():
    activity = OwnerActivity(lambda: None)
    for _ in range(300):
        activity.record("owner", "configuration_set", "accepted")
    snapshot = activity.snapshot()
    assert snapshot["cursor"] == 300
    assert len(snapshot["entries"]) == 256 and snapshot["truncated"]
    with pytest.raises(ValueError):
        activity.record("owner", "password=SECRET", "accepted")


@pytest.mark.asyncio
async def test_activity_does_not_call_uncertain_storage_failure_rejected(tmp_path, monkeypatch):
    service, _, _ = service_fixture(tmp_path)

    async def uncertain(method, params):
        raise AdminProtocolError("configuration_unavailable", "Save outcome requires reload")

    monkeypatch.setattr(service, "_dispatch_admin", uncertain)
    with pytest.raises(AdminProtocolError):
        await service.handle_admin("configuration_set", {})
    assert service._owner_activity.snapshot()["entries"][-1]["outcome"] == "unknown"


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["login", "logout"])
async def test_queued_account_operation_rechecks_epoch_under_session_lock(tmp_path, method):
    service, client, sessions = service_fixture(tmp_path)
    before = await service.handle_admin("owner_state", {})
    params = {"expected_epoch": before["epoch"]}
    if method == "login":
        params.update(email="fixture@example.invalid", password="fixture-password")
    async with service._session_change_lock:
        task = asyncio.create_task(service.handle_admin(method, params))
        await asyncio.sleep(0)
        assert not task.done()
        sessions.active_scope = replace(sessions.active_scope, generation=2)
    with pytest.raises(AdminProtocolError) as error:
        await task
    assert error.value.code == "account_changed"
    assert sessions.active_client is client
    assert service._account_integrations_ready
    assert not service._media_sessions


@pytest.mark.asyncio
async def test_activity_target_cannot_leak_from_retired_inventory(tmp_path, monkeypatch):
    service, _, sessions = service_fixture(tmp_path)
    await service.handle_admin("owner_state", {})
    assert "42" in service._owner_admin.control_backend._present
    sessions.active_scope = replace(sessions.active_scope, generation=2)

    async def reject(method, params):
        raise AdminProtocolError("bad_params", "Old camera cannot be controlled")

    monkeypatch.setattr(service, "_dispatch_admin", reject)
    with pytest.raises(AdminProtocolError):
        await service.handle_admin("camera_control", {"camera_id": "42"})
    entry = service._owner_activity.snapshot()["entries"][-1]
    assert entry["camera_id"] is None
    assert entry["outcome"] == "rejected"


@pytest.mark.asyncio
async def test_many_long_device_names_respect_wire_budget(tmp_path):
    cameras = [Camera(str(index)) for index in range(256)]
    for camera in cameras:
        camera.name = "\u4e00" * 256
    service, client, sessions = service_fixture(tmp_path, cameras=cameras)
    for _ in range(256):
        service._owner_activity.record(
            "owner", "configuration_set", "accepted", expected_scope=sessions.active_scope
        )
    state = await service.handle_admin("owner_state", {})
    assert (
        len(json.dumps(state, ensure_ascii=True, separators=(",", ":")).encode())
        <= MAX_OWNER_STATE_BYTES
    )
    assert state["truncated"]
    assert client.submissions == 0


async def test_camera_health_summary_is_current_and_never_activates_capture(tmp_path):
    from test_homekit_selection import selected_bridge

    bridge, boot, scope, service, client, _ = await selected_bridge(tmp_path)
    try:
        bridge._broker.recording_trace.trigger(scope, "offered")
        summary = (await service.handle_admin("owner_state", {}))["devices"][0]
        assert summary["homekit"]["selected"]
        assert summary["homekit"]["recording_eligible"] is False
        assert summary["homekit"]["latest_delivery"] == {"stage": "trigger", "outcome": "offered"}
        privacy = service.camera_privacy_list()["cameras"]
        if privacy:
            assert summary["observed"]["live_allowed"] is privacy[0]["effective_live_allowed"]
            assert (
                summary["observed"]["recording_allowed"]
                is privacy[0]["effective_recording_allowed"]
            )
        assert not service._media_sessions and client.submissions == 0
    finally:
        await bridge._broker.retired(boot)


@pytest.mark.parametrize("kind", [RingEventType.DOORBELL, RingEventType.MOTION])
def test_activity_counts_physical_events_not_deliveries(tmp_path, kind):
    service, client, _ = service_fixture(tmp_path)
    first = NormalizedRingEvent(
        "first",
        "42",
        "Door",
        "doorbell",
        kind,
        "ding",
        "active",
        time.time() - 1,
        time.monotonic(),
        60,
        False,
    )
    service._process_event(first)
    service._process_event(first)
    service._process_event(replace(first, event_id="update", is_update=True))
    service._process_event(
        replace(first, event_id="second", occurred_at=time.time(), received_at=time.monotonic())
    )
    service._process_event(replace(first, event_id="out-of-order", occurred_at=time.time() - 2))
    entries = service._owner_activity.snapshot()["entries"]
    assert [item["action"] for item in entries] == [str(kind)] * 3
    assert service._event_counts["distinct"] == 3
    assert service._event_counts["duplicate"] == 1
    assert not service._media_sessions and client.submissions == 0


async def test_activity_resolves_only_current_catalog_keys_across_rename(tmp_path):
    from test_device_monitor import fixture, preference, record

    service, _, sessions, monitor, providers = fixture(tmp_path)
    await service.handle_admin("devices_monitoring_set", preference(sessions))
    try:
        device = record(sessions)
        providers[0].publish((device,))
        await asyncio.sleep(0)
        for key in (device.key, "0" * 64, "SECRET"):
            with pytest.raises(AdminProtocolError):
                await service.handle_admin(
                    "devices_light_set", preference(sessions) | {"device_id": key}
                )
        providers[0].publish((replace(device, name="Renamed"),), revision=2)
        await asyncio.sleep(0)
        state = await service.handle_admin("owner_state", {})
        entries = state["activity"]["entries"][-3:]
        assert [e.get("device_id") for e in entries] == [device.key, None, None]
        assert "SECRET" not in json.dumps(entries)
        assert state["noncamera"]["devices"][0]["name"] == "Renamed"
        assert state["noncamera"]["devices"][0]["id"] == entries[0]["device_id"]
    finally:
        await monitor.close()


async def _collect_pages(service, state, resource, rows):
    page = state["pages"][resource]
    assert page["next"] == len(rows)
    while page["next"] is not None:
        page = await service.handle_admin(
            "owner_page", dict(resource=resource, offset=page["next"], version=page["version"])
        )
        assert page["epoch"] == state["epoch"]
        assert len(json.dumps(page, separators=(",", ":")).encode()) <= MAX_OWNER_STATE_BYTES
        rows = page["rows"] + rows if resource == "activity" else rows + page["rows"]
    assert len(rows) == page["total"]
    return rows


async def test_camera_and_activity_pages_are_complete_and_fenced(tmp_path):
    service, client, sessions = service_fixture(
        tmp_path, cameras=[Camera(str(i)) for i in range(256)]
    )
    for _ in range(300):
        service._owner_activity.record(
            "owner", "configuration_set", "accepted", expected_scope=sessions.active_scope
        )
    state = await service.handle_admin("owner_state", {})
    cameras = await _collect_pages(service, state, "cameras", state["devices"])
    events = await _collect_pages(service, state, "activity", state["activity"]["entries"])
    assert {item["id"] for item in cameras} == {str(i) for i in range(256)}
    assert [item["sequence"] for item in events] == list(range(45, 301))
    assert len(state["devices"]) <= 16 and len(state["activity"]["entries"]) <= 12
    assert not client.submissions
    service._owner_activity.record(
        "owner", "configuration_set", "accepted", expected_scope=sessions.active_scope
    )
    with pytest.raises(AdminProtocolError, match="changed"):
        await service.handle_admin(
            "owner_page",
            dict(resource="activity", version=state["pages"]["activity"]["version"], offset=12),
        )
    sessions.active_scope = replace(sessions.active_scope, generation=2)
    with pytest.raises(AdminProtocolError, match="changed"):
        await service.handle_admin(
            "owner_page",
            dict(resource="cameras", version=state["pages"]["cameras"]["version"], offset=16),
        )


async def test_camera_page_version_covers_live_fields_outside_summary(tmp_path, monkeypatch):
    cameras = [Camera(f"{i:02}", capabilities=("video", "light", "battery")) for i in range(17)]
    service, client, _ = service_fixture(tmp_path, cameras=cameras)
    light = False

    def observed(camera_id, _device):
        return (light if camera_id == "16" else None), None

    monkeypatch.setattr(service, "_observed_camera_controls", observed)
    backend = service._owner_admin.control_backend
    initial = await service.handle_admin("owner_state", {})
    page = initial["pages"]["cameras"]
    assert page["content_versioned"] and page["next"] == 16
    assert (await service.handle_admin("owner_state", {}))["pages"]["cameras"] == page
    revision = backend.inventory().revision
    light = True
    changed = await service.handle_admin("owner_state", {})
    assert backend.inventory().revision == revision
    assert changed["devices"] == initial["devices"]
    assert changed["pages"]["cameras"]["version"] != page["version"]
    with pytest.raises(AdminProtocolError, match="changed"):
        await _collect_pages(service, initial, "cameras", initial["devices"])
    cameras[-1].battery_life = 48
    updated = await service.handle_admin("owner_state", {})
    assert updated["pages"]["cameras"] != changed["pages"]["cameras"]
    devices = await _collect_pages(service, updated, "cameras", updated["devices"])
    assert devices[-1]["observed"]["battery_percent"] == 48
    assert devices[-1]["observed"]["light"] is True
    assert client.submissions == 0


async def test_monitor_and_bridge_are_reachable_past_old_limit(tmp_path):
    from test_device_monitor import fixture, preference, record

    service, _, sessions, monitor, providers = fixture(tmp_path)
    await service.handle_admin("devices_monitoring_set", preference(sessions))
    try:
        devices = tuple(record(sessions, identifier=str(i), name="門" * 256) for i in range(300))
        providers[0].publish(devices)
        await asyncio.sleep(0)
        state = await service.handle_admin("owner_state", {})
        for resource in ("noncamera", "bridge"):
            view = state["noncamera"]
            if resource == "bridge":
                view = view["bridge"]
            rows = await _collect_pages(service, state, resource, view["devices"])
            assert [row["id"] for row in rows] == sorted(d.key for d in devices)
        providers[0].publish(devices, revision=2)
        await asyncio.sleep(0)
        with pytest.raises(AdminProtocolError, match="changed"):
            await service.handle_admin(
                "owner_page",
                dict(
                    resource="noncamera", offset=16, version=state["pages"]["noncamera"]["version"]
                ),
            )
    finally:
        await monitor.close()
