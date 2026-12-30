"""Removed cameras keep their identities without blocking other advertisements."""

from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from test_homekit_selection import selected_bridge
from test_native_service import Camera

from halo_server.owner_state import project_owner_state


@pytest.fixture
async def publication(tmp_path):
    bridge, boot, _, service, client, _ = await selected_bridge(tmp_path, count=3)
    bridge._publication_enabled = True
    bridge._live.ready = bridge._live.audio_ready = bridge._snapshots.ready = True
    bridge._live.capabilities = SimpleNamespace(ready=True)
    bridge._runtime = SimpleNamespace(
        state="ready",
        boot_id=boot,
        bulk_channel=None,
        restart_count=0,
        request=AsyncMock(return_value={"accepted": True, "code": "ok"}),
    )

    async def publish(count, *, advertised=None):
        await bridge._broker.refresh()
        await bridge._configure()
        scope, revision, _, _ = bridge._config_signature
        await bridge._notice(
            {
                "v": 1,
                "kind": "accessory_status",
                "boot_id": boot,
                "request_id": str(uuid4()),
                "payload": {
                    "scope": scope,
                    "revision": revision,
                    "generation": bridge._config_generation,
                    "configured": count,
                    "published": count,
                    "advertised": count if advertised is None else advertised,
                },
            }
        )

    try:
        yield bridge, service, client.all_devices, publish
    finally:
        await bridge._broker.retired(boot)


async def test_removed_selection_keeps_identity_without_blocking_remaining_cameras(publication):
    bridge, service, devices, publish = publication
    saved = bridge._store.load()
    missing = devices.pop()
    devices.append(Camera("99"))  # Unselected cameras do not fill gaps in the selection.
    await publish(2, advertised=1)
    assert not bridge.status()["camera_ready"]
    assert bridge.owner_summary()["state"] != "published"
    await publish(2)
    status = bridge.status()
    assert status["camera_ready"]
    assert status["selected_cameras"] == 3
    assert status["unavailable_selected_cameras"] == 1
    state = project_owner_state(service)
    assert state["homekit"]["state"] == "published"
    assert state["homekit"]["selected_count"] == 3
    assert state["homekit"]["unavailable_count"] == 1
    assert state["homekit"]["published_count"] == 2
    for row in state["devices"]:
        assert row["homekit"]["published"] is row["homekit"]["selected"]
    doctor = await service._owner_admin._diagnostics("doctor", {})
    assert doctor["runtime"]["camera_ready"]
    assert doctor["runtime"]["unavailable_selected_cameras"] == 1

    devices.append(missing)
    assert not bridge.status()["camera_ready"]
    assert bridge.owner_summary()["unavailable_count"] == 0
    await publish(3)
    assert bridge.status()["camera_ready"]
    assert bridge._store.load() == bridge._registry == saved


async def test_incomplete_inventory_never_proves_removal_or_publication(publication):
    bridge, service, devices, publish = publication
    await publish(3)
    assert bridge.status()["camera_ready"]
    service._account_integrations_ready = False
    assert not bridge.status()["camera_ready"]
    devices.pop()
    assert bridge.status()["unavailable_selected_cameras"] is None
    summary = bridge.owner_summary()
    assert summary["selected_count"] == 3
    assert summary["unavailable_count"] is None
    assert summary["state"] != "published"
    service._account_integrations_ready = True
    assert not bridge.status()["camera_ready"]  # Old notice still includes the missing camera.
    await publish(2)
    assert bridge.status()["camera_ready"]


async def test_empty_publication_cannot_report_ready_when_all_selections_are_absent(publication):
    bridge, _, devices, publish = publication
    devices.clear()
    await publish(0)
    assert not bridge.status()["camera_ready"]
    assert bridge.status()["unavailable_selected_cameras"] == 3
    assert bridge.owner_summary()["state"] != "published"


async def test_equal_counts_do_not_prove_the_same_cameras_are_advertised(publication):
    bridge, _, devices, publish = publication
    missing = devices.pop()
    await publish(2)
    devices[0] = missing
    assert not bridge.status()["camera_ready"]
    assert bridge.owner_summary()["state"] != "published"
    await publish(2)
    assert bridge.status()["camera_ready"]
