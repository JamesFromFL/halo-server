"""Model lookup and capability projection through the pinned SDK, offline."""

from ring_doorbell.stickup_cam import RingStickUpCam
from test_ring_camera_compatibility import _sdk_camera
from test_ring_client import _camera_row, _real_sdk_ring

from halo_server.homekit.service_backend import _capabilities
from halo_server.ring.devices import (
    has_ring_camera_capability,
    summarize_cameras,
    summarize_device,
)
from halo_server.ring.inventory import update_inventory


async def publish(ring):
    await update_inventory(ring, check_current=lambda: None, clock=lambda: 1)
    return ring.devices().all_devices


async def test_model_read_once_per_device_and_inventory_without_freezing_status(monkeypatch):
    rows = [_camera_row(1, kind="stickup_cam_v4", ring_cam_setup_flow="battery")]
    ring, _ = _real_sdk_ring(rows)
    reads = []
    original = RingStickUpCam.model

    def observed(device):
        reads.append(1)
        return original.fget(device)

    monkeypatch.setattr(RingStickUpCam, "model", property(observed))
    (first,) = await publish(ring)
    for _ in range(20):
        assert summarize_device(first).model == "Spotlight Cam Battery"
        assert summarize_cameras([first])[0]["model"] == "Spotlight Cam Battery"
    rows[0].update(ring_cam_setup_flow="wired", alerts={"connection": "offline"})
    (second,) = await publish(ring)
    assert first is second
    assert summarize_device(second).model == "Spotlight Cam Wired"
    assert summarize_device(second).online is False
    assert len(reads) == 2


async def test_each_unknown_kind_is_reported_once_across_wrappers_and_refreshes(caplog):
    kinds = ("synthetic_new_kind_a", "synthetic_new_kind_b")
    for _ in range(2):
        ring, _ = _real_sdk_ring(
            [_camera_row(i, kind=k) for i, k in enumerate((*kinds, kinds[0]), 1)]
        )
        for _ in range(2):
            devices = await publish(ring)
            for _ in range(3):
                assert all(not item["has_intercom"] for item in summarize_cameras(devices))
    assert [sum(kind in r.getMessage() for r in caplog.records) for kind in kinds] == [1, 1]


def test_unpublished_sdk_wrapper_also_observes_unknown_kind_once_and_avoids_raw_text(caplog):
    for kind in ("synthetic_unpublished", "invalid\nkind"):
        device = _sdk_camera(RingStickUpCam, "stickup_cams", kind)
        for _ in range(3):
            assert summarize_device(device).model == "Unknown Stickup Cam"
    assert sum("synthetic_unpublished" in r.getMessage() for r in caplog.records) == 1
    assert "invalid" not in caplog.text


async def test_outdoor_cam_pro_projects_upstream_capabilities_without_sdk_errors(caplog):
    ring, _ = _real_sdk_ring([_camera_row(1, kind="cocoa_camera_v3")])
    (device,) = await publish(ring)
    assert not device.has_capability("video")  # 0.9.14 has no entry for this kind.
    summary = summarize_device(device)
    capabilities = _capabilities(device)
    assert summary.model == "Outdoor Cam Pro"
    assert summary.has_siren and summary.has_intercom and not summary.has_light
    assert has_ring_camera_capability(device, "motion_detection")
    assert has_ring_camera_capability(device, "video")
    assert capabilities.video and capabilities.snapshot and capabilities.talkback
    assert capabilities.siren and "halo:siren" in capabilities.evidence
    assert not (capabilities.doorbell or capabilities.battery or capabilities.light)
    assert not caplog.records
