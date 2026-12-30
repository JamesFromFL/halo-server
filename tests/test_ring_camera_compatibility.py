from types import SimpleNamespace

import aiohttp
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from ring_doorbell import Auth, Ring
from ring_doorbell import const as ring_const
from ring_doorbell.doorbot import RingDoorBell
from ring_doorbell.stickup_cam import RingStickUpCam

from halo_server.media.ring_speaker import supports_ring_camera_intercom
from halo_server.ring.devices import summarize_device, supports_ring_camera_snapshot
from halo_server.ring.inventory import update_inventory

PINNED_DOORBELL_KINDS = frozenset(
    {
        "cocoa_doorbell",
        "cocoa_doorbell_v2",
        "cocoa_doorbell_v3",
        "cocoa_doorbell_v4",
        "cocoa_doorbell_v4w",
        "cocoa_doorbell_v5",
        "cocoa_doorbell_v6",
        "df_doorbell_clownfish",
        "doorbell",
        "doorbell_graham_cracker",
        "doorbell_oyster",
        "doorbell_portal",
        "doorbell_scallop",
        "doorbell_scallop_lite",
        "doorbell_sunray",
        "doorbell_tahoe",
        "doorbell_v3",
        "doorbell_v4",
        "doorbell_v5",
        "doorbot",
        "jbox_v1",
        "lpd_v1",
        "lpd_v2",
        "lpd_v3",
        "lpd_v4",
        "newport_portal",
    }
)
PINNED_STICKUP_KINDS = frozenset(
    {
        "chromis_stickup",
        "cocoa_camera",
        "cocoa_camera_v2",
        "cocoa_camera_v3",
        "cocoa_floodlight",
        "cocoa_floodlight_v2",
        "cocoa_spotlight",
        "cocoa_spotlight_v2",
        "floodlight_pro",
        "floodlight_v2",
        "hexa_camera_2_v1",
        "hexa_camera_6_v1",
        "hp_cam_v1",
        "hp_cam_v2",
        "jewelfish_camera",
        "osprey_floodlight",
        "spotlightw_v2",
        "stickup_cam",
        "stickup_cam_elite",
        "stickup_cam_longfin",
        "stickup_cam_lunar",
        "stickup_cam_mini",
        "stickup_cam_mini_ptz_v1",
        "stickup_cam_mini_v2",
        "stickup_cam_mini_v3",
        "stickup_cam_v3",
        "stickup_cam_v4",
        "stickup_cam_wired",
    }
)
PINNED_DOORBELL_BATTERY_KINDS = frozenset(
    {
        "cocoa_doorbell",
        "cocoa_doorbell_v2",
        "cocoa_doorbell_v3",
        "cocoa_doorbell_v4",
        "cocoa_doorbell_v6",
        "df_doorbell_clownfish",
        "doorbell",
        "doorbell_oyster",
        "doorbell_portal",
        "doorbell_scallop",
        "doorbell_scallop_lite",
        "doorbell_sunray",
        "doorbell_v3",
        "doorbell_v4",
        "doorbell_v5",
        "doorbot",
        "newport_portal",
    }
)
PINNED_STICKUP_BATTERY_KINDS = frozenset(
    {
        "chromis_stickup",
        "cocoa_camera",
        "cocoa_camera_v2",
        "stickup_cam",
        "stickup_cam_lunar",
        "stickup_cam_v3",
        "stickup_cam_v4",
    }
)
PINNED_LIGHT_KINDS = frozenset(
    {
        "cocoa_floodlight",
        "cocoa_floodlight_v2",
        "cocoa_spotlight",
        "cocoa_spotlight_v2",
        "floodlight_pro",
        "floodlight_v2",
        "hp_cam_v1",
        "hp_cam_v2",
        "osprey_floodlight",
        "spotlightw_v2",
        "stickup_cam_longfin",
        "stickup_cam_v4",
    }
)
PINNED_SDK_SIREN_KINDS = frozenset(
    {
        "chromis_stickup",
        "cocoa_camera",
        "cocoa_camera_v2",
        "cocoa_camera_v3",
        "cocoa_floodlight",
        "cocoa_floodlight_v2",
        "cocoa_spotlight",
        "cocoa_spotlight_v2",
        "floodlight_pro",
        "floodlight_v2",
        "hexa_camera_2_v1",
        "hexa_camera_6_v1",
        "hp_cam_v1",
        "hp_cam_v2",
        "jewelfish_camera",
        "osprey_floodlight",
        "spotlightw_v2",
        "stickup_cam_elite",
        "stickup_cam_longfin",
        "stickup_cam_lunar",
        "stickup_cam_mini",
        "stickup_cam_mini_ptz_v1",
        "stickup_cam_mini_v2",
        "stickup_cam_mini_v3",
        "stickup_cam_v4",
        "stickup_cam_wired",
    }
)

_DOORBELL_GROUPS = (
    ring_const.DOORBELL_PRO_4K_BATTERY_KINDS,
    ring_const.DOORBELL_PRO_4K_WIRED_KINDS,
    ring_const.DOORBELL_WIRED_PLUS_2_KINDS,
    ring_const.DOORBELL_BATTERY_PRO_KINDS,
    ring_const.DOORBELL_BATTERY_2K_PLUS_KINDS,
    ring_const.DOORBELL_KINDS,
    ring_const.DOORBELL_2_KINDS,
    ring_const.DOORBELL_3_KINDS,
    ring_const.DOORBELL_4_KINDS,
    ring_const.DOORBELL_3_PLUS_KINDS,
    ring_const.DOORBELL_PRO_KINDS,
    ring_const.DOORBELL_PRO_2_KINDS,
    ring_const.DOORBELL_ELITE_KINDS,
    ring_const.DOORBELL_WIRED_KINDS,
    ring_const.DOORBELL_BATTERY_KINDS,
    ring_const.PEEPHOLE_CAM_KINDS,
    ring_const.DOORBELL_GEN2_KINDS,
)
_STICKUP_GROUPS = (
    ring_const.FLOODLIGHT_CAM_PRO_GEN2_KINDS,
    ring_const.FLOODLIGHT_CAM_2K_KINDS,
    ring_const.INDOOR_CAM_PLUS_KINDS,
    ring_const.INDOOR_CAM_4K_KINDS,
    ring_const.SPOTLIGHT_CAM_4K_PRO_KINDS,
    ring_const.OUTDOOR_CAM_2K_KINDS,
    ring_const.OUTDOOR_CAM_PRO_KINDS,
    ring_const.OUTDOOR_CAM_PLUS_KINDS,
    ring_const.ELITE_CAM_140_KINDS,
    ring_const.ELITE_CAM_360_KINDS,
    ring_const.FLOODLIGHT_CAM_KINDS,
    ring_const.FLOODLIGHT_CAM_PRO_KINDS,
    ring_const.FLOODLIGHT_CAM_PLUS_KINDS,
    ring_const.INDOOR_CAM_KINDS,
    ring_const.INDOOR_CAM_GEN2_KINDS,
    ring_const.INDOOR_CAM_PTZ_KINDS,
    ring_const.SPOTLIGHT_CAM_BATTERY_KINDS,
    ring_const.SPOTLIGHT_CAM_WIRED_KINDS,
    ring_const.SPOTLIGHT_CAM_PLUS_KINDS,
    ring_const.SPOTLIGHT_CAM_PRO_KINDS,
    ring_const.STICKUP_CAM_KINDS,
    ring_const.STICKUP_CAM_BATTERY_KINDS,
    ring_const.STICKUP_CAM_ELITE_KINDS,
    ring_const.STICKUP_CAM_GEN3_KINDS,
)


def _sdk_camera(camera_type, family, kind, *, shared=False):
    ring = SimpleNamespace(
        devices_data={
            family: {
                1: {
                    "id": 1,
                    "kind": kind,
                    "description": kind,
                    "device_id": f"test-{kind}",
                    "battery_life": "75",
                    "battery_life_2": "",
                }
            }
        }
    )
    if camera_type is RingDoorBell:
        return camera_type(ring, 1, shared=shared)
    return camera_type(ring, 1)


def test_pinned_sdk_camera_kind_inventory_is_exact_and_disjoint():
    doorbell_kinds = [kind for group in _DOORBELL_GROUPS for kind in group]
    stickup_kinds = [kind for group in _STICKUP_GROUPS for kind in group]

    assert len(doorbell_kinds) == len(set(doorbell_kinds)) == 26
    assert len(stickup_kinds) == len(set(stickup_kinds)) == 28
    assert frozenset(doorbell_kinds) == PINNED_DOORBELL_KINDS
    assert frozenset(stickup_kinds) == PINNED_STICKUP_KINDS
    assert PINNED_DOORBELL_KINDS.isdisjoint(PINNED_STICKUP_KINDS)
    assert len(PINNED_DOORBELL_KINDS | PINNED_STICKUP_KINDS) == 54


@pytest.mark.parametrize(
    ("camera_type", "family", "kind"),
    [
        *((RingDoorBell, "doorbots", kind) for kind in sorted(PINNED_DOORBELL_KINDS)),
        *((RingStickUpCam, "stickup_cams", kind) for kind in sorted(PINNED_STICKUP_KINDS)),
    ],
)
def test_all_pinned_sdk_camera_kinds_have_halo_media_shape(camera_type, family, kind):
    camera = _sdk_camera(camera_type, family, kind)
    summary = summarize_device(camera)

    assert camera.model not in {"Unknown Doorbell", "Unknown Stickup Cam"}
    assert camera.has_capability("video") is True
    assert camera.has_capability("motion_detection") is True
    assert supports_ring_camera_snapshot(camera) is True
    assert supports_ring_camera_intercom(camera) is True
    assert summary is not None
    assert summary.kind == kind
    assert summary.family == family
    assert summary.has_intercom is True
    battery_kinds = PINNED_DOORBELL_BATTERY_KINDS | PINNED_STICKUP_BATTERY_KINDS
    assert camera.has_capability("battery") is (kind in battery_kinds)
    assert summary.battery_percent == (75 if kind in battery_kinds else None)
    assert camera.has_capability("light") is (kind in PINNED_LIGHT_KINDS)
    assert summary.has_light is (kind in PINNED_LIGHT_KINDS)
    assert camera.has_capability("siren") is (kind in PINNED_SDK_SIREN_KINDS)
    assert summary.has_siren is (kind in PINNED_SDK_SIREN_KINDS)


def test_shared_doorbell_inventory_family_uses_same_pinned_media_contract():
    camera = _sdk_camera(
        RingDoorBell,
        "authorized_doorbots",
        "lpd_v4",
        shared=True,
    )

    summary = summarize_device(camera)

    assert summary is not None
    assert summary.family == "authorized_doorbots"
    assert supports_ring_camera_snapshot(camera) is True
    assert supports_ring_camera_intercom(camera) is True


async def test_real_ring_inventory_uses_sdk_models_and_rebuilds_the_index_on_loopback():
    kinds = sorted(PINNED_DOORBELL_KINDS | PINNED_STICKUP_KINDS)
    rows = {"doorbots": [], "stickup_cams": []}
    for index, kind in enumerate(kinds, 1):
        family = "doorbots" if kind in PINNED_DOORBELL_KINDS else "stickup_cams"
        rows[family].append({"id": index, "kind": kind, "description": kind})
    requests = []

    async def devices(request):
        requests.append(request.method)
        assert request.headers["hardware_id"] == "fixture"
        return web.json_response(rows)

    app = web.Application()
    app.router.add_get(ring_const.DEVICES_ENDPOINT, devices)
    async with TestServer(app) as server, aiohttp.ClientSession() as session:

        class LocalTransport:
            def request(self, method, url, **options):
                path = ring_const.DEVICES_ENDPOINT
                assert url == ring_const.API_URI + path
                return session.request(method, server.make_url(path), **options)

        auth = Auth(
            "unit-test",
            token={"access_token": "fixture", "token_type": "Bearer"},
            hardware_id="fixture",
            http_client_session=LocalTransport(),
        )
        ring = Ring(auth)
        ring.session = {}
        await update_inventory(ring, check_current=lambda: None, clock=lambda: 1)
        assert len(ring.devices().all_devices) == len(kinds)
        for index, kind in enumerate(kinds, 1):
            device = ring.devices().get_device(index)
            summary = summarize_device(device)
            assert summary.model == device.model
            assert summary.kind == kind and summary.has_intercom
            assert supports_ring_camera_snapshot(device)
            assert summary.has_siren == device.has_capability("siren")
            assert summary.has_light == device.has_capability("light")
        first = ring.devices().get_device(1)
        rows["stickup_cams"].pop()
        await update_inventory(ring, check_current=lambda: None, clock=lambda: 2)
        assert ring.devices().get_device(1) is first
        assert len(ring.devices().all_devices) == len(kinds) - 1
        assert requests == ["GET", "GET"]


def test_mini_v3_has_native_sdk_capabilities():
    kind = "stickup_cam_mini_v3"
    camera = _sdk_camera(RingStickUpCam, "stickup_cams", kind)

    summary = summarize_device(camera)

    assert kind in PINNED_STICKUP_KINDS
    assert camera.has_capability("video") is True
    assert supports_ring_camera_snapshot(camera) is True
    assert supports_ring_camera_intercom(camera) is True
    assert summary is not None
    assert summary.model == "Indoor Cam Plus"
    assert summary.battery_percent is None
    assert camera.has_capability("siren") is True
    assert summary.has_light is False
    assert summary.has_siren is True
