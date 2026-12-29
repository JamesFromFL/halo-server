"""Package metadata stays process-local; camera compatibility stays current."""

from types import SimpleNamespace

import pytest

from halo_server.media import ring_speaker


@pytest.fixture(autouse=True)
def isolated_version_cache():
    ring_speaker._ring_doorbell_version.cache_clear()
    yield
    ring_speaker._ring_doorbell_version.cache_clear()


class Camera:
    video = True

    def has_capability(self, name):
        return name == "video" and self.video

    def generate_async_webrtc_stream(self): ...
    def on_webrtc_candidate(self): ...
    def close_webrtc_stream(self): ...
    def get_ice_servers(self): ...


def metadata(monkeypatch, value):
    calls = []

    def version(name):
        calls.append(name)
        if isinstance(value, Exception):
            raise value
        return value

    monkeypatch.setattr(ring_speaker.importlib_metadata, "version", version)
    return calls


def test_metadata_is_read_once_across_repeated_seven_camera_inventory_checks(monkeypatch):
    calls = metadata(monkeypatch, "0.9.14")
    cameras = [Camera() for _ in range(7)]
    for _ in range(100):
        for camera in cameras:
            assert ring_speaker.supports_ring_camera_intercom(camera)
    assert calls == ["ring-doorbell"]


def test_cached_version_does_not_cache_device_capability_or_contract(monkeypatch):
    calls = metadata(monkeypatch, "0.9.14")
    camera = Camera()
    assert ring_speaker.supports_ring_camera_intercom(camera)
    camera.video = False
    assert not ring_speaker.supports_ring_camera_intercom(camera)
    camera.video = True
    assert ring_speaker.supports_ring_camera_intercom(camera)
    camera.close_webrtc_stream = None
    assert not ring_speaker.supports_ring_camera_intercom(camera)
    assert calls == ["ring-doorbell"]


@pytest.mark.parametrize(
    "version",
    ["0.9.15", ring_speaker.importlib_metadata.PackageNotFoundError("ring-doorbell")],
    ids=["unsupported", "missing"],
)
@pytest.mark.asyncio
async def test_unsupported_or_missing_metadata_stays_fail_closed(monkeypatch, version):
    calls = metadata(monkeypatch, version)
    for _ in range(7):
        assert not ring_speaker.supports_ring_camera_intercom(Camera())
    with pytest.raises(ring_speaker.RingSpeakerControlError, match="not validated"):
        await ring_speaker.activate_ring_camera_speaker(SimpleNamespace(), "no-stream")
    assert calls == ["ring-doorbell"]
