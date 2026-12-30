"""Synthetic one-shot quality diagnostics through the real isolated encoder."""

import runpy
import tempfile
from pathlib import Path

import av
import pytest
from test_homekit_live import prepared
from test_media_h264 import encode_source

from halo_server.media.transcode import (
    AccessUnitAdapter,
    VideoConfiguration,
    comparison_endpoint,
    requested_comparison,
)
from halo_server.media.transcode_worker import QualitySample, open_encoder
from halo_server.paths import ServerPaths

tool = runpy.run_path(str(Path(__file__).resolve().parents[1] / "tools/measure_live_quality.py"))


@pytest.fixture
def runtime(monkeypatch):
    # Leave enough room for the Linux socket name even with a long pytest root.
    with tempfile.TemporaryDirectory(dir="/tmp") as root:
        monkeypatch.setenv("XDG_RUNTIME_DIR", root)
        directory = ServerPaths.from_environment().runtime_directory
        directory.mkdir(mode=0o700)
        yield directory


def test_observation_requires_a_private_socket_for_this_camera(runtime):
    path = comparison_endpoint(runtime, "private-camera")
    assert "private-camera" not in path.name
    assert requested_comparison("private-camera") is None
    path.touch(mode=0o600)
    assert requested_comparison("private-camera") is None
    path.unlink()
    with tool["listen"](runtime, "private-camera") as listener:
        assert requested_comparison("other") is None
        assert requested_comparison("private-camera") == path
        sample = QualitySample(str(path))
        connection, _ = listener.accept()
        with connection, sample.channel:
            sample.remaining = 0
            assert not sample.observe(None, 0, True, ())
            sample.remaining = 1
            sample.deadline = 0
            assert not sample.observe(None, 0, True, ())
        path.chmod(0o666)
        assert requested_comparison("private-camera") is None
    assert not path.exists()


@pytest.mark.asyncio
async def test_real_worker_sends_only_numeric_pairs_and_keeps_playing_after_disconnect(runtime):
    config = VideoConfiguration(960, 960, 30, "high", "4.0", 299)
    source = encode_source(width=1080, height=1080, profile="high", level="4.1", fps=24, frames=4)
    adapter = AccessUnitAdapter(config)
    try:
        with tool["listen"](runtime, "one") as listener:
            listener.settimeout(2)
            adapter.comparison = requested_comparison("one")
            (first,) = await adapter.feed(*source[0], capture_epoch=1)
            connection, _ = listener.accept()
        with connection:
            assert requested_comparison("one") is None
            assert adapter.comparison is None
            (second,) = await adapter.feed(*source[1], capture_epoch=1)
            rows = tool["measurements"](connection)
            for i, unit in enumerate((first, second)):
                row = next(rows)
                assert len(row) == 14 and all(type(value) is int for value in row.values())
                assert row["source_key"] == row["output_key"] == int(i == 0)
                assert row["pts_90k"] == i * 3750
                assert row["width"] == row["height"] == 960
                assert row["encoded_bytes"] == len(unit.payload)
                assert row["psnr_cdb"] > 3000
        for picture in source[2:]:
            (unit,) = await adapter.feed(*picture, capture_epoch=1)
            assert unit.timestamp == picture[1]
    finally:
        await adapter.close()


@pytest.mark.asyncio
async def test_homekit_start_checks_the_scoped_camera_before_arming(runtime):
    manager, controller, identity, _, receiver = await prepared()
    try:
        with tool["listen"](runtime, controller.scope.camera_id) as listener:
            selected = VideoConfiguration(1280, 720, 30, "high", "4.0", 299)
            controller.handle.camera_kind = "lpd_v4"
            await manager.start(controller.boot, controller.scope, identity, selected)
            adapter = manager._sessions[identity].adapter
            assert str(adapter.comparison) == listener.getsockname()
            assert adapter.configuration.width == adapter.configuration.height == 960
    finally:
        receiver.close()
        await manager.close()


@pytest.mark.asyncio
async def test_full_range_camera_survives_both_decoders_and_produces_measurements(runtime):
    from dataclasses import asdict

    incoming = asdict(VideoConfiguration(1080, 1080, 25, "high", "4.0", 2000))
    frame = av.VideoFrame(1080, 1080, "yuv420p")
    frame.color_range = 2
    for i, plane in enumerate(frame.planes):
        plane.update(bytes([84 if i == 0 else 128]) * plane.buffer_size)
    camera = open_encoder(incoming | {"level": "4.1"}, source=frame)
    adapter = AccessUnitAdapter(VideoConfiguration(960, 960, 30, "high", "4.0", 299))
    decoder = av.CodecContext.create("h264", "r")
    try:
        with tool["listen"](runtime, "full") as listener:
            listener.settimeout(2)
            adapter.comparison = requested_comparison("full")
            for i in range(4):
                frame.pts = i * 3600
                (packet,) = camera.encode(frame)
                (unit,) = await adapter.feed(bytes(packet), frame.pts, capture_epoch=1)
                (picture,) = decoder.decode(av.Packet(unit.payload))
                assert picture.format.name == "yuvj420p" and picture.color_range == 2
            connection, _ = listener.accept()
        with connection:
            await adapter.close()
            rows = list(tool["measurements"](connection))
            assert [row["pts_90k"] for row in rows] == [0, 3600, 7200, 10800]
            assert all(row["psnr_cdb"] > 3000 for row in rows)
    finally:
        await adapter.close()
