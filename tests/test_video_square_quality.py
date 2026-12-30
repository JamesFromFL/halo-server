"""Bound luma quality loss when the encoder refreshes a square live picture."""

from dataclasses import asdict

import av
import numpy as np
import pytest

from halo_server.media.h264 import VideoConfiguration, split_annexb
from halo_server.media.transcode_worker import Encoder


def textured_scene(side):
    # Fixed fine texture, horizontal and vertical lines, and a moving rectangle.
    rng = np.random.default_rng(42)
    y, x = np.ogrid[:960, :960]
    texture = rng.normal(0, 6, (240, 240)).repeat(4, axis=0).repeat(4, axis=1)
    background = (
        55
        + (x % 192) // 8
        + ((x % 15 < 2) & (y < 450)) * 18
        + (y % 32 < 2) * 34
        + (x // 70 % 2) * 12
        + (y // 135 % 2) * 25
        + texture
        + rng.normal(0, 3, (960, 960))
    ).astype(np.uint8)
    pixels = np.full((1440, 960), 128, dtype=np.uint8)
    for index in range(112):
        pixels[:960] = background
        left = 90 + index * 13 % 610
        pixels[380:600, left : left + 125] = 160
        pixels[446:556, left + 37 : left + 75] = 50
        frame = av.VideoFrame.from_ndarray(pixels, format="yuv420p")
        yield frame.reformat(width=side, height=side, format="yuv420p", threads=1)


@pytest.mark.parametrize("periodic_idr", [False, True])
@pytest.mark.parametrize(
    ("side", "kbps", "max_dip", "minimum_db"), [(960, 299, 2.75, 28), (480, 132, 4, 30)]
)
def test_square_refresh_preserves_detail_at_home_bitrate(
    side, kbps, max_dip, minimum_db, periodic_idr
):
    encoder = Encoder(
        asdict(VideoConfiguration(side, side, 30, "high", "4.0", kbps)),
        periodic_idr=periodic_idr,
    )
    decoder = av.CodecContext.create("h264", "r")
    decoder.thread_count = 1
    sizes, psnr, idrs = [], [], []
    for index, frame in enumerate(textured_scene(side)):
        # Source runs at 24 fps under Home's 30 fps ceiling.
        stamp = index * 3750
        ((pts, token, payload),) = encoder.resolve(encoder.encode(frame, stamp))
        assert (pts, token) == (stamp, 0) and not encoder.pending
        sizes.append(len(payload))
        assert sum(sizes[-24:]) * 8 <= kbps * 1000
        types = {nal[0] & 31 for nal in split_annexb(payload)}
        if 5 in types:
            idrs.append(index)
            assert {7, 8} <= types
            independent = av.CodecContext.create("h264", "r")
            independent.thread_count = 1
            (key,) = independent.decode(av.Packet(payload))
            assert not key.is_corrupt and (key.width, key.height) == (side, side)
        (decoded,) = decoder.decode(av.Packet(payload))
        assert not decoded.is_corrupt
        expected = frame.to_ndarray(format="yuv420p")[:side].astype(np.float32)
        actual = decoded.to_ndarray(format="yuv420p")[:side]
        psnr.append(10 * np.log10(255**2 / np.mean((expected - actual) ** 2)))

    # Raw frames have no SPS hint. Only the compatibility mode should
    # generate new full frames after the initial 30 to 24 fps calibration.
    assert idrs == ([0, 12, 60, 108] if periodic_idr else [0, 12])
    checkpoints = [60, 108]
    dips = [np.mean(psnr[i - 3 : i]) - psnr[i] for i in checkpoints]
    assert max(dips) < max_dip
    assert min(psnr[i] for i in checkpoints) > minimum_db
    if not periodic_idr:
        assert max(dips) < 0.5
