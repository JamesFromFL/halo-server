"""Synthetic, in-memory checks of the optional picture comparison."""

import math
from dataclasses import asdict

import av
import numpy as np
import pytest
from test_media_h264 import encode_source

from halo_server.media.h264 import VideoConfiguration
from halo_server.media.transcode_worker import open_encoder
from halo_server.media.video_quality import PictureComparison


def picture(level, *, tile=None, width=50, height=42):
    # Non-aligned dimensions exercise both padded planes and partial blocks.
    pixels = np.full((height * 3 // 2, width), 128, dtype=np.uint8)
    pixels[:height] = level
    if tile:
        y, x = np.ogrid[:height, :width]
        pixels[:height] = level - 20 + 40 * ((x // tile + y // tile) % 2)
    return av.VideoFrame.from_ndarray(pixels, format="yuv420p")


def test_comparison_scores_luma_and_keeps_only_scalar_statistics(capsys):
    comparison = PictureComparison()
    # The synthetic output stream advances from flat luma 80 to 83.
    packets = encode_source(width=50, height=42, frames=4)
    psnr = round(2000 * math.log10(255 / 20))
    for (payload, _), reference, expected in zip(
        packets,
        (picture(80), picture(81, tile=8), picture(82, tile=1), picture(83)),
        (
            (9999, 0, 0, 0, 0, 0, 0),
            (psnr, 0, 0, 4000, 0, 0, 0),
            (psnr, 4000, 0, 0, 0, 4000, 0),
            (9999, 0, 0, 0, 0, -4000, 0),
        ),
        strict=True,
    ):
        result = comparison.compare(reference, payload)
        assert result == expected
        assert all(type(item) is int for item in result)
        assert comparison._previous == result[1:3]
    assert comparison._decoder.thread_count == 1
    assert capsys.readouterr() == ("", "")


def test_output_detail_changes_are_independent_and_input_stays_untouched():
    comparison = PictureComparison()
    encoder = open_encoder(asdict(VideoConfiguration(128, 128, 24, "high", "4.0", 2000)))
    reference = picture(90, width=128, height=128)
    original = reference.to_ndarray().copy()
    results = []
    for index, tile in enumerate((None, 1, 8)):
        frame = picture(90, tile=tile, width=128, height=128)
        frame.pts = index * 3750
        (packet,) = encoder.encode(frame)
        results.append(comparison.compare(reference, bytes(packet)))
    flat, textured, blocked = results
    assert all(r[1] == r[3] == r[5] == 0 for r in results)
    assert flat[0] > textured[0] and textured[2] > 3000
    assert textured[6] == textured[2] - flat[2]
    assert blocked[4] > 3000 and blocked[6] < -3000
    assert np.array_equal(reference.to_ndarray(), original)


@pytest.mark.parametrize("failure", ["empty", "other_size", "format", "oversized", "damaged"])
def test_comparison_waits_for_idr_and_forgets_previous_picture_on_failure(failure):
    comparison = PictureComparison()
    frames = encode_source(width=50, height=42, frames=4, force=(3,))
    assert comparison.compare(picture(81), frames[1][0]) is None
    assert comparison.compare(picture(80, tile=1), frames[0][0])[1] == 4000
    reference, payload = picture(81), frames[1][0]
    if failure == "empty":
        payload = b""
    elif failure == "other_size":
        reference = picture(81, width=48)
        payload = frames[0][0]
    elif failure == "format":
        reference = reference.reformat(format="rgb24")
    elif failure == "oversized":
        payload = bytes(2 * 1024 * 1024 + 1)
    else:
        payload = b"invalid"
    assert comparison.compare(reference, payload) is None
    assert comparison._decoder is comparison._previous is None
    assert comparison.compare(picture(82), frames[2][0]) is None
    assert comparison.compare(picture(83), frames[3][0]) == (9999, 0, 0, 0, 0, 0, 0)
