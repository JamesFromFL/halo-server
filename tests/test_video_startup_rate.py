"""The decoder's SPS can avoid a startup reset without controlling frame admission."""

from dataclasses import asdict
from fractions import Fraction

import pytest
from test_media_h264 import encode_source, source_sps

from halo_server.media.h264 import VideoConfiguration, split_annexb
from halo_server.media.transcode_worker import Encoder, RateCadence


def worker(*, periodic_idr=False):
    return Encoder(
        asdict(VideoConfiguration(320, 240, 30, "main", "3.1", 1000)),
        periodic_idr=periodic_idr,
    )


def test_declared_25_actual_24_avoids_both_startup_and_later_encoder_resets():
    # Relative 90 kHz timestamps from the short doorbell comparison. The
    # half-second estimate rounds to 23 even though the stream settles at 24.
    stamps = [
        0,
        5999,
        11972,
        15652,
        19294,
        22883,
        26387,
        29839,
        33211,
        36518,
        39760,
        42940,
        46067,
        49152,
        52204,
        55241,
    ]
    last = stamps[-1]
    stamps.extend(last + i * 3750 for i in range(1, 24 * 12 + 1))
    source = encode_source(fps=25, frames=50, profile="high", gop=50)
    encoder = worker()
    idrs = []
    for i, pts in enumerate(stamps):
        ((stamp, token, payload),) = encoder.feed(source[i % len(source)][0], pts, 0)
        assert stamp == pts and token == 0 and not encoder.pending
        if any(nal[0] & 31 == 5 for nal in split_annexb(payload)):
            idrs.append((pts, source_sps(payload).frame_rate))
    assert idrs == [(0, 25)]
    assert encoder.rate.calibrated and encoder.refreshes == 0


@pytest.mark.parametrize(
    ("hint", "expected"),
    [
        (None, 30),
        (0, 30),
        (1, 30),
        (15, 30),
        (23, 30),
        (Fraction(24000, 1001), 24),
        (24, 24),
        (Fraction(30000, 1001), 30),
        (60, 30),
    ],
)
def test_startup_hint_is_bounded_by_the_selected_ceiling(hint, expected):
    rate = RateCadence(30)
    assert rate.seed(hint) == expected
    assert rate.observe(0) == expected


def test_sustained_rate_change_retires_the_hint_and_its_single_fps_tolerance():
    rate = RateCadence(30)
    rate.seed(25)
    stamp = 0
    for fps, expected in ((24, 25), (15, 15), (16, 16)):
        for _ in range(12 * fps):
            stamp += 90000 // fps
            rate.observe(stamp)
        assert rate.target == expected


def test_legacy_mode_starts_at_the_selected_ceiling_and_recalibrates():
    encoder = worker(periodic_idr=True)
    source = encode_source(fps=25, frames=13)
    for i, (data, _) in enumerate(source):
        ((_, _, payload),) = encoder.feed(data, i * 3750, 0)
        if i in {0, 12}:
            assert source_sps(payload).frame_rate == (30 if i == 0 else 24)
    assert encoder.refreshes == 1
