"""Run two minutes of synthetic H.264 per scene, entirely offline.

Run `.venv/bin/python tools/validate_live_video.py` on the target host.
Each line is one JSON result. A nonzero exit flags any failed bound. No
images, compressed video, camera connections or live settings are needed.
"""

import argparse
import json
import time
from dataclasses import asdict
from fractions import Fraction

import av
import numpy as np

from halo_server.media.h264 import VideoConfiguration, parse_sps, split_annexb
from halo_server.media.transcode_worker import Encoder
from halo_server.media.video_quality import PictureComparison

FPS = 24
STEP = 90000 // FPS
GOP = 50
FRAMES = 120 * FPS
SCENES = ("static", "night", "motion", "landscape")
SQUARE = ((960, 960, 299), (480, 480, 132))
LANDSCAPE = ((1280, 720, 299),)


def pictures(scene, count):
    """Stationary lines, texture and sensor noise, with optional moving foreground."""
    width = 1920 if scene == "landscape" else 1080
    rng = np.random.default_rng(42)
    y, x = np.ogrid[:1080, :width]
    lines = ((x + y // 4) % 96 < 3) * 18 + (y % 37 < 3) * 28
    grain = rng.normal(0, 6, (270, width // 4)).repeat(4, axis=0).repeat(4, axis=1)
    wall = 90 + 40 * np.cos(x / 130 + y / 230) + 25 * np.sin(y / 172) + lines + grain
    if scene == "night":
        wall = wall * 0.45 + 14
    # Slide a fixed noise field by a different offset each frame. Restrict the
    # base range so adding sensor noise cannot wrap an eight-bit luma sample.
    base = np.clip(wall, 20, 232).astype(np.int16)
    sigma = 5 if scene == "night" else 2
    noise = np.clip(rng.normal(0, sigma, base.shape), -20, 20).astype(np.int16)
    pixels = np.full((1620, width), 128, dtype=np.uint8)
    for index in range(count):
        shift = tuple(rng.integers(0, base.shape))
        pixels[:1080] = base + np.roll(noise, shift, axis=(0, 1))
        if scene == "motion":
            left = 60 + (index * 9 % 800)
            pixels[420:750, left : left + 150] = 180
            pixels[435:735:5, left + 8 : left + 142] = 30
        frame = av.VideoFrame.from_ndarray(pixels, format="yuv420p")
        frame.pts, frame.time_base, frame.color_range = index * STEP, Fraction(1, 90000), 2
        yield frame


def source(scene, count):
    """Declare 25 fps in the SPS and deliver 24 fps in the source timestamps."""
    encoder = av.CodecContext.create("libx264", "w")
    encoder.width = 1920 if scene == "landscape" else 1080
    encoder.height, encoder.pix_fmt, encoder.color_range = 1080, "yuv420p", 2
    encoder.time_base, encoder.framerate = Fraction(1, 90000), Fraction(25)
    encoder.thread_count, encoder.bit_rate = 1, 1_440_000
    encoder.gop_size, encoder.max_b_frames = GOP, 0
    encoder.options = {
        "preset": "veryfast",
        "tune": "zerolatency",
        "profile": "high",
        "level": "4.1",
        "x264-params": "force-cfr=1:scenecut=0:repeat-headers=1:vbv-maxrate=1440:vbv-bufsize=1000",
    }
    for index, frame in enumerate(pictures(scene, count)):
        (packet,) = encoder.encode(frame)
        payload = bytes(packet)
        nals = split_annexb(payload)
        if any(nal[0] & 31 == 5 for nal in nals) != (index % GOP == 0):
            raise ValueError("Unexpected synthetic source keyframe schedule")
        if index == 0 and parse_sps(next(n for n in nals if n[0] & 31 == 7)).frame_rate != 25:
            raise ValueError("Expected a 25 fps source SPS")
        yield payload


class Trial(Encoder):
    """Observe the real scaled input and decode the matching Halo output."""

    def __init__(self, width, height, kbps, *, periodic_idr=False):
        super().__init__(
            asdict(VideoConfiguration(width, height, 30, "high", "4.0", kbps)),
            periodic_idr=periodic_idr,
        )
        self.comparison = PictureComparison()
        self.idrs = []
        self.sizes = []
        self.times = []
        self.encode_times = []
        self.detail = []
        self.output_contrast = []
        self.psnr = []

    def encode(self, output, source):
        self.reference = output
        start = time.perf_counter_ns()
        packets = super().encode(output, source)
        self.encode_times.append((time.perf_counter_ns() - start) / 1e6)
        return packets

    def measure(self, index, payload):
        start = time.perf_counter_ns()
        ((pts, token, output),) = self.feed(payload, index * STEP, 0)
        self.times.append((time.perf_counter_ns() - start) / 1e6)
        if pts != index * STEP or token or self.pending:
            raise ValueError("Expected immediate frame delivery at the original timestamp")
        if any(n[0] & 31 == 5 for n in split_annexb(output)):
            self.idrs.append(index)
        self.sizes.append(len(output))
        result = self.comparison.compare(self.reference, output)
        if result is None or not result[1] or not result[2]:
            raise ValueError("Missing decoded comparison or flat source picture")
        psnr, before, after, *_ = result
        self.detail.append(100 * after / before)
        self.output_contrast.append(after)
        self.psnr.append(psnr / 100)

    def summary(self, scene):
        # Compare output contrast to the previous three outputs, including
        # source IDRs. A sharpening input alone can lower the output/input
        # ratio, even when the output itself has not lost any detail.
        contrast = np.asarray(self.output_contrast)
        previous = np.convolve(contrast[:-1], np.ones(3) / 3, "valid")
        loss = previous - contrast[3:]
        dips = 100 * loss / previous
        worst_index = int(dips.argmax())
        # Contrast is in hundredths of a luma unit. During initial convergence
        # the dark fixture has as little as 0.24 contrast, so a 0.04 change
        # amounts to 16.7%. Report it, but require at least 0.05 absolute loss
        # to flag a startup dip. After one second apply a tighter relative
        # limit to every frame, even at very low contrast.
        startup = slice(0, FPS - 3)
        bad_start = np.any((dips[startup] >= 15) & (loss[startup] >= 5))
        steady = float(dips[FPS - 3 :].max())
        windows = np.convolve(self.sizes, np.ones(FPS, dtype=int), "valid")
        peak = int(windows.max())
        kbps = self.config["max_bit_rate"]
        p95 = float(np.percentile(self.times, 95))
        average = float(np.mean(self.detail))
        mean_psnr = float(np.mean(self.psnr))
        checks = {
            "only_start_idr": self.idrs == [0],
            "rolling_bitrate": peak * 8 <= kbps * 1000,
            "mean_detail": average >= (65 if scene == "night" else 75),
            "mean_psnr": mean_psnr > 34,
            "worst_dip": not bad_start and steady < 10,
            "realtime_p95": p95 <= 1000 / FPS,
        }
        return {
            "scene": scene,
            "width": self.config["width"],
            "height": self.config["height"],
            "limit_kbps": kbps,
            "frames": len(contrast),
            "source_idrs": len(range(0, len(contrast), GOP)),
            "output_idr_frames": self.idrs,
            "mean_contrast_ratio_percent": round(average, 2),
            "worst_output_dip_percent": round(float(dips[worst_index]), 2),
            "worst_dip_frame": worst_index + 3,
            "worst_dip_luma": round(float(loss[worst_index]) / 100, 3),
            "worst_steady_dip_percent": round(steady, 2),
            "mean_psnr_db": round(mean_psnr, 2),
            "peak_one_second_bytes": peak,
            "first_feed_ms": round(self.times[0], 2),
            "median_encode_ms": round(float(np.median(self.encode_times)), 2),
            "p95_encode_ms": round(float(np.percentile(self.encode_times, 95)), 2),
            "median_feed_ms": round(float(np.median(self.times)), 2),
            "p95_feed_ms": round(p95, 2),
            "failures": [key for key, ok in checks.items() if not ok],
        }


def validate(scene, count=FRAMES):
    trials = [Trial(*target) for target in (LANDSCAPE if scene == "landscape" else SQUARE)]
    for index, payload in enumerate(source(scene, count)):
        for trial in trials:
            trial.measure(index, payload)
    return [trial.summary(scene) for trial in trials]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scene", choices=SCENES, help="Run just one scene")
    args = parser.parse_args()
    passed = True
    for scene in (args.scene,) if args.scene else SCENES:
        for row in validate(scene):
            print(json.dumps(row), flush=True)
            if row["failures"]:
                passed = False
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
