"""Cycle-locked source stalls, measured at the two live SRTP sender outputs."""

import asyncio
from dataclasses import replace
from itertools import pairwise
from statistics import median

import pytest
from test_homekit_live import CONFIG, DeferredAdapter
from test_live_playout_av import run_pair
from test_media_h264 import synthetic_sps

HIGH = replace(CONFIG, width=1280, height=720, fps=24, max_bit_rate=299)
LOW = replace(HIGH, width=640, height=360, max_bit_rate=132)


def phase_arrivals(phase, *, overrun=False):
    # A large picture need not stall delivery. Also include unrelated holds,
    # one affecting video alone. Times are synthetic, not packet captures.
    holds = (325, 395, 433, 0, 294, 375, 409, 0, 332, 390, 0, 350, 440, 0)
    stops = {i * 48 + phase: hold / 1000 for i, hold in enumerate(holds, 1) if hold}
    stops.update({177: 0.246, 544: 0.271})
    if overrun:
        stops[9 * 48 + phase] = 0.617 - 1 / 24

    def arrival(pts, audio=False):
        # Release the backlog over a short interval. Audio normally returns
        # about 70 ms earlier, as suggested by the binned arrival counters.
        result = pts
        for index, hold in stops.items():
            if (audio and index == 544) or pts < index / 24:
                continue
            elapsed = pts - index / 24
            end = index / 24 + hold - (0.070 if audio else 0)
            result = max(result, end + 0.08 * elapsed)
        return result, pts

    return [arrival(i / 24) for i in range(720)], [arrival(i * 0.06, True) for i in range(500)]


def access_unit(size, *, idr=False, config=HIGH):
    # Synthetic slice bytes with the right SPS, as in the wire budget tests.
    if not idr:
        return b"\0\0\1\x41".ljust(size, b"\xab")
    sps = synthetic_sps(
        width_mbs=config.width // 16,
        height_mbs=(config.height + 15) // 16,
        crop=(0, 0, 0, (-config.height % 16) // 2),
    )
    return (b"\0\0\1" + sps + b"\0\0\1\x68\xc0\0\0\1\x65").ljust(size, b"\xab")


def replay_phase(monkeypatch, enabled, phase, *, overrun=False, prefetch=True):
    video, audio = phase_arrivals(phase, overrun=overrun)
    feeds = []

    def picture(i):
        if i == 0 or i % 48 == phase:
            size = (19000, 27000, 44000, 21000)[i // 48 % 4]
            return access_unit(size, idr=True), frozenset({7, 8, 5})
        return access_unit(6100 + i % 7 * 120), frozenset({1})

    class Adapter(DeferredAdapter):
        # Stand in for codec work. As in adaptation, an input IDR need not
        # become an output IDR. Only startup and a resize force output IDRs.
        async def feed(self, payload, timestamp, *, capture_epoch, received_at):
            now = asyncio.get_running_loop().time()
            idr = not feeds or feeds[-1][1] != self.config
            feeds.append((timestamp, self.config, now - received_at))
            size = 4200 if idr else 1350 if len(payload) > 10000 else 1050
            if self.config == LOW:
                size //= 2
            (frame,) = await super().feed(
                access_unit(size, idr=idr, config=self.config),
                timestamp,
                capture_epoch=capture_epoch,
                received_at=received_at,
            )
            frame.is_keyframe, frame.mode = idr, "adapt"
            return (frame,)

    pictures, sound = run_pair(
        monkeypatch,
        enabled,
        video,
        audio,
        prefetch=prefetch,
        picture=picture,
        adapter_factory=Adapter,
        config=HIGH,
        change=(12 + phase / 24 + 0.415, LOW) if phase else None,
    )
    assert [pts for pts, _, _ in feeds] == [i * 3750 for i in range(len(video))]
    assert feeds[0][1] == HIGH and feeds[-1][1] == (LOW if phase else HIGH)
    return pictures, sound, [wait for _, _, wait in feeds]


def send_skew(pictures, sound):
    # Match content using the input clock and 2.5 ms Opus lookahead,
    # independently of how the outgoing RTP clocks were aligned.
    for i, (_, sent) in enumerate(pictures.frames):
        pts = i / 24
        j = round((pts + 0.0025) / 0.02)
        audio_pts = j * 0.02 - 0.0025
        yield abs((sound.frames[j][1] - audio_pts) - (sent - pts))


@pytest.mark.parametrize("phase,prefetch", [(0, True), (10, True), (0, False)])
def test_phase_locked_stalls_are_smoothed_across_skips_and_resize(monkeypatch, phase, prefetch):
    raw, plain, _ = replay_phase(monkeypatch, False, phase, prefetch=prefetch)
    paced, aligned, waits = replay_phase(monkeypatch, True, phase, prefetch=prefetch)

    assert raw.frames[0] == paced.frames[0]
    assert 0.3 < median(waits[240:]) <= max(waits) <= 0.500001
    for track, smoothed in ((raw, paced), (plain, aligned)):
        stamps = [pts for pts, _ in track.frames]
        assert stamps == [pts for pts, _ in smoothed.frames]
        assert all(a < b for a, b in pairwise(stamps))
        assert max(y - x for (pts, x), (_, y) in pairwise(smoothed.frames) if pts >= 10) < 0.1

    before, after = list(send_skew(raw, plain)), list(send_skew(paced, aligned))
    assert max(y - x for x, y in zip(before, after, strict=True)) < 0.045
    assert max(after[240:]) < 0.045
    assert sum(y - x > 0.2 for (_, x), (_, y) in pairwise(raw.frames)) == 12
    assert sum(y - x > 0.2 for (_, x), (_, y) in pairwise(paced.frames)) <= 1
    if prefetch:
        # Retained startup audio already covers most of the first two holds.
        # Synchronizing to video must not create a second major audio hitch.
        assert max(y - x for (_, x), (_, y) in pairwise(aligned.frames)) < 0.1


def test_phase_locked_overrun_leaks_one_gap_then_recovers(monkeypatch):
    pictures, sound, waits = replay_phase(monkeypatch, True, 0, overrun=True)
    assert max(waits) == pytest.approx(0.5)
    gaps = [y - x for (_, x), (_, y) in pairwise(pictures.frames)]
    # A 617 ms arrival gap at 18 s cannot fit into a half-second queue.
    overrun = 18 * 24 - 1
    assert 0.11 < gaps[overrun] < 0.15
    assert max(gaps[overrun + 1 :]) < 0.06
    # The returning picture uses two datagrams, so its marker is 4.8 ms
    # later than the first packet. Subsequent pictures use one each.
    assert gaps[overrun + 1] >= 0.028
    assert min(gaps[overrun + 2 :]) >= 0.033
    assert max(list(send_skew(pictures, sound))[overrun + 24 :]) < 0.045
