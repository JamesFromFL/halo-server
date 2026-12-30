"""Synthetic 60 ms sources through aiortc, the native converter and SRTP pacer."""

import random
import statistics
import time

import pytest
from test_audio_retention_native import run_schedule
from test_homekit_audio_recovery_native import decode_every_packet, source_packets
from test_opus_release import feed, receiver

from halo_server.media.homekit_audio_codec import AudioAdapter
from halo_server.media.opus import AudioConfiguration


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("case", "max_gap_ms"),
    [
        ("clean", 60),
        ("single", 250),
        ("double", 310),
        ("separate", 250),
        ("swap", 125),
        ("late120", 185),
        ("late300", 250),
        ("duplicate", 60),
        ("bursty", 360),
        ("burst_loss", 360),
        ("random", 310),
    ],
)
async def test_three_later_packets_bound_missing_opus_wait(case, max_gap_ms):
    randomizer = random.Random(7)
    lost = {"single": {50}, "double": {50, 51}, "separate": {50, 90, 130}, "burst_loss": {62}}
    arrivals = []
    for i in range(1000 if case == "random" else 200):
        if i in lost.get(case, ()) or (case == "random" and i >= 8 and randomizer.random() <= 0.01):
            continue
        t = i * 0.06
        if i == 50:
            t += {"swap": 0.065, "late120": 0.125, "late300": 0.305}.get(case, 0)
        if case == "duplicate" and i % 17 == 0:
            arrivals.append((t + 0.01, i))
        if case in {"bursty", "burst_loss"}:
            if t % 2 >= 1.7:
                t = (t // 2) * 2 + 2
            t += i * 1e-6
        arrivals.append((t, i))
    now = [100.0]
    audio, frames = receiver(now)
    receipts = {}
    for t, i in sorted(arrivals):
        now[0] = 100 + t
        receipts.setdefault(i, now[0])
        await feed(audio, now, i, sequence=65500, timestamp=2**32 - 49 * 2880)
    gap = round(max(b[2] - a[2] for a, b in zip(frames, frames[1:], strict=False)) * 1000)
    hold = statistics.mean(t - m["received_at"] for _, pts, t, m in frames if pts > 4 * 2880)
    print(case, "max gap ms", gap, "mean hold ms", round(1000 * hold, 1), "delivered", len(frames))
    if case == "late300":
        del receipts[50]
    assert [(pts, m["received_at"]) for _, pts, _, m in frames] == [
        (i * 2880, receipts[i]) for i in sorted(receipts)
    ]
    assert gap <= max_gap_ms
    if case == "random":
        assert hold <= 0.0023


@pytest.mark.asyncio
async def test_loss_during_prefetch_is_bounded_too():
    now = [100.0]
    audio, frames = receiver(now)
    for i in (0, 1, 3, 4, 5, 6):
        now[0] = 100 + i * 0.06
        await feed(audio, now, i)
    assert [r[1] for r in frames] == [i * 2880 for i in (0, 1, 3, 4, 5, 6)]
    assert frames[0][3]["startup_samples"] == 2 * 2880


@pytest.mark.asyncio
@pytest.mark.parametrize("missing", [1, 2, 15])
async def test_silk_loss_keeps_worker_and_source_clock(missing):
    source = source_packets(6)
    adapter = AudioAdapter(AudioConfiguration(24000, 20, "vbr", 24))
    try:
        outputs = []
        for i, payload in enumerate(source[:3]):
            outputs.extend(await adapter.feed(payload, i * 2880))
        pid = adapter._worker.pid
        start = time.monotonic()
        recovered = await adapter.feed(source[3], (3 + missing) * 2880)
        print("loss ms", missing * 60, "conversion ms", round((time.monotonic() - start) * 1000, 2))
        assert adapter._worker.pid == pid
        assert len(recovered) <= 16
        outputs.extend(recovered)
        for i, payload in enumerate(source[4:], 4):
            outputs.extend(await adapter.feed(payload, (i + missing) * 2880))
        assert outputs[-1].timestamp - outputs[0].timestamp == ((6 + missing) * 3 - 2) * 960
        if missing <= 2:
            assert all(
                b.timestamp - a.timestamp == 960 for a, b in zip(outputs, outputs[1:], strict=False)
            )
        assert len(decode_every_packet([o.payload for o in outputs])) == len(outputs) * 960
    finally:
        await adapter.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("missing", [1, 2])
async def test_silk_loss_recovers_through_pacer_without_rewriting_source(missing):
    source = source_packets(18)
    schedule = [
        (i * 0.06, i, i * 2880, payload)
        for i, payload in enumerate(source)
        if i not in range(7, 7 + missing)
    ]
    result = await run_schedule(schedule)
    assert [(p.rtp_timestamp, p.payload) for p in result.frames] == [
        (p, b) for _, _, p, b in schedule
    ]
    assert len(result.sent) == len(result.outputs) == len(source) * 3 - 1
    assert result.diagnostics["metrics"]["counters"]["adapter_recreates"] == 0
    gap = max(b[0] - a[0] for a, b in zip(result.sent, result.sent[1:], strict=False))
    print("missing", missing, "max pacer gap ms", round(gap * 1000, 1))
    assert gap < 0.19 + missing * 0.06
    wire = [packet for _, packet in result.sent]
    assert all(
        (b.timestamp - a.timestamp) % 2**32 == 480 for a, b in zip(wire, wire[1:], strict=False)
    )
    assert len(decode_every_packet([p.payload for p in wire])) == len(wire) * 960


@pytest.mark.asyncio
async def test_recording_retains_original_reorder_window_on_shared_receiver():
    from types import SimpleNamespace

    from test_media_session import FakeClient, _receiver_kwargs, fake_supervisor

    from halo_server.media.leases import LeasePurpose
    from halo_server.media.session import CameraMediaSession

    now = [100.0]
    client = FakeClient()
    source = CameraMediaSession(
        client, SimpleNamespace(id=1), receiver_supervisor=fake_supervisor, clock=lambda: now[0]
    )
    live = source.acquire(LeasePurpose.HOMEKIT_LIVE)
    recording = source.acquire(LeasePurpose.HOMEKIT_RECORDING)
    try:
        assert len(client.futures) == 1
        callbacks = _receiver_kwargs(client.futures[0])
        recorded = source.recording_audio_buffer
        audio, frames = receiver(now, recording=callbacks["on_recording_audio"])
        arrivals = sorted((i * 0.06 + (0.305 if i == 7 else 0), i) for i in range(20))
        for t, i in arrivals:
            now[0] = 100 + t
            await feed(audio, now, i, sequence=65530, timestamp=2**32 - 10 * 2880)
        assert [row[1] for row in frames] == [i * 2880 for i in range(20) if i != 7]
        packets = recorded.snapshot().packets
        assert [p.rtp_timestamp for p in packets] == [i * 2880 for i in range(20)]
        assert [p.received_at for p in packets] == [
            100 + t for t, _ in sorted(arrivals, key=lambda x: x[1])
        ]
        assert all(p.payload == b"\x58\x01" for p in packets)
        source.release(recording.id)
        for i in range(20, 25):
            now[0] = 100 + i * 0.06
            await feed(audio, now, i, sequence=65530, timestamp=2**32 - 10 * 2880)
        assert recorded.snapshot().packets == packets
        assert frames[-1][1] == 24 * 2880
    finally:
        source.release(recording.id)
        source.release(live.id)
    assert not recorded.snapshot().packets
