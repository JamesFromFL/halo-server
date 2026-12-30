"""Existing source prefetch is paced once, without refreshing original sound."""

import asyncio
import struct
from types import SimpleNamespace as NS

import pytest
from test_homekit_audio_live_edge import drain, setup, source
from test_live_timeline import Clock, observe, presentation, sr

from halo_server.homekit.models import HomeKitOperationError
from halo_server.media.opus import AudioOutput, OriginalOpusBuffer


def retained_batch(*, start=100, epoch=1):
    packets = tuple(source(i, start + i * 0.06, epoch=epoch) for i in range(4))
    packets[0].startup_at = start + 0.24
    packets[0].startup_samples = 11520
    return NS(packets=packets, capture_epoch=epoch, resynchronized=False)


@pytest.mark.asyncio
@pytest.mark.parametrize("rejection", [None, "prewarm", "permission", "old", "resync"])
async def test_retained_start_is_authorized_fresh_and_paced_only_once(monkeypatch, rejection):
    context = setup(monkeypatch, cold=0)
    track = context.track
    track._view_started_at = 100
    context.now[0] = 100.24
    batch = retained_batch()
    if rejection == "prewarm":
        track._view_started_at = 100.1
    elif rejection == "permission":
        track._audio_allowed_after = 100.1
    elif rejection == "old":
        context.now[0] = 100.5
    elif rejection == "resync":
        batch.resynchronized = True
    try:
        await track._audio_batch(batch)
        assert track._retained_start is (rejection is None)
        assert [pts for pts, _ in context.calls] == (
            [0, 2880, 5760, 8640] if rejection is None else [8640]
        )
        await drain(track)
        if rejection is None:
            assert len(context.sent) == 12
            gaps = [b[0] - a[0] for a, b in zip(context.sent, context.sent[1:], strict=False)]
            assert gaps == pytest.approx([0.02] * 11)
            # Timing remains original 48k source PTS -> negotiated 24k RTP,
            # including the converter's actual signed lookahead offset.
            rtp = [struct.unpack("!I", data[4:8])[0] for _, data in context.sent]
            assert [(b - a) % 2**32 for a, b in zip(rtp, rtp[1:], strict=False)] == [480] * 11
            assert track._timeline.presentation("audio", capture_epoch=1, source_pts=0) == 100
            track._pause_delivery()
            assert not track._retained_start and track._retained_anchor is None
    finally:
        await track.close()


@pytest.mark.asyncio
async def test_authorized_acquisition_precedes_delayed_start_and_epoch_fences(monkeypatch):
    context = setup(monkeypatch, cold=0)
    track = context.track
    context.now[0] = 100.24
    # Avoid starting unrelated read/feedback owners: this specifically checks
    # start's authorization boundary plus the real batch/pacer underneath it.
    created = []

    def create(coro, **_kwargs):
        coro.close()
        future = asyncio.get_running_loop().create_future()
        future.set_result(None)
        created.append(future)
        return future

    monkeypatch.setattr("halo_server.media.homekit_audio.asyncio.create_task", create)
    try:
        track.start(NS(), track.config, speaker_volume=100, authorized_at=100)
        await track._audio_batch(retained_batch())
        assert track._retained_start and len(context.calls) == 4
        context.epoch[0] = 2
        await drain(track)
        assert not context.sent
        track._reset(2)
        assert not track._retained_start and track._retained_anchor is None
    finally:
        await track.close()
    assert created


@pytest.mark.parametrize("value", [True, -1, float("nan"), float("inf"), 101])
def test_invalid_authorized_boundary_rejected(monkeypatch, value):
    context = setup(monkeypatch)
    try:
        with pytest.raises(HomeKitOperationError) as exc:
            context.track.start(NS(), context.track.config, speaker_volume=100, authorized_at=value)
        assert exc.value.code == "invalid_configuration"
    finally:
        context.track.socket.close()
        context.track.secure.close()


def test_reordered_receipt_expiration_removes_old_interior_without_refresh():
    now = [101.0]
    buffer = OriginalOpusBuffer(clock=lambda: now[0])
    for index, receipt in enumerate((100.8, 100, 100.9)):
        buffer.append_audio(b"\x58\x01", index * 2880, received_at=receipt)
    now[0] = 102.1
    batch = buffer.read(after_sequence=0, timeout=0)
    assert [p.sequence for p in batch.packets] == [1, 3]
    assert batch.resynchronized
    assert [p.received_at for p in batch.packets] == [100.8, 100.9]
    assert sum(len(p.payload) for p in buffer.snapshot().packets) == 4


@pytest.mark.asyncio
async def test_contiguous_startup_burst_resumes_pacing_after_retained_anchor_expires(monkeypatch):
    context = setup(monkeypatch, cold=0)
    track = context.track
    track._view_started_at = 100
    context.now[0] = 100.24
    try:
        await track._audio_batch(retained_batch())
        await drain(track)
        # Simulate 60 ms source packets arriving every 10 ms on a quick reopen.
        # After the burst, contiguous PTS keep the original nominal schedule
        # beyond every receipt's deadline even as fresh packets arrive.
        for i in range(61):
            receipt = 100.24 + min(i, 20) * 0.01 + max(i - 20, 0) * 0.06
            context.now[0] = max(context.now[0], receipt)
            packet = source(i + 4, receipt)
            await track._audio_batch(NS(packets=(packet,), capture_epoch=1, resynchronized=False))
            await drain(track)
            if i == 10:
                # Source time is already 500 ms ahead of arrivals, beyond
                # the 240 ms prefetch. Begin catchup before nearing expiry.
                assert not track._retained_start
                assert track.diagnostics()["metrics"]["counters"]["catchup_packets"] > 0

        counts = track.diagnostics()["metrics"]["counters"]
        assert counts["output_budget_rejected_packets"] == 0
        assert counts["output_sent_packets"] == 65 * 3
        assert counts["output_stale_samples"] == counts["source_stale_discarded_samples"] == 0
        times = [at for at, _ in context.sent]
        assert max(b - a for a, b in zip(times, times[1:], strict=False)) <= 0.08
        rtp = [struct.unpack("!I", data[4:8])[0] for _, data in context.sent]
        assert [(ts - rtp[0]) % 2**32 for ts in rtp] == [i * 480 for i in range(65 * 3)]
    finally:
        await track.close()


@pytest.mark.asyncio
async def test_rapid_reopen_does_not_keep_starting_cold_converters_on_expiring_audio(monkeypatch):
    context = setup(monkeypatch, cold=0.122)
    track = context.track
    track._view_started_at = 100
    context.now[0] = 100.24
    try:
        await track._audio_batch(retained_batch())
        await drain(track)
        # 2.4 s of contiguous audio arrives in 200 ms, then returns to normal.
        # A 122 ms cold converter costs more than two 60 ms source intervals.
        # Preserve original receipts even while conversion and pacing run late.
        for i in range(101):
            receipt = 100.24 + min(i, 40) * 0.005 + max(i - 40, 0) * 0.06
            # The next read has 50 ms of freshness left. Its predecessor's
            # retained converter tail is already 10 ms beyond the limit.
            available = receipt + 1.15 if i == 41 else receipt
            context.now[0] = max(context.now[0], available)
            packet = source(i + 4, receipt)
            await track._audio_batch(NS(packets=(packet,), capture_epoch=1, resynchronized=False))
            await drain(track)

        counts = track.diagnostics()["metrics"]["counters"]
        assert counts["adapter_recreates"] == 1
        assert counts["source_prefix_discarded_packets"] == 3
        # The extreme burst can force losses. The final two seconds must
        # recover on the original clock, without hiding the missing samples.
        rtp = [struct.unpack("!I", data[4:8])[0] for _, data in context.sent]
        assert [(ts - rtp[0]) % 2**32 for ts in rtp[-100:]] == [
            i * 480 for i in range(105 * 3 - 100, 105 * 3)
        ]
    finally:
        await track.close()


@pytest.mark.asyncio
async def test_output_discontinuity_reanchors_without_permanent_budget_mute(monkeypatch):
    context = setup(monkeypatch, cold=0)
    track = context.track
    context.now[0] = 100.24
    try:
        await track._audio_batch(retained_batch())
        await drain(track)
        first_count = len(context.sent)
        # Same-epoch source reset or DTX gap: preserve discontinuity, do not
        # schedule the source's new numeric PTS offset thousands of seconds out.
        packet = source(0, context.now[0])
        await track._audio_outputs((AudioOutput(b"\xd8\x01", 2**32, 960, "adapt"),), packet)
        await drain(track)
        assert len(context.sent) == first_count + 1
        assert track._retained_anchor[0] == 2**32
        assert track._timing.values["sent_packets"] == first_count + 1
    finally:
        await track.close()


def test_native_prefix_expiry_and_lookahead_use_oldest_reordered_receipt(monkeypatch):
    context = setup(monkeypatch)
    track = context.track
    context.now[0] = 101.3
    track._input_spans.extend(((0, 960, 101), (960, 1920, 100)))
    assert track._expired_prefix()
    assert track._output_receipt(AudioOutput(b"\xd8\x01", -120, 120, "adapt"), 101.3) == 100
    track.socket.close()
    track.secure.close()


@pytest.mark.parametrize("sender_clock", [False, True])
def test_delayed_audio_admission_preserves_original_av_clock_relationship(sender_clock):
    clock = Clock()
    timeline = clock.timeline()
    clocks = (sr("video"), sr("audio", offset=0.02)) if sender_clock else ()
    observe(timeline, "video", receipt=100, clocks=clocks)
    # The complete audio packet arrived 20ms later, then spent 240ms in
    # existing source prefetch. Admission must not turn this into 260ms.
    clock.now = 100.26
    observe(timeline, "audio", receipt=100.02, clocks=clocks)
    assert presentation(timeline, "audio", 0) - presentation(timeline, "video", 0) == pytest.approx(
        0.02
    )
    assert presentation(timeline, "audio", 48000) - presentation(
        timeline, "video", 90000
    ) == pytest.approx(0.02)
