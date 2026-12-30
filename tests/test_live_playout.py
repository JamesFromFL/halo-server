"""Live playout with a deterministic transport, real RTP sender and no devices."""

import asyncio
from dataclasses import replace
from itertools import pairwise

import pytest
from test_homekit_live import DeferredAdapter, encoded_picture
from test_homekit_live_join import start_sender
from test_homekit_video_recovery import controlled

from halo_server.media.live_playout import LivePlayout
from halo_server.media.live_timeline import LiveTimeline

SWITCH = "HALO_LIVE_SMOOTHING"


def arrivals(count=420, pause=0.45):
    # Hold one burst every two seconds, then deliver the entire backlog.
    return [max(i / 24, i // 48 * 2 + pause if i >= 48 else 0) for i in range(count)]


async def replay(monkeypatch, times, enabled, *, hook=None, stall=False, restart=None):
    if enabled is None:
        monkeypatch.delenv(SWITCH, raising=False)
    else:
        monkeypatch.setenv(SWITCH, enabled)
    async with controlled(monkeypatch) as (manager, _, session, clock, sink):
        poll = start_sender(session, clock)
        handle = session.handle
        adapter = session.adapter = DeferredAdapter(session.config)
        feeds, delays = [], []
        feed = adapter.feed
        picture = encoded_picture()
        offset = clock()
        index = 0

        async def capture(payload, timestamp, **kwargs):
            feeds.append((timestamp, adapter.configuration_generation, clock() - offset))
            delays.append(getattr(session, "playout_delay", 0))
            return await feed(payload, timestamp, **kwargs)

        def pts(i):
            return (i - restart if restart is not None and i >= restart else i) * 3750

        async def read(*, timeout):
            nonlocal index
            if len(feeds) == len(times) and not stall:
                raise asyncio.CancelledError
            assert clock() < offset + times[-1] + 26
            until = clock() + max(1e-7, timeout)
            if index < len(times):
                until = min(until, max(clock(), offset + times[index]))
            while index < len(times) and offset + times[index] <= until:
                if index == restart:
                    handle.buffer.clear()
                    handle.cursor = None
                handle.buffer.append_video(picture, pts(index), received_at=offset + times[index])
                index += 1
            if hook:
                await hook(manager, session, clock() - offset)
            return poll(until - clock())

        adapter.feed = capture
        handle.read = read
        if stall:
            await manager._send_video(session)
            assert session.terminal["error_code"] == "source_timeout"
            assert session.terminal_at - offset == pytest.approx(times[-1] + 25, abs=0.001)
            await asyncio.gather(*manager._ending)
        else:
            with pytest.raises(asyncio.CancelledError):
                await manager._send_video(session)
        assert [row[0] for row in feeds] == [pts(i) for i in range(len(times))]
        assert adapter.epochs == [
            1 + int(restart is not None and i >= restart) for i in range(index)
        ]
        assert session.metrics.snapshot()["counters"]["sent_access_units"] == len(times)
        return feeds, delays


@pytest.mark.asyncio
async def test_live_bursts_start_immediately_then_play_at_source_rate(monkeypatch):
    times = arrivals()
    baseline, unused = await replay(monkeypatch, times, None)
    assert max(unused) == 0
    assert (await replay(monkeypatch, times, "0"))[0] == baseline
    assert max(b[2] - a[2] for a, b in pairwise(baseline)) > 0.45
    paced, delays = await replay(monkeypatch, times, "1")
    assert paced[0] == baseline[0]
    assert max(b[2] - a[2] for a, b in pairwise(paced[240:])) < 0.1
    assert 0.4 <= max(delays) <= 0.5
    holds = [round((row[2] - t) * 1e9) for row, t in zip(paced, times, strict=True)]
    assert min(holds) >= 0 and max(holds) <= 500_000_000


@pytest.mark.asyncio
async def test_quality_change_and_keyframe_request_can_run_during_playout(monkeypatch):
    changes = []

    async def change(manager, session, at):
        if changes or at < 10:
            return
        assert not session.adapter_lock.locked()
        await manager.reconfigure(
            session.boot, session.scope, session.identity, replace(session.config, max_bit_rate=200)
        )
        manager._need_idr(session)
        assert session.adapter.keyframe_requests
        changes.append(at)

    frames, _ = await replay(monkeypatch, arrivals(), "1", hook=change)
    first = next(timestamp for timestamp, generation, _ in frames if generation == 2)
    assert first / 90000 < changes[0] - 0.25


@pytest.mark.asyncio
async def test_real_receipt_sets_deadline_even_when_last_picture_is_held(monkeypatch):
    await replay(monkeypatch, arrivals(), "1", stall=True)


def test_clock_only_allocates_playout_for_explicit_opt_in(monkeypatch):
    for value in ("0", "yes", "true", "2", "1"):
        monkeypatch.setenv(SWITCH, value)
        timeline = LiveTimeline(video_origin=0, audio_rate=None)
        assert (getattr(timeline, "playout", None) is not None) == (value == "1")


def test_coincident_receipts_do_not_share_processing_budgets_or_cross_epochs():
    playout = LivePlayout()
    playout.video(1, 0, 10, playing=False)
    playout.released(0, 10, 10.1)
    playout.released(3000, 10, 10.2)
    assert playout.hold(0, 10) == pytest.approx(0.1)
    assert playout.hold(3000, 10) == pytest.approx(0.2)
    assert playout.hold(0, 11) == 0
    assert playout.video(2, 0, 15, playing=True) == 15
    assert playout.hold(0, 10) == 0


def test_single_skip_does_not_train_a_delay_and_quiet_delivery_drains_it():
    playout = LivePlayout()
    for i in range(240):
        if i != 48:
            assert playout.video(1, i * 3750, i / 24, playing=True) == i / 24
    assert playout.delay == 0
    for i in range(240, 1500):
        arrival = max(i / 24, 10.4)
        due = playout.video(1, i * 3750, arrival, playing=True)
        assert arrival <= due <= arrival + 0.5
        if i == 470:
            assert playout.delay > 0.3
    assert playout.delay == 0


def test_same_timestamp_parameter_sets_do_not_reset_the_playout_clock():
    playout = LivePlayout()
    for i, receipt in enumerate(arrivals(240)):
        due = playout.video(1, i * 3750, receipt, playing=True)
    assert playout.delay >= 0.4
    assert playout.video(1, 239 * 3750, receipt, playing=True) == due
    assert playout.delay >= 0.4


@pytest.mark.asyncio
async def test_stale_native_read_never_gets_playout_credit(monkeypatch):
    monkeypatch.setenv(SWITCH, "1")
    async with controlled(monkeypatch) as (manager, _, session, clock, sink):
        poll = start_sender(session, clock)
        session.adapter = DeferredAdapter(session.config)
        session.capture_epoch = 1
        session.trace_first_frame = True
        for i, receipt in enumerate(arrivals(240)):
            session.timeline.playout.video(1, i * 3750, 90 + receipt, playing=True)
        # A renewal takes longer than the native freshness window. No part
        # of this time was an intentional hold in the live picture queue.
        session.last_renewal = clock() - 6

        async def renew():
            clock.now += 0.55
            return True

        async def read(*, timeout):
            if session.handle.cursor is not None:
                raise asyncio.CancelledError
            session.handle.buffer.append_video(encoded_picture(), 900000, received_at=clock())
            return poll(0)

        session.handle.renew = renew
        session.handle.read = read
        with pytest.raises(asyncio.CancelledError):
            await manager._send_video(session)
        assert not sink.sent and not session.adapter.epochs
        assert session.source_rejoin_pending
        assert session.metrics.snapshot()["counters"]["stale_input_batches"] == 1


@pytest.mark.asyncio
async def test_over_limit_pause_recovers_without_dumping_a_burst(monkeypatch):
    times = [max(t, 12.6) if t >= 12 else t for t in arrivals()]
    frames, _ = await replay(monkeypatch, times, "1")
    gaps = [b[2] - a[2] for a, b in pairwise(frames[240:])]
    assert 0.1 < max(gaps) < 0.2
    assert min(gaps) >= 0.033
    assert max(gaps[60:]) < 0.050


@pytest.mark.asyncio
async def test_source_restart_after_a_pause_starts_again_without_inheriting_the_hold(monkeypatch):
    times = arrivals(240) + [11 + t for t in arrivals(240)]
    frames, delays = await replay(monkeypatch, times, "1", restart=240)
    assert frames[240][2] == 11
    assert delays[239] > 0.4 and delays[240] == 0 and delays[-1] > 0.4


@pytest.mark.asyncio
async def test_packet_repair_does_not_wait_for_buffer_or_displace_a_new_picture(monkeypatch):
    repaired = []

    async def loss(manager, session, at):
        if repaired or at < 9:
            return
        assert session.playout_delay > 0.4
        sequence, original = next(reversed(session.retransmit.items()))
        # Remove a packet from the virtual receiver and request it again.
        sent = session.socket.sent
        when, lost = sent.pop()
        assert lost == original[1]
        session.repair_queue.enqueue(sequence, original)
        session.repair_worker = asyncio.create_task(manager._repair_video(session))
        async with asyncio.timeout(1):
            while not sent or sent[-1][1] != lost:
                await asyncio.sleep(0)
        assert sent[-1][0] - when < 0.05
        repaired.append(sequence)

    await replay(monkeypatch, arrivals(300), "1", hook=loss)
    assert len(repaired) == 1


@pytest.mark.asyncio
async def test_stopping_while_holding_a_frame_cancels_instead_of_draining(monkeypatch):
    monkeypatch.setenv(SWITCH, "1")
    async with controlled(monkeypatch) as (manager, _, session, clock, sink):
        poll = start_sender(session, clock)
        session.adapter = DeferredAdapter(session.config)
        timeline = arrivals(300)
        hold = asyncio.Event()
        index = 0

        async def read(*, timeout):
            nonlocal index
            if session.playout_delay >= 0.4:
                hold.set()
                await asyncio.Future()
            while index < len(timeline) and 100 + timeline[index] <= clock() + timeout:
                session.handle.buffer.append_video(
                    encoded_picture(), index * 3750, received_at=100 + timeline[index]
                )
                index += 1
            return poll(timeout)

        session.handle.read = read
        session.sender = asyncio.create_task(manager._send_video(session))
        async with asyncio.timeout(2):
            await hold.wait()
            count, at = len(sink.sent), clock()
            await manager.stop(session.boot, session.scope, session.identity)
        assert session.handle.closed and session.sender.done()
        assert len(sink.sent) == count and clock() == at
        assert manager.pending_resources == 0
