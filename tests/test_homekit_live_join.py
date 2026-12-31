"""Live joins use current pictures, independently of retained recording history."""

import asyncio
import socket
import time
from dataclasses import replace
from uuid import uuid4

import av
import pytest
from test_homekit_controller import POLICY, Consumer, configured
from test_homekit_live import CONFIG, KEY, SALT, encoded_picture, native_crypto, reconstruct
from test_homekit_video_recovery import controlled
from test_media_buffer import IDR, P_FRAME, PPS, SPS
from test_media_h264 import encode_source

from halo_server.homekit.models import HomeKitOperationError
from halo_server.media.buffer import EncodedMediaBuffer
from halo_server.media.homekit_live import RECOVERY_SECONDS, SOURCE_SECONDS, HomeKitLiveManager
from halo_server.media.live_timeline import LiveTimeline
from halo_server.media.transcode import AccessUnitAdapter


def read_live(buffer, cursor=None):
    return buffer.read(after_sequence=cursor, timeout=0, maximum_age=0.5)


def start_sender(session, clock, *, live_smoothing=True):
    """Use live buffer semantics and advance the test clock instead of sleeping on reads."""
    session.state = "active"
    session.active_started_at = clock()
    session.capture_epoch = None
    session.timeline = LiveTimeline(
        audio_rate=None,
        video_origin=session.output_base,
        clock=clock,
        live_smoothing=live_smoothing,
    )
    session.adapter = AccessUnitAdapter(session.config)
    handle = session.handle
    handle.buffer = EncodedMediaBuffer(clock=clock)

    def poll(timeout):
        clock.now += timeout
        batch = read_live(handle.buffer, handle.cursor)
        if batch.packets:
            handle.cursor = batch.packets[-1].sequence
        return batch

    return poll


@pytest.mark.asyncio
@pytest.mark.parametrize("delay", [0.5, 6, 8, 15, 21])
async def test_cold_sender_waits_for_first_decodable_frame(monkeypatch, delay):
    async with controlled(monkeypatch) as (manager, _, session, clock, sink):
        poll = start_sender(session, clock)
        requests = []

        async def request(*, capture_epoch):
            requests.append(clock())
            return True

        async def read(*, timeout):
            if session.handle.cursor is not None:
                raise asyncio.CancelledError
            if clock() + timeout >= session.active_started_at + delay:
                session.handle.buffer.append_video(
                    encoded_picture(), 0, received_at=clock() + timeout
                )
            return poll(timeout)

        session.handle.read = read
        session.handle.request_keyframe = request
        with pytest.raises(asyncio.CancelledError):
            await manager._send_video(session)
        assert session.trace_first_frame and sink.sent and not session.retired
        assert not session.awaiting_idr and session.recovery_since is None
        assert requests == [session.active_started_at + i / 2 for i in range(int(delay * 2))]


@pytest.mark.asyncio
@pytest.mark.parametrize("source", ["silent", "no_output", "stale_output"])
async def test_cold_sender_has_one_startup_budget_until_first_usable_frame(monkeypatch, source):
    async with controlled(monkeypatch) as (manager, _, session, clock, sink):
        poll = start_sender(session, clock)
        clock.now += 0.1  # Leave less than one polling interval for the final read.
        feed = session.adapter.feed

        async def unusable_output(*args, **kwargs):
            if source == "stale_output":
                outputs = await feed(*args, **kwargs)
                clock.now += 0.6
                return outputs
            return ()

        async def read(*, timeout):
            elapsed = clock() + timeout - session.active_started_at
            if elapsed > SOURCE_SECONDS + 1:
                raise asyncio.CancelledError
            if source == "no_output" or (
                source == "stale_output" and session.handle.cursor is None
            ):
                # Incoming video alone must not keep a viewer open indefinitely.
                session.handle.buffer.append_video(encoded_picture(), round(elapsed * 90000))
            return poll(timeout)

        session.adapter.feed = unusable_output
        session.handle.read = read
        await manager._send_video(session)
        assert session.terminal["error_code"] == (
            "source_timeout" if source == "silent" else "no_keyframe"
        )
        assert session.terminal_at - session.active_started_at == SOURCE_SECONDS
        assert session.recovery_since is None and not sink.sent
        await asyncio.gather(*manager._ending)
        assert session.handle.closed and manager.pending_resources == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("stop", [True, False])
async def test_cold_sender_can_be_stopped_or_expired_during_blocked_read(monkeypatch, stop):
    async with controlled(monkeypatch) as (manager, _, session, clock, sink):
        start_sender(session, clock)
        entered = asyncio.Event()

        async def read(*, timeout):
            entered.set()
            await asyncio.Event().wait()

        session.handle.read = read
        session.sender = asyncio.create_task(manager._send_video(session))
        await asyncio.wait_for(entered.wait(), timeout=1)
        clock.now += SOURCE_SECONDS - 0.1
        await manager.refresh()
        assert not session.retired
        if stop:
            await manager.stop(session.boot, session.scope, session.identity)
            assert session.terminal["reason"] == "stop_request"
        else:
            clock.now = session.active_started_at + SOURCE_SECONDS
            await manager.refresh()
            assert session.terminal["error_code"] == "source_timeout"
            await asyncio.gather(*manager._ending)
        assert session.sender.cancelled() and not sink.sent
        assert session.handle.closed and manager.pending_resources == 0


@pytest.mark.asyncio
async def test_copy_cadence_transition_requests_idr_before_next_read(monkeypatch):
    async with controlled(monkeypatch) as (manager, _, session, clock, sink):
        poll = start_sender(session, clock)
        source = encode_source(frames=12, force=(11,))
        requests = []
        first_picture = []
        index = 0

        async def request(*, capture_epoch):
            requests.append((index, clock()))
            return True

        async def read(*, timeout):
            nonlocal index
            if index == len(source):
                raise asyncio.CancelledError
            if index == 1:
                first_picture.append(clock())
            # At picture 10, two samples fall in the same nominal phase.
            # Picture 11 is the early IDR returned in response.
            payload, stamp = source[index]
            session.handle.buffer.append_video(payload, stamp - (4000 if index == 10 else 0))
            index += 1
            return poll(1 / 15)

        session.handle.read = read
        session.handle.request_keyframe = request
        with pytest.raises(asyncio.CancelledError):
            await manager._send_video(session)
        assert sink.sent and first_picture
        assert requests[-1][0] == 11 and requests[-1][1] - first_picture[0] < 1
        assert session.adapter.mode == "adapt" and not session.awaiting_idr
        assert session.recovery_since is None


@pytest.mark.asyncio
async def test_stale_backlog_after_first_picture_still_enters_bounded_recovery(monkeypatch):
    async with controlled(monkeypatch) as (manager, _, session, clock, sink):
        poll = start_sender(session, clock)
        buffer = session.handle.buffer
        buffer.append_video(encoded_picture(), 0)

        async def read(*, timeout):
            if session.handle.cursor is not None and session.recovery_since is None:
                buffer.append_video(P_FRAME, 6000)
                clock.now += 0.6  # The next dependent picture aged out before the next read.
            return poll(timeout)

        session.handle.read = read
        await manager._send_video(session)
        assert session.trace_first_frame and sink.sent
        assert session.terminal["error_code"] == "no_keyframe"
        assert session.terminal_at - session.recovery_since == pytest.approx(RECOVERY_SECONDS)
        await asyncio.gather(*manager._ending)
        assert session.handle.closed and manager.pending_resources == 0


def test_live_join_selects_newest_fresh_idr_without_consuming_recording_history():
    buffer = EncodedMediaBuffer(clock=lambda: 100.0)
    old = buffer.append_video(SPS + PPS + IDR, 0, received_at=88.0)
    buffer.append_video(P_FRAME, 90000, received_at=89.0)
    fresh = buffer.append_video(IDR, 1071000, received_at=99.9)
    delta = buffer.append_video(P_FRAME, 1080000, received_at=100.0)
    live = read_live(buffer)
    assert [p.sequence for p in live.packets] == [fresh.sequence, delta.sequence]
    assert live.packets[0].payload == SPS + PPS + IDR
    assert live.packets[0].received_at == fresh.received_at
    assert live.packets[0].rtp_timestamp == fresh.rtp_timestamp
    assert buffer.read(after_sequence=None, timeout=0).packets[0] == old
    assert buffer.snapshot().packets[0] == old


def test_live_continues_fresh_deltas_without_requiring_idr_in_every_batch():
    now = 100.0
    buffer = EncodedMediaBuffer(clock=lambda: now)
    first = buffer.append_video(SPS + PPS + IDR, 0, received_at=now)
    assert read_live(buffer).packets[0] == first
    now += 1.0
    delta = buffer.append_video(P_FRAME, 90000, received_at=now)
    result = read_live(buffer, first.sequence)
    assert result.packets == (delta,) and not result.resynchronized


def test_live_drops_stale_backlog_and_waits_only_for_a_fresh_decodable_boundary():
    now = 100.0
    buffer = EncodedMediaBuffer(clock=lambda: now)
    first = buffer.append_video(SPS + PPS + IDR, 0, received_at=98.0)
    buffer.append_video(P_FRAME, 9000, received_at=98.1)
    buffer.append_video(P_FRAME, 180000, received_at=100.0)
    for cursor in (None, first.sequence):
        result = read_live(buffer, cursor)
        assert result.packets == () and result.resynchronized
    fresh = buffer.append_video(IDR, 186000, received_at=100.0)
    result = read_live(buffer, first.sequence)
    assert [p.sequence for p in result.packets] == [fresh.sequence]
    assert result.resynchronized
    assert result.packets[0].payload == SPS + PPS + IDR


def test_fresh_rejoin_cannot_reuse_previous_epoch_parameter_sets():
    buffer = EncodedMediaBuffer(clock=lambda: 100.0)
    first = buffer.append_video(SPS + PPS + IDR, 0, received_at=100.0)
    buffer.clear()
    buffer.append_video(IDR, 6000, received_at=100.0)
    assert read_live(buffer, first.sequence).packets == ()
    fresh = buffer.append_video(SPS + PPS + IDR, 12000, received_at=100.0)
    result = read_live(buffer, first.sequence)
    assert result.capture_epoch == first.capture_epoch + 1
    assert result.packets == (fresh,) and result.resynchronized


@pytest.mark.asyncio
async def test_native_live_reader_joins_warm_history_then_continues_and_fences_revocation():
    controller, backend, boot, (scope,) = await configured()
    handle = await controller.open_live(boot, scope)
    buffer = EncodedMediaBuffer(clock=lambda: 100.0)
    backend.resources[0].buffer = buffer
    old = buffer.append_video(SPS + PPS + IDR, 0, received_at=88.0)
    fresh = buffer.append_video(IDR, 1080000, received_at=100.0)
    try:
        batch = await handle.read(timeout=0)
        assert [p.sequence for p in batch.packets] == [fresh.sequence]
        delta = buffer.append_video(P_FRAME, 1086000, received_at=100.0)
        assert (await handle.read(timeout=0)).packets == (delta,)
        assert buffer.read(after_sequence=None, timeout=0).packets[0] == old
        await controller.update_policy(boot, scope, replace(POLICY, streaming=False))
        with pytest.raises(HomeKitOperationError):
            await handle.read(timeout=0)
        with pytest.raises(HomeKitOperationError):
            handle.reset_video_reader()
    finally:
        await controller.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("adapt", [False, True])
async def test_warm_native_source_delivers_first_frame_and_continues_over_real_srtp(adapt):
    """Actual controller, buffer, adapter/codec, packetizer and loopback receiver."""
    source = encode_source(frames=3)
    controller, backend, boot, (scope,) = await configured()
    resource = Consumer()
    resource.buffer = EncodedMediaBuffer()
    backend.resources.append(resource)

    async def acquire(_scope, *, admission):
        assert admission()
        return resource

    backend.acquire_live = acquire
    manager = HomeKitLiveManager(controller)
    receiver = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    receiver.bind(("127.0.0.1", 0))
    receiver.setblocking(False)
    identity = str(uuid4())
    prepared = await manager.prepare(
        boot,
        scope,
        identity,
        source_address="127.0.0.1",
        target_address="127.0.0.1",
        address_version="ipv4",
        target_port=receiver.getsockname()[1],
        key=KEY,
        salt=SALT,
    )
    crypto = native_crypto(prepared.ssrc)
    decoder = av.CodecContext.create("h264", "r")
    config = replace(CONFIG, width=160, height=120) if adapt else CONFIG

    async def picture():
        packets = []
        async with asyncio.timeout(3):
            while True:
                protected = await asyncio.get_running_loop().sock_recv(receiver, 2048)
                # Timer reports can share this socket with video.
                if 192 <= protected[1] <= 223:
                    continue
                plain = crypto.unprotect(protected)
                packets.append(plain)
                if plain[1] & 0x80:
                    break
        payload = b"".join(b"\0\0\0\1" + nal for nal in reconstruct(packets))
        decoded = decoder.decode(av.Packet(payload))
        assert len(decoded) == 1
        assert (decoded[0].width, decoded[0].height) == (config.width, config.height)

    try:
        now = time.monotonic()
        old = resource.buffer.append_video(source[0][0], 0, received_at=now - 11.5)
        for i in range(1, 12):
            resource.buffer.append_video(source[0][0], i * 90000, received_at=now - 11.5 + i)
        resource.buffer.append_video(source[0][0], 1080000, received_at=now)
        await manager.start(boot, scope, identity, config)
        await picture()
        session = manager._sessions[identity]
        assert session.trace_first_frame
        assert session.adapter.mode == ("adapt" if adapt else "copy")
        for payload, timestamp in source[1:]:
            resource.buffer.append_video(payload, 1080000 + timestamp)
            await picture()
        metrics = session.metrics.snapshot()["counters"]
        assert metrics["adapter_feeds"] == 3
        assert metrics["sent_access_units"] == 3
        assert metrics["stale_input_batches"] == metrics["stale_output_units"] == 0
        retained = resource.buffer.read(after_sequence=None, timeout=0).packets[0]
        assert retained.received_at < now - 4
        assert retained.sequence >= old.sequence
    finally:
        await manager.close()
        await controller.close()
        receiver.close()


@pytest.mark.asyncio
async def test_slow_conversion_skips_expired_batch_and_requests_source_idr_in_adapt(monkeypatch):
    from test_homekit_video_origin import Adapter, origin

    from halo_server.media.buffer import BufferRead

    async with controlled(monkeypatch) as (manager, _, session, clock, sink):
        buffer = EncodedMediaBuffer(clock=clock)
        payload = encode_source(frames=1)[0][0]
        first = buffer.append_video(payload, 0)
        expired_delta = buffer.append_video(P_FRAME, 6000)
        resets, requests = [], []
        session.handle.reset_video_reader = lambda: resets.append(True)

        async def request(*, capture_epoch):
            requests.append(capture_epoch)
            return True

        session.handle.request_keyframe = request

        def slow(_adapter):
            clock.now += 0.6
            return (origin(100.0, payload=payload),)

        session.adapter = Adapter(
            [slow, lambda _: (origin(clock(), payload=payload, timestamp=18000),)]
        )
        session.adapter.mode = "adapt"
        reads = 0

        async def read(**_kwargs):
            nonlocal reads
            reads += 1
            if reads == 1:
                packets = (first, expired_delta)
            elif reads == 2:
                packets = (buffer.append_video(P_FRAME, 12000),)
            elif reads == 3:
                packets = (buffer.append_video(payload, 18000),)
            else:
                raise asyncio.CancelledError
            return BufferRead(packets, False, buffer.capture_epoch)

        session.handle.read = read
        with pytest.raises(asyncio.CancelledError):
            await manager._send_video(session)
        counters = session.metrics.snapshot()["counters"]
        assert [value[0] for value in session.adapter.inputs] == [0, 18000]
        assert resets == [True] and requests == [buffer.capture_epoch]
        assert counters["stale_input_batches"] == counters["stale_output_units"] == 1
        assert counters["sent_access_units"] == 1 and sink.sent
        assert not session.source_rejoin_pending and not session.awaiting_idr
        assert not session.retired
