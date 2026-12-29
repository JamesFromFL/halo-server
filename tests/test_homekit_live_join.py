"""Live joins use current pictures, independently of retained recording history."""

import asyncio
import socket
import time
from dataclasses import replace
from uuid import uuid4

import av
import pytest
from test_homekit_controller import POLICY, Consumer, configured
from test_homekit_live import CONFIG, KEY, SALT, native_crypto, reconstruct
from test_media_buffer import IDR, P_FRAME, PPS, SPS
from test_media_h264 import encode_source

from halo_server.homekit.models import HomeKitOperationError
from halo_server.media.buffer import EncodedMediaBuffer
from halo_server.media.homekit_live import HomeKitLiveManager


def read_live(buffer, cursor=None):
    return buffer.read(after_sequence=cursor, timeout=0, maximum_age=0.5)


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
    from test_homekit_video_recovery import controlled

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
