"""Live decoder recovery over loopback with a synthetic H.264 source."""

import asyncio
import struct
from dataclasses import replace
from types import SimpleNamespace

import av
import pytest
from aiortc.rtp import RtcpByePacket, RtcpPsfbPacket, RtcpReceiverInfo, RtcpRrPacket
from test_homekit_live import CONFIG, native_crypto, prepared, reconstruct
from test_homekit_video_repairs import feedback_owner, until
from test_media_h264 import encode_source

from halo_server.media.h264 import annexb
from halo_server.media.homekit_live import _KeyframeFeedback
from halo_server.media.rtp import RtpError, parse_feedback


def fir(target, sequence, *, sender=500):
    entry = struct.pack("!IB3x", target, sequence)
    return bytes(RtcpPsfbPacket(fmt=4, ssrc=sender, media_ssrc=0, fci=entry))


def pli(target):
    return bytes(RtcpPsfbPacket(fmt=1, ssrc=500, media_ssrc=target))


def report(target, highest, lost):
    block = RtcpReceiverInfo(target, 0, lost, highest, 0, 0, 0)
    return bytes(RtcpRrPacket(500, [block]))


def test_fir_uses_target_in_fci_and_preserves_sequence_in_compound_feedback():
    # RFC 5104 §4.3.1 uses a zero common media SSRC and eight bytes per target.
    entries = struct.pack("!IB3xIB3s", 9, 255, 10, 0, b"xyz")
    packet = bytes(RtcpPsfbPacket(fmt=4, ssrc=500, media_ssrc=0, fci=entries))
    feedback = parse_feedback(packet + pli(10) + fir(10, 1, sender=501), 10)
    assert feedback.pli and feedback.fir == ((500, 0), (501, 1))
    assert parse_feedback(packet, 9).fir == ((500, 255),)
    assert not parse_feedback(packet, 11).fir


@pytest.mark.parametrize("fci", [b"", bytes(4), bytes(12)])
def test_fir_requires_complete_entries(fci):
    with pytest.raises(RtpError, match="FIR"):
        parse_feedback(bytes(RtcpPsfbPacket(fmt=4, ssrc=500, media_ssrc=0, fci=fci)), 9)


@pytest.mark.asyncio
async def test_fir_requires_authenticated_target_and_limits_a_burst():
    async with feedback_owner() as (manager, _, session, video, receiver, peer):
        requests = []
        session.adapter.request_keyframe = lambda: requests.append(manager._clock())
        target = ("127.0.0.1", video.port)
        receiver.sendto(fir(video.ssrc, 254), target)  # Unauthenticated.
        receiver.sendto(peer.protect_rtcp(fir(video.ssrc ^ 1, 254)), target)
        await until(lambda: session.metrics.snapshot()["counters"]["feedback_datagrams"] == 2)
        assert not requests
        for seq in (255, 255, 254, 0, 0, 255):
            receiver.sendto(peer.protect_rtcp(fir(video.ssrc, seq)), target)
        await until(lambda: len(requests) == 2)
        assert requests[1] - requests[0] >= 0.49
        counts = session.metrics.snapshot()["counters"]
        assert counts["fir_requests"] == 6 and counts["fir_applied"] == 2
        assert not counts["pli_applied"]


def test_duplicate_and_stale_fir_remain_suppressed_after_the_rate_window():
    recovery = _KeyframeFeedback()
    requests = []
    session = SimpleNamespace(adapter=SimpleNamespace(request_keyframe=lambda: requests.append(t)))
    for t, (sender, seq) in enumerate([(500, 255), (500, 255), (501, 255), (500, 0), (500, 255)]):
        recovery.observe(parse_feedback(fir(9, seq, sender=sender), 9))
        assert recovery.dispatch(session, t) is None
    assert requests == [0, 2, 3]


@pytest.mark.asyncio
async def test_repeat_pli_is_deferred_once_without_further_feedback_and_stop_fences_it():
    async with feedback_owner() as (manager, _, session, video, receiver, peer):
        requests = []
        session.adapter.mode = "copy"
        session.adapter.request_keyframe = lambda: requests.append(manager._clock())
        target = ("127.0.0.1", video.port)
        for _ in range(6):
            receiver.sendto(peer.protect_rtcp(pli(video.ssrc)), target)
        await until(lambda: session.metrics.snapshot()["counters"]["pli_requests"] == 6)
        assert len(requests) == 1 and session.upstream_keyframe_pending
        session.upstream_keyframe_pending = False
        await until(lambda: len(requests) == 2)
        assert requests[1] - requests[0] >= 0.49 and session.upstream_keyframe_pending
        receiver.sendto(peer.protect_rtcp(pli(video.ssrc)), target)
        receiver.sendto(peer.protect_rtcp(bytes(RtcpByePacket([500]))), target)
        await until(lambda: session.retired and session.receiver.done())
        assert len(requests) == 2


@pytest.mark.asyncio
async def test_loss_recovery_ignores_duplicate_and_reordered_reports_and_shares_pli_limit():
    async with feedback_owner() as (manager, _, session, video, receiver, peer):
        requests = []
        session.adapter.mode = "adapt"
        session.adapter.request_keyframe = lambda: requests.append(manager._clock())
        target = ("127.0.0.1", video.port)
        prefix = report(video.ssrc, 0xFFFFFFFE, 1) + pli(video.ssrc) + fir(video.ssrc, 1)
        receiver.sendto(peer.protect_rtcp(prefix), target)
        await until(lambda: len(requests) == 1)
        # One unchanged loss, a stale higher count, a near-duplicate and a
        # late repair. Only the fresh increase after wrap warrants another IDR.
        for highest, lost in [(0xFFFFFFFF, 1), (1, 1), (0xFFFFFFFE, 2), (1, 1), (2, 0)]:
            receiver.sendto(peer.protect_rtcp(report(video.ssrc, highest, lost)), target)
        await until(lambda: session.metrics.snapshot()["counters"]["receiver_reports"] == 6)
        await asyncio.sleep(0.52)
        assert len(requests) == 1
        receiver.sendto(peer.protect_rtcp(report(video.ssrc, 3, 1)), target)
        await until(lambda: len(requests) == 2)
        assert not session.upstream_keyframe_pending


@pytest.mark.asyncio
@pytest.mark.parametrize("first_loss", [0, 1])
async def test_opening_receiver_placeholder_cannot_request_or_mask_recovery(first_loss):
    async with feedback_owner() as (manager, _, session, video, receiver, peer):
        requests = []
        session.adapter.request_keyframe = lambda: requests.append(manager._clock())
        target = ("127.0.0.1", video.port)

        def counts():
            return session.metrics.snapshot()["counters"]

        # Home can repeat the empty report while waiting for the first IDR.
        for _ in range(3):
            receiver.sendto(peer.protect_rtcp(report(video.ssrc, 0, 1)), target)
        await until(lambda: counts()["receiver_reports"] == 3)
        assert counts()["loss_refreshes"] == 0 and not requests
        # The first real sequence can report the same loss count. It must
        # still trigger recovery immediately when the PLI was also lost.
        receiver.sendto(peer.protect_rtcp(report(video.ssrc, 503, first_loss)), target)
        await until(lambda: counts()["receiver_reports"] == 4)
        assert counts()["loss_refreshes"] == len(requests) == first_loss


def test_extended_sequence_wrap_to_zero_remains_loss_evidence():
    recovery = _KeyframeFeedback()
    recovery.observe(parse_feedback(report(9, 0xFFFFFFFF, 0), 9))
    recovery.observe(parse_feedback(report(9, 0, 1), 9))
    assert recovery.pending == {"loss_refreshes"}


@pytest.mark.asyncio
async def test_missing_pli_then_lost_recovery_idr_is_recovered_from_next_receiver_report():
    # Source has only one IDR. Different source geometry exercises the real
    # live transcoder, packetizer and receiver with no upstream recovery.
    source = encode_source(width=640, height=480, frames=6, gop=50)
    manager, controller, identity, video, receiver = await prepared()
    incoming, peer = native_crypto(video.ssrc), native_crypto(500)
    target = ("127.0.0.1", video.port)

    async def picture(index, *, drop=False):
        controller.handle.buffer.append_video(*source[index])
        packets = []
        async with asyncio.timeout(3):
            while True:
                packet = await asyncio.get_running_loop().sock_recv(receiver, 2048)
                if packet[1] == 200:
                    continue
                if drop and not packets:
                    packets.append(None)  # Lose this packet before decoding it.
                else:
                    packets.append(incoming.unprotect(packet))
                if packet[1] & 0x80:
                    return packets

    try:
        await manager.start(
            controller.boot, controller.scope, identity, replace(CONFIG, rtcp_interval=5)
        )
        session = manager._sessions[identity]
        opening = await picture(0)
        assert session.adapter.mode == "adapt"
        assert 5 in {nal[0] & 31 for nal in reconstruct(opening)}
        await picture(1, drop=True)
        delta = await picture(2)
        assert 5 not in {nal[0] & 31 for nal in reconstruct(delta)}
        # Drop the PLI itself. The unsigned report sequence still advances
        # through a missing packet, enabling recovery from the first RR.
        peer.protect_rtcp(pli(video.ssrc))
        seq = struct.unpack_from("!H", delta[-1], 2)[0]
        receiver.sendto(peer.protect_rtcp(report(video.ssrc, seq, 1)), target)
        await until(lambda: session.metrics.snapshot()["counters"]["loss_refreshes"] == 1)
        broken = await picture(3, drop=True)
        assert len(broken) > 1 and broken[0] is None
        delta = await picture(4)
        assert 5 not in {nal[0] & 31 for nal in reconstruct(delta)}
        next_seq = struct.unpack_from("!H", delta[-1], 2)[0]
        highest = seq + ((next_seq - seq) & 0xFFFF)
        receiver.sendto(peer.protect_rtcp(report(video.ssrc, highest, 2)), target)
        await until(lambda: session.metrics.snapshot()["counters"]["loss_refreshes"] == 2)
        recovered = reconstruct(await picture(5))
        assert {5, 7, 8} <= {nal[0] & 31 for nal in recovered}
        decoder = av.CodecContext.create("h264", "r")
        decoder.thread_count = 1
        (frame,) = decoder.decode(av.Packet(annexb(recovered)))
        assert (
            frame.key_frame and not frame.is_corrupt and (frame.width, frame.height) == (320, 240)
        )
        assert session.metrics.snapshot()["counters"]["sent_keyframes"] == 3
        assert not session.upstream_keyframe_pending
    finally:
        receiver.close()
        await manager.close()
