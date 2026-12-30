"""Exercise the source's startup PLIs with a fake peer and real RTCP sender."""

import asyncio
import threading

import pytest
from test_media_buffer_native import encode_source
from test_ring_media import _progress_receiver
from test_source_keyframes import receiver
from test_video_jitter import packet

from halo_server.media import keyframes, ring_media
from halo_server.media.h264 import annexb, split_annexb
from halo_server.media.video_jitter import H264JitterBuffer


@pytest.mark.parametrize(
    "scenario, expected",
    [
        ("already_ready", 0),
        ("arrives_while_queued", 0),
        ("first_reply", 1),
        ("restart", 1),
        ("second_reply", 2),
        ("lost", 3),
        ("incomplete", 3),
        ("missing_sps", 3),
        ("missing_pps", 3),
        ("rejected", 3),
        ("separate_headers", 1),
    ],
)
async def test_startup_pli_stops_only_at_accepted_idr(monkeypatch, scenario, expected):
    idr, delta = encode_source(count=2)
    nals = split_annexb(idr)
    initial = None
    if scenario in ("already_ready", "rejected"):
        initial = idr
    elif scenario in ("missing_sps", "missing_pps"):
        omitted = 7 if scenario == "missing_sps" else 8
        initial = annexb(nal for nal in nals if nal[0] & 31 != omitted)
    elif scenario == "separate_headers":
        initial = annexb(nal for nal in nals if nal[0] & 31 in {7, 8})
    elif scenario == "incomplete":
        # Headers arrive but the middle FU-A fragment never does.
        initial = annexb(nal for nal in nals if nal[0] & 31 in {7, 8})
        jitter = H264JitterBuffer()
        assert jitter.add(packet(1, 100, b"\x7c\x85\x80a", marker=False))[1] is None
        assert jitter.add(packet(3, 100, b"\x7c\x45c"))[1] is None

    stream, peer, device, callbacks = _progress_receiver(monkeypatch, payload=initial)
    stream._first_video_timeout = stream._video_stall_timeout = 2
    stream._on_encoded_video = lambda data, _ts: (
        not (data == initial and scenario in ("rejected", "separate_headers"))
    )
    stop = threading.Event()
    sent, startup_counts, recovery = [], [], []
    stream._on_keyframe_requester = recovery.append
    original_add = peer.addTransceiver

    async def send(raw):
        sent.append(raw)
        if startup_counts:  # A later loss-recovery PLI.
            return
        if (
            scenario == "first_reply"
            or (scenario == "second_reply" and len(sent) == 2)
            or (scenario == "restart" and len(recovery) == 1)
        ):
            callbacks["video"](idr, 100)
        elif scenario == "separate_headers":
            callbacks["video"](annexb(nal for nal in nals if nal[0] & 31 == 5), 100)
        elif scenario == "rejected":
            callbacks["video"](delta, 100)

    def add(kind, **kwargs):
        transceiver = original_add(kind, **kwargs)
        if kind == "video":
            transceiver.receiver = receiver(send)
        return transceiver

    startup = ring_media.request_startup_keyframes

    async def run_startup(*args, **kwargs):
        await startup(*args, **kwargs)
        startup_counts.append(len(sent))
        await asyncio.wrap_future(recovery[-1](lambda: True))
        stop.set()

    if scenario == "arrives_while_queued":
        # Race an admitted request just before its source-owned task sends.
        original_send = keyframes.SourceKeyframes._send

        async def queued_send(owner, admission):
            if not startup_counts:
                callbacks["video"](idr, 100)
            return await original_send(owner, admission)

        monkeypatch.setattr(keyframes.SourceKeyframes, "_send", queued_send)

    monkeypatch.setattr(peer, "addTransceiver", add)
    monkeypatch.setattr(ring_media, "request_startup_keyframes", run_startup)
    monkeypatch.setattr(keyframes, "KEYFRAME_COOLDOWN_SECONDS", 0)
    monkeypatch.setattr(ring_media, "STARTUP_KEYFRAME_INTERVAL_SECONDS", 0)
    monkeypatch.setattr(ring_media, "STARTUP_KEYFRAME_POLL_SECONDS", 0)

    await asyncio.wait_for(stream.receive(stop), 3)
    assert startup_counts == [expected]
    assert len(sent) == expected + 1
    assert len(device.closed_sessions) == 1
    if scenario == "restart":
        # A fresh attempt must not inherit the IDR from the first one.
        sent.clear()
        startup_counts.clear()
        stop = threading.Event()
        await asyncio.wait_for(stream.receive(stop), 3)
        assert startup_counts == [3]
        assert len(sent) == 4
        assert len(device.closed_sessions) == 2
