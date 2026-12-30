"""Live-only, bounded timing observations on one monotonic clock."""

import json
from dataclasses import replace
from types import SimpleNamespace

import pytest
from test_homekit_live import CONFIG, DeferredAdapter, prepared
from test_homekit_video_recovery import controlled, output
from test_media_buffer_native import encode_source
from test_media_ingress_diagnostics import session_fixture
from test_video_jitter import packet

from halo_server.media import aiortc_compat as rtc
from halo_server.media import ring_media
from halo_server.media.live_pauses import LivePauses
from halo_server.media.receiver_metrics import ReceiverPipeline
from halo_server.media.video_jitter import H264JitterBuffer


def test_packet_span_follows_actual_arrivals_even_if_marker_was_early():
    now = [0.0]
    jitter = H264JitterBuffer(clock=lambda: now[0])
    jitter.add(packet(1, 100, b"\x7c\x85\x80a", marker=False))
    now[0] = 0.015
    jitter.add(packet(3, 100, b"\x7c\x45c"))
    now[0] = 0.030
    assert jitter.add(packet(2, 100, b"\x7c\x05b", marker=False))[1] is not None
    assert jitter.last_packet_span == pytest.approx(0.030)
    # A missing marker must not charge the next picture's arrival to this one.
    jitter.add(packet(4, 200, b"\x61\x80p", marker=False))
    now[0] = 0.090
    assert jitter.add(packet(5, 300, b"\x61\x80p"))[1].timestamp == 200
    assert jitter.last_packet_span == 0


def test_receiver_evidence_reaches_only_attached_view(monkeypatch):
    session, _, _, callbacks = session_fixture()
    try:
        now = [42.0]
        monkeypatch.setattr(ring_media.time, "monotonic", lambda: now[0])
        pauses = LivePauses(42)
        remove = session.observe_live(pauses)
        receiver = SimpleNamespace()
        setattr(receiver, rtc.JITTER, SimpleNamespace(last_packet_span=0.012))
        video = ring_media._encoded_source_callback(
            receiver, "video", callbacks["on_encoded_video"], None, callbacks["on_encoded_ingress"]
        )
        pipeline = ReceiverPipeline(
            None, None, clock=lambda: now[0], on_audio_gap=callbacks["on_audio_gap"]
        )
        idr, delta = encode_source(count=2)
        assert video(idr, 0)
        pipeline._entry("audio")
        now[0] += 0.325
        pipeline._entry("audio")
        now[0] += 0.075
        assert video(idr, 36000)
        now[0] += 0.040
        assert video(delta, 39600)
        info = dict(
            state="observed",
            observations=1,
            invalid_messages=0,
            oversized_messages=0,
            age_ms=1,
            transcoding=True,
            reason="codec_mismatch",
            extra="redact",
        )
        callbacks["on_receiver_stats"]({"stream_info": info}, 0, 0)
        joiner = LivePauses(42)
        unsubscribe = session.observe_live(joiner)
        assert joiner.snapshot()["transcoding"] is True
        assert joiner.snapshot()["sizes"]["rows"] == [[0, 320, 240]]
        remove()
        before = pauses.snapshot()
        now[0] += 1
        pipeline._entry("audio")
        session._clock.value += 1.44
        assert video(encode_source(width=640, height=360, count=1)[0], 129600)
        assert joiner.snapshot()["sizes"]["rows"][-1] == [1440000, 640, 360]
        assert joiner.snapshot()["video"]["rows"] == []
        unsubscribe()
        assert pauses.snapshot() == before
        assert before["video"]["rows"] == [[2, 400000, 400000, True, True, False, len(idr), 12000]]
        assert before["audio"]["rows"] == [[325000, 325000]]
        assert before["sizes"]["rows"] == [[0, 320, 240]]
        assert before["transcoding"] is before["codec_mismatch"] is True
        assert "redact" not in json.dumps(before)
    finally:
        session.stop_all()


def test_picture_phase_source_reset_unknown_flags_and_overflow():
    pauses = LivePauses(10)
    pauses.picture(10, True, 1000, None)
    pauses.picture(10.2, False, 100, None)
    pauses.picture(10.4, True, 900, 0)
    pauses.reset()
    pauses.picture(15, True, 901, 0)
    pauses.size(15, 960, 960)
    pauses.size(16, 960, 960)
    pauses.size(17, 480, 480)
    snap = pauses.snapshot()
    assert snap["video"]["rows"] == [
        [2, 200000, 200000, True, False, True, 100, None],
        [3, 400000, 200000, False, True, None, 900, 0],
    ]
    assert snap["sizes"]["rows"] == [[5000000, 960, 960], [7000000, 480, 480]]
    assert snap["transcoding"] is snap["codec_mismatch"] is None
    for index in range(1000):
        t = 20 + index
        pauses.picture(t, index % 48 == 0, 10, 0)
        pauses.audio_gap(t - 0.4, t)
        pauses.size(t, 320 if index % 2 else 640, 240)
        pauses.request(t + 0.001, index, CONFIG, replace(CONFIG, max_bit_rate=250))
    full = pauses.snapshot()
    for key, total in (("video", 1002), ("audio", 1000), ("sizes", 1002), ("requests", 1000)):
        table = full[key]
        assert table["dropped"] > 0 and len(table["rows"]) + table["dropped"] == total
        assert all(len(row) == len(table["columns"]) for row in table["rows"])
    assert full["requests"]["rows"][-1][-3:] == [1000, None, None]
    assert pauses.totals() == (1002, 1000, 1000)
    assert len(json.dumps(full)) < 30000
    assert len(snap["video"]["rows"]) == 2


@pytest.mark.asyncio
async def test_request_ages_use_completed_wire_pictures_and_active_view_clock(monkeypatch):
    async with controlled(monkeypatch) as (manager, _, session, clock, sink):
        session.state = "active"
        session.active_started_at = clock()
        session.pauses = LivePauses(clock())
        session.adapter = DeferredAdapter(CONFIG)
        session.pauses.picture(100, True, 1000, 0.001)
        assert await manager._access_unit(session, output(), session.capture_epoch, received_at=100)
        clock.now = 100.300
        session.pauses.picture(clock(), False, 300, 0.002)
        clock.now = 100.350
        first = len(sink.sent)
        assert await manager._access_unit(
            session, output(timestamp=31500), session.capture_epoch, received_at=100.300
        )
        clock.now = 100.400
        args = (session.boot, session.scope, session.identity)
        await manager.reconfigure(*args, replace(CONFIG, width=640, height=360, max_bit_rate=132))
        await manager.reconfigure(*args, replace(session.config, mtu=1000))
        await manager.stop(*args)
        result = manager.diagnostics()["recent"][0]["pauses"]
        age = round((100.400 - sink.sent[first][0]) * 1000000)
        assert result["requests"]["rows"] == [
            [1, 400000, 320, 240, 300, 640, 360, 132, 100000, age, age]
        ]


@pytest.mark.asyncio
async def test_active_subscription_is_detached_before_delayed_cleanup(caplog):
    caplog.set_level("INFO", logger="halo_server.media.homekit_live")
    source, _, _, _ = session_fixture()
    adapter = DeferredAdapter(CONFIG)
    manager, controller, identity, _, receiver = await prepared(adapter_factory=lambda _: adapter)
    args = (controller.boot, controller.scope, identity)
    controller.handle.observe_live = source.observe_live
    try:
        await manager.start(*args, CONFIG)
        (view,) = source._live_observers
        view.picture(view._started, True, 1200, None)
        await manager.stop(*args, wait=False)
        assert not source._live_observers
        await manager.close()
        assert manager.diagnostics()["recent"][0]["pauses"]["pictures"] == 1
        lines = [line for line in caplog.messages if "HomeKit live terminal" in line]
        assert len(lines) == 1
        assert "source_video_gaps=0 source_audio_gaps=0 quality_requests=0" in lines[0]
    finally:
        source.stop_all()
        receiver.close()
        await manager.close()
