"""Convergence of a running view when upstream sender reports arrive late."""

import pytest
from test_live_timeline import Clock, observe, presentation, rtp, sr

from halo_server.media.live_timeline import TimelineError


def late_pair(elapsed):
    return (
        sr("video", round(elapsed * 90000), elapsed, 100 + elapsed),
        sr("audio", round(elapsed * 48000), elapsed, 100 + elapsed),
    )


@pytest.mark.parametrize("stale_ms", [200, 500, 700, -500])
def test_late_pair_slews_video_without_stepping_audio_or_delaying_first_picture(stale_ms):
    clock = Clock()
    timeline = clock.timeline()
    # At source instant zero the first video is already stale. Packets then
    # catch up. At 500 ms the first pair of valid sender reports arrives.
    initial_video = -stale_ms * 90
    observe(timeline, "video", initial_video)
    observe(timeline, "audio")
    assert presentation(timeline, "video", initial_video) == 100
    assert timeline.mode == "receiver_estimated"
    wire, times, errors = [], [], []
    for i in range(1, 276):
        seconds = i / 50
        clock.now = 100 + seconds
        reports = late_pair(0.5) if i >= 25 else ()
        vpts, apts = 1800 * i, 960 * i
        observe(timeline, "video", vpts, clock.now, clocks=reports)
        observe(timeline, "audio", apts, clock.now, clocks=reports)
        video, audio = rtp(timeline, "video", vpts), rtp(timeline, "audio", apts)
        timeline.sent("video", capture_epoch=1, source_pts=vpts)
        timeline.sent("audio", capture_epoch=1, source_pts=apts)
        wire.append((video, audio))
        vtime = presentation(timeline, "video", vpts)
        atime = presentation(timeline, "audio", apts)
        times.append(vtime)
        errors.append((vtime - atime) * 1000)
        instant = timeline.instant()
        vsr = timeline.report("video", capture_epoch=1, instant=instant)
        asr = timeline.report("audio", capture_epoch=1, instant=instant)
        # Recover the alignment a receiver sees from the RTP and RTCP pair.
        phase = (video - vsr.rtp_timestamp) / 90000 - (audio - asr.rtp_timestamp) / 24000
        assert phase == pytest.approx(vtime - atime, abs=1 / 24000)
    print(
        "stale ms",
        stale_ms,
        "errors (ms) at 0, 1, 3, 5 s",
        [round(errors[i], 2) for i in (0, 74, 174, -1)],
    )
    assert errors[0] == pytest.approx(stale_ms)
    assert abs(errors[-1]) < 40
    assert 0 < abs(errors[74]) < abs(stale_ms)
    assert all(0.015 < b - a < 0.025 for a, b in zip(times, times[1:], strict=False))
    assert all(
        vb > va and ab - aa == 480 for (va, aa), (vb, ab) in zip(wire, wire[1:], strict=False)
    )
    assert presentation(timeline, "video", initial_video) == 100
    status = timeline.snapshot()
    assert status["mode"] == "source_sender_report"
    assert status["tracks"]["video"]["correction_us"] == -stale_ms * 1000
    assert status["tracks"]["audio"]["correction_us"] == 0
    clock.now += 1
    observe(timeline, "video", receipt=clock.now, epoch=2)
    assert timeline.snapshot()["tracks"]["video"]["correction_us"] == 0


@pytest.mark.parametrize("stale_ms", [200, 500, 700])
def test_late_pair_sparse_observation_uses_report_receipt_not_worker_wakeup(stale_ms):
    clock = Clock()
    timeline = clock.timeline()
    observe(timeline, "video", -stale_ms * 90)
    observe(timeline, "audio")
    assert presentation(timeline, "video", -stale_ms * 90) == 100
    assert presentation(timeline, "audio", 0) == 100
    # No read between first presentation and three seconds after the SR.
    clock.now = 103.5
    observe(timeline, "video", 315000, clock.now, clocks=late_pair(0.5))
    error = presentation(timeline, "video", 315000) - presentation(timeline, "audio", 168000)
    print("sparse observation stale ms", stale_ms, "residual ms", round(error * 1000, 2))
    assert abs(error) < 0.04


@pytest.mark.parametrize("replays", [808, 254])
def test_repeated_snapshots_count_one_incoherent_report_and_allow_recovery(replays):
    clock = Clock()
    timeline = clock.timeline()
    observe(timeline, "video")
    observe(timeline, "audio", clocks=(sr("audio"),))
    presentation(timeline, "video", 0)
    clock.now = 101
    bad = sr("audio", 38400, 1, clock.now)
    for _ in range(replays):
        observe(timeline, "video", 90000, clock.now, clocks=(bad, sr("video", 90000, 1, clock.now)))
    assert timeline.mode == "receiver_estimated"
    state = timeline.snapshot()["tracks"]["audio"]
    print("repeated snapshots", replays, "incoherent count", state["counters"]["incoherent"])
    assert state["counters"]["incoherent"] == 1
    clock.now = 102
    observe(timeline, "audio", 96000, 102, clocks=late_pair(2))
    assert timeline.mode == "source_sender_report"


def test_one_packet_audio_clock_quantization_does_not_reject_usable_reports():
    clock = Clock()
    timeline = clock.timeline()
    observe(timeline, "video", clocks=(sr("audio"),))
    observe(timeline, "audio")
    presentation(timeline, "video", 0)
    # 16 complete 60 ms audio packets can cover 960 ms at an SR sampled
    # 1.015 s later. The inferred RTP/NTP disagreement is still < one packet.
    clock.now = 101.015
    pair = (sr("video", 91350, 1.015, clock.now), sr("audio", 46080, 1.015, clock.now))
    observe(timeline, "audio", 46080, clock.now, clocks=pair)
    audio = timeline.snapshot()["tracks"]["audio"]
    assert audio["counters"]["incoherent"] == 0
    assert audio["counters"]["accepted"] == 2
    assert timeline.mode == "source_sender_report"


@pytest.mark.asyncio
async def test_view_summary_uses_current_timeline_after_late_audio_report():
    from test_homekit_audio import prepared_audio

    clock = Clock()
    manager, _, identity, _, video, audio = await prepared_audio()
    try:
        session = manager._sessions[identity]
        timeline = session.timeline = clock.timeline()
        observe(timeline, "video", -18000)
        observe(timeline, "audio")
        assert presentation(timeline, "video", -18000) == 100
        clock.now = 100.5
        observe(timeline, "audio", 24000, clock.now, clocks=late_pair(0.5))
        summary = manager._diagnostics(session)
        assert summary["timing_mode"] == summary["timeline"]["mode"] == "source_sender_report"
        assert summary["timeline"]["tracks"]["video"]["target_correction_us"] == -200000
    finally:
        video.close()
        audio.close()
        await manager.close()


def test_two_matching_reports_recover_from_a_bad_first_audio_anchor():
    clock = Clock()
    timeline = clock.timeline()
    observe(timeline, "video", -18000)
    observe(timeline, "audio", clocks=(sr("audio", -9600),))
    assert presentation(timeline, "video", -18000) == 100
    clock.now = 101
    observe(timeline, "video", 90000, 101, clocks=late_pair(1))
    assert timeline.mode == "receiver_estimated"  # One inconsistent follow-up is not enough.
    clock.now = 102
    observe(timeline, "audio", 96000, 102, clocks=late_pair(2))
    assert timeline.mode == "source_sender_report"
    assert (
        abs(presentation(timeline, "video", 540000) - presentation(timeline, "audio", 288000))
        < 0.04
    )


@pytest.mark.parametrize(
    "invalid", ["identity", "reordered", "stale", "epoch", "pair", "implausible"]
)
def test_invalid_late_pair_cannot_move_active_media(invalid):
    clock = Clock()
    timeline = clock.timeline()
    observe(timeline, "video")
    observe(timeline, "audio", clocks=(sr("audio"),))
    assert presentation(timeline, "video", 0) == 100
    clock.now = 101
    video, audio = late_pair(1)
    if invalid == "identity":
        audio.ssrc += 1
    elif invalid == "reordered":
        audio.rtp_timestamp = -10
    elif invalid == "stale":
        audio.received_at = 69
    elif invalid == "epoch":
        audio.capture_epoch = 2
    elif invalid == "pair":
        video.sender_ntp += 3 << 32
    else:
        video.rtp_timestamp += 90000 * 10
    for _ in range(4):
        observe(timeline, "video", 90000, clock.now, clocks=(video, audio))
    assert presentation(timeline, "video", 450000) == 105
    assert timeline.mode == "receiver_estimated"


def test_source_epoch_reset_during_forward_slew_cannot_regress_sent_video():
    clock = Clock()
    timeline = clock.timeline()
    observe(timeline, "video")
    # The first audio packet is stale by 500 ms, putting the two estimated
    # phases apart. Sender reports gradually bring video onto audio's phase.
    observe(timeline, "audio", -24000)
    assert presentation(timeline, "video", 0) == 100
    clock.now = 100.5
    observe(timeline, "video", 45000, clock.now, clocks=late_pair(0.5))
    clock.now = 102
    last = rtp(timeline, "video", 180000)
    timeline.sent("video", capture_epoch=1, source_pts=180000)
    assert presentation(timeline, "video", 180000) == pytest.approx(102.25)
    clock.now += 0.05
    observe(timeline, "video", 0, clock.now, epoch=2)
    observe(timeline, "audio", 0, clock.now, epoch=2)
    assert rtp(timeline, "video", 0, epoch=2) > last
    assert presentation(timeline, "video", 0, epoch=2) == presentation(
        timeline, "audio", 0, epoch=2
    )


@pytest.mark.parametrize("lookahead", [0, 120])
@pytest.mark.parametrize("first", ["video", "audio"])
def test_double_reset_preserves_audio_which_advanced_beyond_last_video(first, lookahead):
    clock = Clock()
    timeline = clock.timeline()
    observe(timeline, "video")
    observe(timeline, "audio")
    assert presentation(timeline, "video", 0) == 100
    # A faulty late report puts video 500 ms ahead of audio.
    clock.now = 100.5
    pair = (sr("video", 45000, 1, clock.now), sr("audio", 24000, 0.5, clock.now))
    observe(timeline, "audio", 24000, clock.now, clocks=pair)
    clock.now = 102
    timeline.sent("video", capture_epoch=1, source_pts=180000)
    timeline.sent("audio", capture_epoch=1, source_pts=96000)
    assert presentation(timeline, "video", 180000) == pytest.approx(102.25)

    clock.now = 102.05
    for kind in ("video", "audio"):
        observe(timeline, kind, 0, clock.now, epoch=2)
        timeline.sent(kind, capture_epoch=2, source_pts=0)
    clock.now = 102.11
    observe(timeline, "audio", 2880, clock.now, epoch=2)
    timeline.sent("audio", capture_epoch=2, source_pts=2880)
    last = rtp(timeline, "audio", 2880, epoch=2)

    clock.now = 102.16
    for kind in (first, "video" if first == "audio" else "audio"):
        observe(timeline, kind, 0, clock.now, epoch=3)
    assert rtp(timeline, "audio", -lookahead, epoch=3) > last
    assert presentation(timeline, "audio", 0, epoch=3) == presentation(
        timeline, "video", 0, epoch=3
    )
    assert rtp(timeline, "audio", 960 - lookahead, epoch=3) == (
        rtp(timeline, "audio", -lookahead, epoch=3) + 480
    )


def test_audio_regression_without_carried_clock_correction_is_still_rejected():
    timeline = Clock().timeline()
    observe(timeline, "audio")
    timeline.sent("audio", capture_epoch=1, source_pts=48000)
    observe(timeline, "audio", epoch=2)
    with pytest.raises(TimelineError, match="output_regressed"):
        rtp(timeline, "audio", 0, epoch=2)
