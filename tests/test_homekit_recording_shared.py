"""Shared source admission and real RTP reordering through native fMP4 drain."""

import asyncio
import math
from dataclasses import replace
from io import BytesIO
from uuid import uuid4

import av
import numpy as np
import pytest
from test_homekit_audio_codec import source_audio
from test_homekit_bulk_cancel import until
from test_homekit_recording_codec import inspect_recording, native_video, parameter_sets
from test_opus_release import packet, receiver
from test_recording_capture import POLICY, setup

from halo_server.media.buffer import EncodedPacket, MediaStreamKind
from halo_server.media.h264 import VideoConfiguration
from halo_server.media.homekit_recording import HomeKitRecordingManager
from halo_server.media.recording import RecordingAudioConfiguration, RecordingConfiguration


def configuration(audio=True):
    return RecordingConfiguration(
        VideoConfiguration(320, 240, 15, "high", "4.0", 2000),
        RecordingAudioConfiguration(24000) if audio else None,
    )


def append_video(source, video, start, indices):
    for index in indices:
        payload, stamp = video[index]
        source.video.append(
            EncodedPacket(
                index + 1,
                MediaStreamKind.VIDEO,
                payload,
                stamp,
                start + index / 15,
                capture_epoch=1,
            )
        )


async def check_drain(stream, *, frames, audio_ms):
    stream.finish()
    output = [p async for p in stream]
    assert stream.fragment_final and output[-1].kind == "fragment"
    _, counts = inspect_recording(
        output, audio=bool(audio_ms), expected_width=320, expected_height=240
    )
    assert counts["video"] == frames
    if audio_ms:
        with av.open(BytesIO(b"".join(p.payload for p in output))) as movie:
            packets = [packet for packet in movie.demux(audio=0) if packet.size]
            start = packets[0].pts + 1024  # AAC encoder priming.
            end = packets[-1].pts + packets[-1].duration
            assert end - start == audio_ms * 24
            decoded = [frame for packet in packets for frame in packet.decode()]
            # Later starts can expose priming. Check the real sample interval.
            samples = np.concatenate([frame.to_ndarray()[0] for frame in decoded])
            signal = samples[start - decoded[0].pts : end - decoded[0].pts]
        assert len(signal) == audio_ms * 24
        assert np.max(np.abs(signal)) > 0.1
        peak = np.argmax(np.abs(np.fft.rfft(signal))) * 24000 / len(signal)
        assert peak == pytest.approx(440, abs=4)


@pytest.mark.parametrize(
    "seconds, audio, first_audio, expected_video, expected_audio",
    [
        (1, True, 0, -1000, -1000),
        (5, True, 0, -3000, -2000),
        (6, True, 0, -2000, -2000),
        (8, True, 0, -2000, -2000),
        (12, True, 0, -2000, -2000),
        (12, False, 0, -6000, None),
        (2, True, 75, 0, 0),  # Audio starts too late for the only existing IDR.
    ],
)
async def test_join_existing_viewer_drains_joint_history_and_all_new_frames(
    seconds, audio, first_audio, expected_video, expected_audio
):
    controller, backend, boot, (scope,), now, source, captures = await setup()
    recordings = HomeKitRecordingManager(controller, capture_manager=captures, clock=lambda: now[0])
    recordings.ready = True
    try:
        backend.acquire_live = source.acquire
        scope = await controller.update_policy(
            boot, scope, replace(POLICY, streaming=True, live_audio=True)
        )
        viewer = await controller.open_live(boot, scope)
        start = math.ceil(now[0]) + 1
        video = native_video(320, 240, 15, seconds=seconds + 4)
        source.configuration = (1, 1, *parameter_sets(video[0][0]), start)
        opus = source_audio(count=(seconds + 4) * 50)

        def append_second(second):
            now[0] = start + second + 1
            for i in range(max(first_audio, second * 50), (second + 1) * 50):
                source.audio.append_audio(opus[i], i * 960, received_at=start + i / 50)
            append_video(source, video, start, range(second * 15, (second + 1) * 15))

        for second in range(seconds):
            append_second(second)
        assert 0 < len((await viewer.read_audio(timeout=0)).packets) <= 100
        opening = asyncio.create_task(
            recordings.open(
                boot, scope, str(uuid4()), configuration(audio), event_at=now[0], allow_reduced=True
            )
        )
        if first_audio:
            await until(lambda: recordings.pending_resources)
            job = next(iter(recordings._jobs.values()))
            await until(lambda: job.source_timeout_code == "audio_alignment")
            assert not opening.done() and job.worker is None
            append_second(seconds)
        stream = await asyncio.wait_for(opening, 3)
        assert stream.sample_offsets_ms == (expected_video, expected_audio)
        assert stream.history_ready is (not audio)
        history = stream._job.capture.history
        for second in range(seconds + bool(first_audio), seconds + 4):
            append_second(second)
            await until(
                lambda end=second + 1: (
                    history._source_cursors["video"] == end * 15
                    and (not audio or history._source_cursors["audio"] == end * 50 - first_audio)
                )
            )
        await check_drain(
            stream,
            frames=(4 - expected_video // 1000) * 15,
            audio_ms=4000 - expected_audio if audio else 0,
        )
        assert recordings.pending_resources == captures.pending_resources == 0
        assert viewer.is_current() and (await viewer.read_audio(timeout=0)).packets
        await viewer.close()
    finally:
        await recordings.close()
        await controller.close()


@pytest.mark.parametrize("duration", [20, 60])
@pytest.mark.parametrize("split", [False, True], ids=["one-read", "across-reads"])
async def test_aiortc_recovered_opus_swaps_reach_complete_recording(duration, split):
    controller, _, boot, (scope,), now, source, captures = await setup()
    recordings = HomeKitRecordingManager(controller, capture_manager=captures, clock=lambda: now[0])
    recordings.ready = True
    try:
        start = now[0]
        video = native_video(320, 240, 15, seconds=1)
        source.configuration = (1, 1, *parameter_sets(video[0][0]), start)
        audio, released = receiver(now)
        opus = source_audio(duration=duration, count=16)
        step = 48 * duration
        order = list(range(16))
        for swap in (6, 11):
            order[swap], order[swap + 1] = order[swap + 1], order[swap]
        for i, n in enumerate(order):
            now[0] = start + (i + 1) * duration / 1000
            rtp = packet(n, payload=opus[n])
            rtp.timestamp = n * step
            await audio._handle_rtp_packet(rtp, round(now[0] * 1000))
        assert [pts for _, pts, _, _ in released] == [i * step for i in range(16)]
        assert released[7][3]["received_at"] < released[6][3]["received_at"]

        def append_audio(begin, end):
            for payload, pts, _, metadata in released[begin:end]:
                source.audio.append_audio(payload, pts, **metadata)

        append_audio(0, 6)
        append_video(source, video, start, range(2))
        stream = await recordings.open(
            boot, scope, str(uuid4()), configuration(), event_at=start, allow_reduced=True
        )
        history = stream._job.capture.history
        epoch = history.config_epoch
        frames = math.ceil(len(opus) * duration * 15 / 1000)
        cursor = 6
        for end in (7, 12, 16) if split else (16,):
            append_audio(cursor, end)
            if end == 16:
                append_video(source, video, start, range(2, frames))
            await until(lambda end=end: history._source_cursors["audio"] == end)
            cursor = end
        await until(lambda: history._source_cursors["video"] == frames)
        assert history.config_epoch == epoch and history._last_audio_loss is None
        assert [(s.payload, s.rtp_timestamp, s.received_at) for s in history._audio] == [
            (payload, pts, metadata["received_at"]) for payload, pts, _, metadata in released
        ]
        await check_drain(stream, frames=frames, audio_ms=duration * len(opus))
    finally:
        await recordings.close()
        await controller.close()
