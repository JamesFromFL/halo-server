"""Actual isolated recording mux, codec compatibility and retirement contracts."""

import asyncio
import contextlib
import math
import signal
import struct
import sys
from dataclasses import asdict
from fractions import Fraction
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace

import av
import numpy as np
import pytest
from test_homekit_audio_codec import source_audio
from test_media_h264 import encode_source

from halo_server.media import recording as recording_module
from halo_server.media.h264 import VideoConfiguration, split_annexb
from halo_server.media.mp4 import Mp4Error, inspect_fragment, inspect_init
from halo_server.media.recording import (
    RecordingAudioConfiguration,
    RecordingConfiguration,
    RecordingError,
    RecordingWorker,
    recording_capabilities,
    retire_recording_workers,
)
from halo_server.media.transcode_worker import open_encoder


def sample(payload, timestamp, sequence, *, kind="video", epoch=1):
    return SimpleNamespace(
        kind=kind,
        payload=payload,
        rtp_timestamp=timestamp,
        received_at=10 + timestamp / (90000 if kind == "video" else 48000),
        sequence=sequence,
        capture_epoch=epoch,
        config_epoch=1,
    )


def parameter_sets(payload):
    nals = split_annexb(payload)
    return next(nal for nal in nals if nal[0] & 31 == 7), next(
        nal for nal in nals if nal[0] & 31 == 8
    )


@pytest.mark.asyncio
async def test_actual_video_only_copy_fragments_are_independently_decodable():
    source = encode_source(width=1280, height=720, fps=15, profile="high", level="4.0", frames=90)
    sps, pps = parameter_sets(source[0][0])
    worker = RecordingWorker(
        RecordingConfiguration(VideoConfiguration(1280, 720, 15, "high", "4.0", 2000)),
        video_sps=sps,
        video_pps=pps,
        capture_epoch=1,
        config_epoch=1,
    )
    output = []
    try:
        for index, (payload, timestamp) in enumerate(source):
            output.extend(await worker.feed(sample(payload, timestamp, index)))
        output.extend(await worker.finish())
    finally:
        await worker.close()
    assert output[0].kind == "init"
    assert len(output) == 4
    for packet in output[1:]:
        assert packet.kind == "fragment" and 0 < packet.duration_seconds <= 4
        movie = av.open(BytesIO(output[0].payload + packet.payload), options={"threads": "1"})
        assert len(movie.streams) == 1
        assert len(list(movie.decode(video=0))) == 30
    assert worker.pid is None


def native_video(width, height, fps, *, profile="high", seconds=6, bframes=0):
    encoder = av.CodecContext.create("libx264", "w")
    encoder.width, encoder.height, encoder.pix_fmt = width, height, "yuv420p"
    encoder.time_base, encoder.framerate = Fraction(1, 90000), Fraction(fps)
    encoder.thread_count, encoder.max_b_frames, encoder.gop_size = 1, bframes, fps * 2
    encoder.options = {
        "profile": profile,
        "level": "4.0",
        "preset": "veryfast",
        "x264-params": f"bframes={bframes}:scenecut=0:repeat-headers=1:threads=1",
    }
    if not bframes:
        encoder.options["tune"] = "zerolatency"
    encoder.open()
    packets = []
    for index in range(fps * seconds):
        frame = av.VideoFrame(width, height, "yuv420p")
        for channel, plane in enumerate(frame.planes):
            plane.update(bytes([40 + index % 180 if channel == 0 else 128]) * plane.buffer_size)
        frame.pts, frame.time_base = index * 90000 // fps, Fraction(1, 90000)
        packets.extend(encoder.encode(frame))
    packets.extend(encoder.encode(None))
    return [(bytes(packet), round(packet.pts * packet.time_base * 90000)) for packet in packets]


def avcc_nals(payload):
    result, offset = [], 0
    while offset < len(payload):
        length = int.from_bytes(payload[offset : offset + 4], "big")
        offset += 4
        assert 0 < length <= len(payload) - offset
        result.append(payload[offset : offset + length])
        offset += length
    return result


def inspect_recording(output, *, audio, expected_width, expected_height):
    assert output[0].kind == "init"
    init = output[0].payload
    metadata = inspect_init(init, audio=audio)
    vcl, counts = [], {"video": 0, "audio": 0}
    for item in output[1:]:
        inspected = inspect_fragment(item.payload, metadata)
        assert 0 < inspected.duration_seconds <= 4
        container = av.open(BytesIO(init + item.payload), options={"threads": "1"})
        assert [stream.type for stream in container.streams] == (
            ["video", "audio"] if audio else ["video"]
        )
        local = {"video": 0, "audio": 0}
        raw_audio = None
        raw_audio_frames = 0
        if audio:
            raw_audio = av.CodecContext.create("aac", "r")
            raw_audio.thread_count = 1
            raw_audio.extradata = container.streams.audio[0].codec_context.extradata
        for packet in container.demux():
            if packet.size and packet.stream.type == "audio":
                raw_audio_frames += len(raw_audio.decode(av.Packet(bytes(packet))))
            if packet.size and packet.stream.type == "video":
                vcl.extend(nal for nal in avcc_nals(bytes(packet)) if nal[0] & 31 in {1, 5})
            for frame in packet.decode():
                assert not frame.is_corrupt
                if packet.stream.type == "video":
                    assert (frame.width, frame.height) == (expected_width, expected_height)
                else:
                    assert (
                        frame.sample_rate in {16000, 24000, 48000}
                        and len(frame.layout.channels) == 1
                    )
                local[packet.stream.type] += 1
                counts[packet.stream.type] += 1
        assert local["video"] > 0
        if audio:
            raw_audio_frames += len(raw_audio.decode(None))
            assert raw_audio_frames > 0
    if audio:
        # AAC edit-list priming belongs to the complete movie, not each late
        # fragment opened again with the global initialization segment.
        full = av.open(
            BytesIO(init + b"".join(item.payload for item in output[1:])), options={"threads": "1"}
        )
        counts["audio"] = sum(1 for _ in full.decode(audio=0))
    return vcl, counts


async def convert(source, selected, *, audio=False, rate=24000, mode="vbr", receipt_by_index=False):
    sps, pps = parameter_sets(source[0][0])
    configuration = RecordingConfiguration(
        selected, RecordingAudioConfiguration(rate) if audio else None
    )
    worker = RecordingWorker(
        configuration, video_sps=sps, video_pps=pps, capture_epoch=1, config_epoch=1
    )
    inputs = []
    source_fps = round(
        90000 / (sorted(stamp for _, stamp in source)[1] - sorted(stamp for _, stamp in source)[0])
    )
    for index, (payload, stamp) in enumerate(source):
        item = sample(payload, stamp, index)
        if receipt_by_index:
            item.received_at = 10 + index / source_fps
        inputs.append(item)
    if audio:
        seconds = (max(stamp for _, stamp in source) + 90000 // source_fps) / 90000
        packets = source_audio(channels=2, mode=mode, count=math.ceil(seconds * 50))
        inputs.extend(
            sample(payload, index * 960, index, kind="audio")
            for index, payload in enumerate(packets)
        )
    output = []
    try:
        for item in sorted(inputs, key=lambda item: (item.received_at, item.kind)):
            output.extend(await worker.feed(item))
        output.extend(await worker.finish())
    finally:
        await worker.close()
    assert worker.pid is None and not worker.pending_resources
    return output


@pytest.mark.asyncio
@pytest.mark.parametrize(("width", "height"), [(1280, 720), (1920, 1080)])
async def test_square_doorbell_recording_fills_height_and_preserves_all_edges(width, height):
    # A bright border occupies the outer tenth of each side of the square.
    pixels = np.full((1080 * 3 // 2, 1080), 128, dtype=np.uint8)
    pixels[:1080] = 200
    pixels[108:972, 108:972] = 64
    encoder = open_encoder(asdict(VideoConfiguration(1080, 1080, 15, "high", "4.0", 2000)))
    source = []
    for stamp in (0, 6000):
        frame = av.VideoFrame.from_ndarray(pixels, format="yuv420p")
        frame.pts = stamp
        (packet,) = encoder.encode(frame)
        source.append((bytes(packet), stamp))

    output = await convert(source, VideoConfiguration(width, height, 15, "high", "4.0", 2000))
    with av.open(BytesIO(b"".join(item.payload for item in output))) as movie:
        first, second = movie.decode(video=0)
        assert not first.is_corrupt and not second.is_corrupt
        assert (first.width, first.height) == (width, height)
        assert movie.streams.video[0].sample_aspect_ratio in (None, 1)
        luma = first.to_ndarray(format="yuv420p")[:height]
    pad, border = (width - height) // 2, height // 10
    assert (luma[:, :pad] < 40).all() and (luma[:, -pad:] < 40).all()
    square = luma[:, pad:-pad]
    for axis in (square, square.T):
        assert (axis[: border - 2] > 128).all() and (axis[-border + 2 :] > 128).all()
    inner = border + 2
    assert (square[inner:-inner, inner:-inner] < 128).all()


@pytest.mark.asyncio
@pytest.mark.parametrize("dimensions", [(1280, 720), (1920, 1080)])
@pytest.mark.parametrize("fps", [15, 24, 30])
@pytest.mark.parametrize("audio", [False, True])
async def test_required_geometry_and_rate_copy_AAC_matrix(dimensions, fps, audio):
    width, height = dimensions
    source = native_video(width, height, fps)
    output = await convert(
        source, VideoConfiguration(width, height, fps, "high", "4.0", 2000), audio=audio
    )
    vcl, counts = inspect_recording(
        output, audio=audio, expected_width=width, expected_height=height
    )
    expected = [
        nal for payload, _ in source for nal in split_annexb(payload) if nal[0] & 31 in {1, 5}
    ]
    assert vcl == expected
    assert counts["video"] == fps * 6
    assert len(output) == 4


@pytest.mark.asyncio
@pytest.mark.parametrize("rate", [16000, 24000, 48000])
async def test_every_advertised_AAC_rate_is_actual_LC_mono(rate):
    source = native_video(1280, 720, 15, seconds=4)
    output = await convert(
        source, VideoConfiguration(1280, 720, 15, "high", "4.0", 2000), audio=True, rate=rate
    )
    _, counts = inspect_recording(output, audio=True, expected_width=1280, expected_height=720)
    assert counts["audio"] > 0
    info = inspect_init(output[0].payload, audio=True)
    assert next(track for track in info.tracks if track.kind == "audio").sample_rate == rate


@pytest.mark.asyncio
@pytest.mark.parametrize("profile", ["baseline", "main", "high"])
async def test_actual_adaptation_matches_selected_profile_and_geometry(profile):
    source = native_video(640, 360, 15, seconds=4)
    output = await convert(source, VideoConfiguration(1280, 720, 15, profile, "4.0", 2000))
    vcl, counts = inspect_recording(output, audio=False, expected_width=1280, expected_height=720)
    assert counts["video"] == 60
    assert vcl != [
        nal for payload, _ in source for nal in split_annexb(payload) if nal[0] & 31 in {1, 5}
    ]


@pytest.mark.asyncio
async def test_actual_B_frame_source_uses_native_no_B_adaptation_with_correct_PTS():
    source = native_video(1280, 720, 15, seconds=4, bframes=2)
    assert [stamp for _, stamp in source] != sorted(stamp for _, stamp in source)
    output = await convert(
        source, VideoConfiguration(1280, 720, 15, "high", "4.0", 2000), receipt_by_index=True
    )
    _, counts = inspect_recording(output, audio=False, expected_width=1280, expected_height=720)
    assert counts["video"] == 60


@pytest.mark.asyncio
async def test_actual_rate_conversion_duplicates_only_pictures_and_has_selected_cadence():
    source = native_video(1280, 720, 15, seconds=4)
    output = await convert(source, VideoConfiguration(1280, 720, 30, "high", "4.0", 2000))
    _, counts = inspect_recording(output, audio=False, expected_width=1280, expected_height=720)
    assert counts["video"] == 120


@pytest.mark.asyncio
async def test_initial_actual_cadence_faster_than_SPS_forces_adaptation():
    source = [(payload, stamp // 2) for payload, stamp in native_video(1280, 720, 15, seconds=4)]
    output = await convert(source, VideoConfiguration(1280, 720, 15, "high", "4.0", 2000))
    _, counts = inspect_recording(output, audio=False, expected_width=1280, expected_height=720)
    assert counts["video"] == 30


@pytest.mark.asyncio
@pytest.mark.parametrize("fps", [15, 24, 30])
async def test_tick_jitter_before_and_after_copy_selection_preserves_all_pictures(fps):
    source = native_video(320, 240, fps)
    nudges = {10: -1, 2 * fps + 1: -1, 4 * fps: -1, 4 * fps + 1: 1}
    jittered = [(data, pts + nudges.get(i, 0)) for i, (data, pts) in enumerate(source)]
    output = await convert(jittered, VideoConfiguration(320, 240, fps, "high", "4.0", 2000))
    vcl, counts = inspect_recording(output, audio=False, expected_width=320, expected_height=240)
    assert counts["video"] == len(source)
    assert vcl == [
        nal for payload, _ in source for nal in split_annexb(payload) if nal[0] & 31 in {1, 5}
    ]
    with av.open(BytesIO(b"".join(item.payload for item in output))) as movie:
        assert [p.pts * p.time_base for p in movie.demux(video=0) if p.size] == [
            Fraction(i, fps) for i in range(len(source))
        ]


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["cadence", "continuity"])
async def test_copy_cannot_accumulate_rate_error_or_accept_a_duplicate_timestamp(fault):
    worker, _, inputs = recording_tail(61, 204)
    try:
        with pytest.raises(RecordingError) as failure:
            for item in inputs:
                if item.kind == "video" and item.sequence > 32:
                    item.rtp_timestamp -= item.sequence - 32 if fault == "cadence" else 6000
                await worker.feed(item)
        assert failure.value.code == fault
        assert worker.pid is None and not worker.pending_resources
    finally:
        await worker.close()


@pytest.mark.asyncio
async def test_seven_native_workers_remain_independent_and_retire_cleanly():
    assert (await recording_capabilities()).ready
    source = native_video(320, 240, 15, seconds=1)
    sps, pps = parameter_sets(source[0][0])

    def make():
        return RecordingWorker(
            RecordingConfiguration(VideoConfiguration(320, 240, 15, "high", "4.0", 2000)),
            video_sps=sps,
            video_pps=pps,
            capture_epoch=1,
            config_epoch=1,
        )

    workers = [make() for _ in range(7)]
    baseline = recording_module._WORKERS
    owned_before = set(recording_module._OWNED)
    pids = []
    try:
        for worker in workers:
            await worker.start()
        pids = [worker.pid for worker in workers]
        assert len(set(pids)) == 7 and all(pid is not None for pid in pids)
        assert baseline + 7 == recording_module._WORKERS
        assert owned_before | set(workers) == recording_module._OWNED
        # A tiny local sample proves each independently admitted native worker
        # can process media; it does not open a camera or contact Ring/HomeKit.
        for worker in workers:
            await worker.feed(sample(source[0][0], 0, 0))
        # Closing one camera must not retire any other camera's worker.
        await workers[0].close()
        assert baseline + 6 == recording_module._WORKERS
        assert all(worker.pid == pid for worker, pid in zip(workers[1:], pids[1:], strict=True))
        for worker in workers[1:]:
            await worker.feed(sample(source[1][0], 6000, 1))
    finally:
        for worker in workers:
            await worker.close()
    assert baseline == recording_module._WORKERS
    assert owned_before == recording_module._OWNED
    assert all(worker.pid is None and not worker.pending_resources for worker in workers)
    assert all(not Path(f"/proc/{pid}").exists() for pid in pids)


@pytest.fixture(scope="module")
def container_fixture():
    async def render():
        return await convert(
            native_video(1280, 720, 15, seconds=4),
            VideoConfiguration(1280, 720, 15, "main", "4.0", 2000),
            audio=True,
        )

    return asyncio.run(render())


@pytest.mark.parametrize("which", ["init", "fragment"])
def test_every_truncated_prefix_and_bounded_mutation_is_a_typed_parser_result(
    container_fixture, which
):
    import random

    init = container_fixture[0].payload
    movie = inspect_init(init, audio=True)
    payload = init if which == "init" else container_fixture[1].payload
    inspect = (
        (lambda value: inspect_init(value, audio=True))
        if which == "init"
        else (lambda value: inspect_fragment(value, movie))
    )
    for count in range(len(payload)):
        with pytest.raises(Mp4Error):
            inspect(payload[:count])
    rng = random.Random(1711)
    for _ in range(500):
        changed = bytearray(payload)
        changed[rng.randrange(len(changed))] ^= rng.randrange(1, 256)
        with contextlib.suppress(Mp4Error):
            inspect(bytes(changed))


@pytest.mark.parametrize(
    "mutation", ["zero-size", "oversized", "tfdt-year", "offset", "non-sync", "esds"]
)
def test_malformed_atom_metadata_rejected_without_payload_reallocation(container_fixture, mutation):
    init, fragment = container_fixture[0].payload, container_fixture[1].payload
    movie = inspect_init(init, audio=True)
    changed = bytearray(init if mutation == "esds" else fragment)
    if mutation == "zero-size":
        changed[:4] = bytes(4)
    elif mutation == "oversized":
        changed[:4] = (8 * 1024 * 1024 + 1).to_bytes(4, "big")
    elif mutation == "tfdt-year":
        pos = changed.index(b"tfdt") + 8
        changed[pos : pos + 8] = (2**64 - 1).to_bytes(8, "big")
    elif mutation == "offset":
        pos = changed.index(b"trun") + 12
        changed[pos : pos + 4] = (2**31 - 1).to_bytes(4, "big")
    elif mutation == "non-sync":
        pos = changed.index(b"trun") + 16
        changed[pos : pos + 4] = (0x01010000).to_bytes(4, "big")
    else:
        pos = changed.index(b"esds")
        size = int.from_bytes(changed[pos - 4 : pos], "big")
        changed[pos + 4 : pos - 4 + size] = bytes(size - 8)
    with pytest.raises(Mp4Error):
        if mutation == "esds":
            inspect_init(bytes(changed), audio=True)
        else:
            inspect_fragment(bytes(changed), movie)


@pytest.mark.asyncio
@pytest.mark.parametrize("mismatch", ["profile", "fps", "level", "AAC-rate"])
async def test_faulty_child_init_cannot_relabel_output_configuration(
    container_fixture, monkeypatch, mismatch
):
    selected = VideoConfiguration(1280, 720, 15, "main", "4.0", 2000)
    rate = 24000
    if mismatch == "profile":
        selected = VideoConfiguration(1280, 720, 15, "high", "4.0", 2000)
    elif mismatch == "fps":
        selected = VideoConfiguration(1280, 720, 30, "main", "4.0", 2000)
    elif mismatch == "level":
        selected = VideoConfiguration(1280, 720, 15, "main", "3.1", 2000)
    else:
        rate = 16000
    track = next(
        t
        for t in inspect_init(container_fixture[0].payload, audio=True).tracks
        if t.kind == "video"
    )
    worker = RecordingWorker(
        RecordingConfiguration(selected, RecordingAudioConfiguration(rate)),
        video_sps=track.sps,
        video_pps=track.pps,
        capture_epoch=1,
        config_epoch=1,
    )

    class Input:
        def write(self, _):
            pass

        async def drain(self):
            pass

    async def start():
        worker._process = SimpleNamespace(stdin=Input())

    async def read():
        data = container_fixture[0].payload
        return b"O\1I" + struct.pack("!I", len(data)) + data

    async def close():
        worker._closed = True

    monkeypatch.setattr(worker, "start", start)
    monkeypatch.setattr(worker, "_read", read)
    monkeypatch.setattr(worker, "close", close)
    with pytest.raises(RecordingError) as error:
        await worker._request(b"P", b"", 0, 0)
    assert error.value.code == "invalid_output" and worker._closed


def recording_tail(frames, opus_count, *, rate=24000, adapt=False, offset_ms=0, duration_ms=20):
    source = native_video(320, 240, 15, seconds=7)[:frames]
    sps, pps = parameter_sets(source[0][0])
    width, height = (640, 360) if adapt else (320, 240)
    worker = RecordingWorker(
        RecordingConfiguration(
            VideoConfiguration(width, height, 15, "high", "4.0", 2000),
            RecordingAudioConfiguration(rate),
        ),
        video_sps=sps,
        video_pps=pps,
        capture_epoch=1,
        config_epoch=1,
    )
    inputs = [sample(payload, stamp, i) for i, (payload, stamp) in enumerate(source)]
    packet_samples = int(duration_ms * 48)
    for i, payload in enumerate(source_audio(count=opus_count, duration=duration_ms)):
        item = sample(payload, i * packet_samples, i, kind="audio")
        item.received_at += offset_ms / 1000
        inputs.append(item)
    return worker, source, sorted(inputs, key=lambda item: item.received_at)


@pytest.mark.asyncio
@pytest.mark.parametrize("duration_ms", [2.5, 5, 10, 20])
@pytest.mark.parametrize("adapt", [False, True], ids=["copy", "adapt"])
async def test_audio_cadence_preserves_startup_and_all_media(duration_ms, adapt):
    count = int(4000 / duration_ms)
    worker, source, inputs = recording_tail(60, count, duration_ms=duration_ms, adapt=adapt)
    assert len(inputs) == 60 + count
    output = []
    try:
        for item in inputs:
            output.extend(await worker.feed(item))
        output.extend(await worker.finish())
    finally:
        await worker.close()
    assert [item.kind for item in output] == ["init", "fragment", "fragment"]
    width, height = (640, 360) if adapt else (320, 240)
    vcl, counts = inspect_recording(
        output, audio=True, expected_width=width, expected_height=height
    )
    assert counts["video"] == 60 and counts["audio"] > 0
    if not adapt:
        assert vcl == [
            nal for payload, _ in source for nal in split_annexb(payload) if nal[0] & 31 in {1, 5}
        ]
    with av.open(BytesIO(b"".join(item.payload for item in output))) as clip:
        audio = [packet for packet in clip.demux(audio=0) if packet.size]
        assert audio[0].pts == -1024  # AAC priming
        assert (audio[-1].pts + audio[-1].duration) * audio[-1].time_base == 4


@pytest.mark.asyncio
async def test_short_audio_can_lead_video_through_the_last_copy_decision_frame():
    # At 24 fps the first picture past 3.8 seconds arrives at 3.833... s.
    # A four-second GOP needs adaptation only after that picture arrives.
    source = encode_source(
        width=320, height=240, fps=24, profile="high", level="4.0", frames=120, gop=96
    )
    sps, pps = parameter_sets(source[0][0])
    worker = RecordingWorker(
        RecordingConfiguration(
            VideoConfiguration(320, 240, 24, "high", "4.0", 2000),
            RecordingAudioConfiguration(),
            i_frame_interval_ms=4000,
        ),
        video_sps=sps,
        video_pps=pps,
        capture_epoch=1,
        config_epoch=1,
    )
    inputs = [sample(data, pts, i) for i, (data, pts) in enumerate(source)]
    inputs.extend(
        sample(data, i * 240, i, kind="audio")
        for i, data in enumerate(source_audio(count=1000, duration=5))
    )
    # Keep the timestamps aligned but deliver each audio packet up to one
    # second before the corresponding picture.
    inputs.sort(key=lambda item: (item.received_at - (1 if item.kind == "audio" else 0), item.kind))
    output = []
    try:
        for item in inputs:
            output.extend(await worker.feed(item))
        output.extend(await worker.finish())
    finally:
        await worker.close()
    _, counts = inspect_recording(output, audio=True, expected_width=320, expected_height=240)
    assert counts["video"] == 120 and counts["audio"] > 0


@pytest.mark.asyncio
@pytest.mark.parametrize("padded", [False, True], ids=["media-time", "bytes"])
async def test_audio_waiting_for_video_cannot_exceed_either_startup_limit(padded):
    worker, _, _ = recording_tail(1, 0)
    payload = source_audio(count=1)[0]
    limit = 250  # 5 seconds of 20 ms packets
    if padded:
        # One code-3 Opus frame padded to 16 KiB. Each 255 includes its
        # own length byte and 254 padding bytes.
        extra = 16 * 1024 - len(payload) - 2
        repeats, tail = divmod(extra, 255)
        payload = (
            bytes([payload[0] | 3, 0x41])
            + b"\xff" * repeats
            + bytes([tail])
            + payload[1:]
            + bytes(254 * repeats + tail)
        )
        assert len(payload) == 16 * 1024
        limit = 32  # 512 KiB
    try:
        for i in range(limit):
            assert await worker.feed(sample(payload, i * 960, i, kind="audio")) == ()
        with pytest.raises(RecordingError) as error:
            await worker.feed(sample(payload, limit * 960, limit, kind="audio"))
        assert error.value.code == "audio_alignment"
    finally:
        await worker.close()
    assert worker.pid is None and not worker.pending_resources


@pytest.mark.asyncio
@pytest.mark.parametrize("rate", [16000, 24000, 48000])
@pytest.mark.parametrize("adapt", [False, True], ids=["copy", "adapt"])
@pytest.mark.parametrize(
    "frames,opus_count,offset_ms,fragment_frames",
    [
        (31, 100, 0, [31]),  # First possible split coincides with the end of audio.
        (31, 101, 0, [31]),  # Initialization and the entire short clip fit in one reply.
        (91, 300, 0, [30, 30, 31]),  # The last IDR starts exactly at six seconds.
        (92, 300, 1, [30, 30, 32]),  # The last AAC packet straddles the IDR.
        (91, 301, 0, [30, 30, 30, 1]),  # The AAC drain supplies a real tail packet.
    ],
    ids=["first-cut", "first-cut-with-audio", "aligned-end", "straddling-aac", "tiny-av-tail"],
)
async def test_recording_end_preserves_all_pictures_and_exact_audio_duration(
    rate, adapt, frames, opus_count, offset_ms, fragment_frames
):
    worker, source, inputs = recording_tail(
        frames, opus_count, rate=rate, adapt=adapt, offset_ms=offset_ms
    )
    width, height = (640, 360) if adapt else (320, 240)
    output = []
    try:
        for item in inputs:
            output.extend(await worker.feed(item))
        tail = await worker.finish()
        assert 1 <= len(tail) <= 2 and tail[-1].kind == "fragment"
        assert await worker.finish() == ()
        output.extend(tail)
    finally:
        await worker.close()
    assert worker.pid is None and not worker.pending_resources
    assert [p.sequence for p in output] == list(range(len(fragment_frames) + 1))
    vcl, counts = inspect_recording(
        output, audio=True, expected_width=width, expected_height=height
    )
    assert counts["video"] == frames
    if not adapt:
        assert vcl == [
            nal for payload, _ in source for nal in split_annexb(payload) if nal[0] & 31 in {1, 5}
        ]
    movie = inspect_init(output[0].payload, audio=True)
    video_id = next(track.identifier for track in movie.tracks if track.kind == "video")
    for packet, expected in zip(output[1:], fragment_frames, strict=True):
        metadata = inspect_fragment(packet.payload, movie)
        assert next(t.samples for t in metadata.tracks if t.identifier == video_id) == expected
    with av.open(BytesIO(b"".join(p.payload for p in output))) as clip:
        packets = [p for p in clip.demux() if p.size]
        video = [p for p in packets if p.stream.type == "video"]
        audio = [p for p in packets if p.stream.type == "audio"]
        assert [p.pts * p.time_base for p in video] == [Fraction(i, 15) for i in range(frames)]
        offset = Fraction(offset_ms, 1000)
        assert (audio[0].pts + 1024) * audio[0].time_base == offset
        end = (audio[-1].pts + audio[-1].duration) * audio[-1].time_base
        assert end == offset + Fraction(opus_count, 50)


@pytest.mark.asyncio
@pytest.mark.parametrize("rate", [16000, 24000, 48000])
async def test_bounded_opus_loss_preserves_earlier_video_and_audio_clock(rate):
    worker, _, inputs = recording_tail(90, 300, rate=rate, offset_ms=1)
    output = []
    try:
        for item in inputs:
            # Exercise both queued audio before copy selection and direct decode.
            if item.kind == "audio" and item.sequence in {87, 212}:
                continue
            output.extend(await worker.feed(item))
        output.extend(await worker.finish())
    finally:
        await worker.close()
    _, counts = inspect_recording(output, audio=True, expected_width=320, expected_height=240)
    assert counts["video"] == 90 and counts["audio"] > 0
    with av.open(BytesIO(b"".join(p.payload for p in output))) as clip:
        audio = [p for p in clip.demux(audio=0) if p.size]
        assert (audio[0].pts + 1024) * audio[0].time_base == Fraction(1, 1000)
        assert (audio[-1].pts + audio[-1].duration) * audio[-1].time_base == Fraction(6001, 1000)


@pytest.mark.asyncio
@pytest.mark.parametrize("loss", [{7, 8}, {7, 17}])
async def test_worker_independently_rejects_excess_audio_loss(loss):
    worker, _, inputs = recording_tail(31, 100)
    try:
        with pytest.raises(RecordingError) as failure:
            for item in inputs:
                if item.kind == "audio" and item.sequence in loss:
                    continue
                await worker.feed(item)
        assert failure.value.code == "continuity"
    finally:
        await worker.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("opus_count", [0, 25])
async def test_terminal_cut_cannot_hide_missing_or_stalled_audio(opus_count):
    worker, _, inputs = recording_tail(31, opus_count)
    try:
        for item in inputs:
            assert await worker.feed(item) == ()
        with pytest.raises(RecordingError) as failure:
            await worker.finish()
        assert failure.value.code == "audio_alignment"
        assert worker.pid is None and not worker.pending_resources
    finally:
        await worker.close()


@pytest.mark.asyncio
async def test_unresolved_cut_limits_buffered_video_to_one_second():
    worker, _, inputs = recording_tail(47, 100)
    try:
        for item in inputs[:-1]:
            assert await worker.feed(item) == ()
        # 46/15 seconds is more than one second past the queued 2 s IDR.
        with pytest.raises(RecordingError):
            await worker.feed(inputs[-1])
        assert worker.pid is None and not worker.pending_resources
    finally:
        await worker.close()


@pytest.mark.asyncio
async def test_tiny_final_GOP_preserves_raw_AAC_and_full_movie_priming_and_tail():
    source = native_video(1280, 720, 15, seconds=4)
    source.append(native_video(1280, 720, 15, seconds=1)[0])
    source[-1] = (source[-1][0], 360000)
    output = await convert(
        source, VideoConfiguration(1280, 720, 15, "high", "4.0", 2000), audio=True
    )
    _, counts = inspect_recording(output, audio=True, expected_width=1280, expected_height=720)
    assert counts["video"] == 61 and output[-1].duration_seconds < Fraction(1, 5)
    # No last fragment or short AAC payload is discarded to make an isolated
    # container apply the whole-movie priming edit for a second time.
    clip = av.open(
        BytesIO(output[0].payload + b"".join(p.payload for p in output[1:])),
        options={"threads": "1"},
    )
    packets = [packet for packet in clip.demux(audio=0) if packet.size]
    assert packets[0].pts == -1024
    assert packets[-1].duration > 0


@pytest.mark.asyncio
async def test_later_copy_source_bitrate_burst_is_retired_before_forwarding():
    source = native_video(1280, 720, 15)
    sps, pps = parameter_sets(source[0][0])
    worker = RecordingWorker(
        RecordingConfiguration(VideoConfiguration(1280, 720, 15, "high", "4.0", 2000)),
        video_sps=sps,
        video_pps=pps,
        capture_epoch=1,
        config_epoch=1,
    )
    output = []
    try:
        for i, (payload, stamp) in enumerate(source[:61]):
            output.extend(await worker.feed(sample(payload, stamp, i)))
        assert output and output[0].kind == "init"
        payload, stamp = source[61]
        # A valid ignored SEI body changes source bytes without changing SPS.
        burst = b"\0\0\0\1\x06" + b"\x55" * 300000 + payload
        with pytest.raises(RecordingError):
            await worker.feed(sample(burst, stamp, 61))
        assert worker.pid is None and not worker.pending_resources
    finally:
        await worker.close()


@pytest.mark.asyncio
async def test_source_epoch_and_privacy_revocation_cannot_return_more_packets():
    source = native_video(320, 240, 15, seconds=1)
    sps, pps = parameter_sets(source[0][0])
    valid = [True]
    worker = RecordingWorker(
        RecordingConfiguration(VideoConfiguration(320, 240, 15, "high", "4.0", 2000)),
        video_sps=sps,
        video_pps=pps,
        capture_epoch=1,
        config_epoch=1,
        valid=lambda: valid[0],
    )
    try:
        with pytest.raises(RecordingError):
            await worker.feed(sample(source[0][0], 0, 0, epoch=2))
        assert worker.pid is None
        await worker.feed(sample(source[0][0], 0, 0))
        valid[0] = False
        with pytest.raises(RecordingError):
            await worker.feed(sample(source[1][0], 6000, 1))
    finally:
        await worker.close()
    assert worker.pid is None


def small_worker():
    source = native_video(320, 240, 15, seconds=1)
    sps, pps = parameter_sets(source[0][0])
    return RecordingWorker(
        RecordingConfiguration(VideoConfiguration(320, 240, 15, "high", "4.0", 2000)),
        video_sps=sps,
        video_pps=pps,
        capture_epoch=1,
        config_epoch=1,
    ), source


@pytest.mark.asyncio
async def test_missing_keyframe_is_distinct_from_encoder_failure():
    worker, source = small_worker()
    try:
        for i, (data, pts) in enumerate(source[1:]):
            assert await worker.feed(sample(data, pts, i)) == ()
        with pytest.raises(RecordingError) as failure:
            await worker.finish()
        assert failure.value.code == "no_keyframe"
    finally:
        await worker.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "value,code",
    [(b"Eencoder", "encoder"), (b"Eprivate raw failure", "invalid_output"), (b"", "transport")],
)
async def test_worker_failures_admit_only_protocol_labels(value, code):
    worker, _ = small_worker()
    stream = asyncio.StreamReader()
    worker._process = SimpleNamespace(stdout=stream)
    if value:
        stream.feed_data(struct.pack("!I", len(value)) + value)
    stream.feed_eof()
    with pytest.raises(RecordingError) as failure:
        await worker._read()
    assert failure.value.code == code and "private" not in repr(failure.value)


@pytest.mark.asyncio
async def test_timeout_escalates_ignored_termination_and_reaps(monkeypatch):
    original = asyncio.create_subprocess_exec
    children = []

    async def spawn(*args, **kwargs):
        process = await original(
            sys.executable,
            "-c",
            "import signal,time;signal.signal(signal.SIGTERM,signal.SIG_IGN);time.sleep(30)",
            **kwargs,
        )
        children.append(process)
        return process

    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)
    monkeypatch.setattr(recording_module, "START_SECONDS", 0.1)
    monkeypatch.setattr(recording_module, "STOP_SECONDS", 0.02)
    worker, _ = small_worker()
    baseline = recording_module._WORKERS
    with pytest.raises(TimeoutError):
        await worker.start()
    assert children[0].returncode == -signal.SIGKILL
    assert not Path(f"/proc/{children[0].pid}").exists()
    assert baseline == recording_module._WORKERS and not worker.pending_resources


@pytest.mark.asyncio
@pytest.mark.parametrize("response", [b"\0\0", struct.pack("!I", 64) + b"S", b"\xff" * 4])
async def test_incomplete_or_oversized_native_response_has_finite_retirement(monkeypatch, response):
    original = asyncio.create_subprocess_exec
    children = []

    async def spawn(*args, **kwargs):
        program = (
            "import sys,time;"
            "n=int.from_bytes(sys.stdin.buffer.read(4),'big');"
            "sys.stdin.buffer.read(n);"
            f"sys.stdout.buffer.write({response!r});"
            "sys.stdout.buffer.flush();time.sleep(30)"
        )
        process = await original(sys.executable, "-c", program, **kwargs)
        children.append(process)
        return process

    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)
    monkeypatch.setattr(recording_module, "START_SECONDS", 0.1)
    worker, _ = small_worker()
    started = asyncio.get_running_loop().time()
    try:
        with pytest.raises((TimeoutError, RecordingError)):
            await worker.start()
        assert asyncio.get_running_loop().time() - started < 1
        assert children[0].returncode is not None
        assert not Path(f"/proc/{children[0].pid}").exists()
        assert not worker.pending_resources
    finally:
        await worker.close()


@pytest.mark.asyncio
async def test_failed_reap_keeps_accounting_and_global_retry_ownership(monkeypatch):
    baseline = recording_module._WORKERS
    owned_before = set(recording_module._OWNED)
    worker, _ = small_worker()
    await worker.start()
    process = worker._process
    wait, terminate, kill = process.wait, process.terminate, process.kill

    async def stalled_wait():
        await asyncio.sleep(60)

    monkeypatch.setattr(process, "wait", stalled_wait)
    monkeypatch.setattr(process, "terminate", lambda: None)
    monkeypatch.setattr(process, "kill", lambda: None)
    monkeypatch.setattr(recording_module, "STOP_SECONDS", 0.01)
    try:
        with pytest.raises(RecordingError) as error:
            await worker.close()
        assert error.value.code == "cleanup_pending"
        assert worker in recording_module._OWNED and worker.pending_resources
        assert baseline + 1 == recording_module._WORKERS
        # A second failed retry cannot release or double-count a live process.
        with pytest.raises(RecordingError) as error:
            await retire_recording_workers()
        assert error.value.code == "cleanup_pending"
        assert baseline + 1 == recording_module._WORKERS
        assert owned_before | {worker} == recording_module._OWNED
    finally:
        monkeypatch.setattr(process, "wait", wait)
        monkeypatch.setattr(process, "terminate", terminate)
        monkeypatch.setattr(process, "kill", kill)
        await retire_recording_workers()
    assert process.returncode is not None and not worker.pending_resources
    assert baseline == recording_module._WORKERS
    assert owned_before == recording_module._OWNED


@pytest.mark.asyncio
async def test_cancellation_of_stalled_input_joins_worker_before_return(monkeypatch):
    worker, source = small_worker()
    await worker.start()
    pid = worker.pid
    entered = asyncio.Event()

    async def stalled():
        entered.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(worker._process.stdin, "drain", stalled)
    task = asyncio.create_task(worker.feed(sample(source[0][0], 0, 0)))
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert worker.pid is None and not worker.pending_resources
    assert not Path(f"/proc/{pid}").exists()


@pytest.mark.asyncio
async def test_late_spawn_remains_owned_until_closed_and_reaped(monkeypatch):
    original = asyncio.create_subprocess_exec
    entered, release = asyncio.Event(), asyncio.Event()
    children = []

    async def delayed(*args, **kwargs):
        entered.set()
        await release.wait()
        process = await original(*args, **kwargs)
        children.append(process)
        return process

    monkeypatch.setattr(asyncio, "create_subprocess_exec", delayed)
    monkeypatch.setattr(recording_module, "STOP_SECONDS", 0.01)
    worker, _ = small_worker()
    start = asyncio.create_task(worker.start())
    await entered.wait()
    try:
        with pytest.raises(RecordingError) as error:
            await worker.close()
        assert error.value.code == "cleanup_pending" and worker in recording_module._OWNED
        release.set()
        with pytest.raises(RecordingError):
            await start
        await worker.close()
    finally:
        release.set()
        if not start.done():
            start.cancel()
            with contextlib.suppress(BaseException):
                await start
        await worker.close()
    assert children[0].returncode is not None and not worker.pending_resources


@pytest.mark.asyncio
async def test_native_startup_qualification_never_retires_an_unrelated_active_job():
    worker, _ = small_worker()
    try:
        await worker.start()
        pid = worker.pid
        assert (await recording_capabilities()).ready
        assert worker.pid == pid and worker.pending_resources
    finally:
        await worker.close()


@pytest.mark.parametrize(
    "changes", [{"bitrate_mode": "cbr"}, {"sample_rate": 8000}, {"channels": 2}, {"bit_rate": True}]
)
def test_unqualified_audio_modes_and_parameters_reject(changes):
    with pytest.raises(RecordingError):
        RecordingAudioConfiguration(**changes)
