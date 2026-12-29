"""Actual HAP encrypted HDS -> private IPC/bulk -> cold event-driven recording."""

import asyncio
import io
import json
from array import array
from dataclasses import replace
from fractions import Fraction
from pathlib import Path
from uuid import uuid4

import av
import pytest
from test_homekit_bridge import ADAPTER, NODE
from test_homekit_broker import setup_broker
from test_homekit_recording_composed import Resource, encoded_audio, encoded_video

from halo_server.homekit.broker import RecordingEvent
from halo_server.homekit.models import MediaScope
from halo_server.homekit.recording_settings import (
    CameraRecordingSettings,
    RecordingPreferences,
    RecordingSettingsStore,
    configuration_from_wire,
)
from halo_server.homekit.runtime import HomeKitRuntime
from halo_server.media.buffer import EncodedPacket, MediaStreamKind
from halo_server.media.homekit_recording import HomeKitRecordingManager
from halo_server.media.mp4 import inspect_fragment, inspect_init
from halo_server.media.opus import OriginalOpusBuffer
from halo_server.media.recording import _OWNED
from halo_server.media.recording_capture import RecordingCaptureManager, RecordingSourceBuffer
from halo_server.media.recording_policy import RecordingAuthority, RecordingPolicyOwner

SCENARIO = Path(__file__).with_name("fixtures").joinpath("homekit-recording-s12.mjs").read_text()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mode,audio_offset_ms",
    [
        pytest.param("video", 0, id="video"),
        pytest.param("audio", 0, id="audio"),
        pytest.param("shutdown", 0, id="shutdown"),
        pytest.param("privacy", 0, id="privacy"),
        pytest.param("delayed", 0, id="delayed"),
        pytest.param("audio", 1, id="audio-offset-1ms"),
        pytest.param("delayed", 1, id="delayed-offset-1ms"),
        pytest.param("audio-tail", 0, id="audio-ends-at-final-idr"),
        pytest.param("audio-loss", 1, id="isolated-opus-loss"),
    ],
)
async def test_native_cold_recording_through_real_HAP_HDS_and_private_channels(
    tmp_path, mode, audio_offset_ms
):
    audio_ends_at_idr = mode == "audio-tail"
    audio_loss = mode == "audio-loss"
    if audio_ends_at_idr or audio_loss:
        mode = "audio"
    delayed = mode == "delayed"
    audio = mode == "audio" or delayed
    broker, old_boot, _, service, client, _ = await setup_broker(tmp_path)
    await broker.retired(old_boot)
    loop = asyncio.get_running_loop()
    source, original = RecordingSourceBuffer(), OriginalOpusBuffer()
    if delayed:
        video, sps, pps = encoded_video(width=1920, height=1080, frames=145, gop=60)
        assert [i for i, packet in enumerate(video) if packet.is_keyframe] == [0, 60, 120]
        opus = encoded_audio(frames=490, audible=True)
    elif audio_ends_at_idr:
        # Finish the source before the broker's quiet deadline. Flush adds
        # an extra Opus packet, so select exactly four seconds of audio.
        video, sps, pps = encoded_video(frames=61)
        assert video[-1].is_keyframe
        opus = encoded_audio(frames=200, audible=True)[:200]
    else:
        video, sps, pps = encoded_video()
        opus = encoded_audio() if audio else []
    resources, opened_configurations = [], []

    async def acquire(scope, *, admission, warm=False):
        assert admission() and not warm and not resources
        if delayed:
            await asyncio.sleep(6.1)
            assert admission()
        resource = Resource(source, original, sps, pps, loop.time())
        resources.append(resource)
        return resource

    broker.backend.acquire_recording = acquire
    captures = RecordingCaptureManager(service.homekit)
    manager = HomeKitRecordingManager(service.homekit, capture_manager=captures)
    await manager.qualify()
    assert manager.ready
    actual_open = manager.open

    async def observe_open(*args, **kwargs):
        opened_configurations.append(args[3])
        assert kwargs["allow_reduced"] is True
        return await actual_open(*args, **kwargs)

    manager.open = observe_open
    scope = broker.backend.inventory().cameras[0].scope
    accessory = str(uuid4())
    store = RecordingSettingsStore(tmp_path / "recording.json")
    saved = store.update(
        lambda value: replace(
            value,
            entries=(CameraRecordingSettings(scope.profile_id, "42", accessory, owner_warm=True),),
        )
    )
    assert saved.revision == 1

    def authority(scope):
        row = store.load().camera(scope.profile_id, scope.camera_id)
        return RecordingAuthority(
            row.preferences.active,
            row.preferences.audio_active,
            row.preferences.configuration,
            row.owner_warm,
            True,
        )

    owner = RecordingPolicyOwner(service.homekit, authority)
    broker.recording_manager, broker.recording_policy = manager, owner
    broker._recording_authority = authority
    event = [None]
    broker._recording_event = lambda scope: event[0]
    prepared, outcome, stalled = loop.create_future(), loop.create_future(), loop.create_future()

    trace = []

    async def request(message):
        if message["kind"] == "recording_settings_update":
            data = message["payload"]
            service.homekit.validate_selected_scope(broker.boot_id, MediaScope(**data["scope"]))
            prefs = RecordingPreferences(
                data["active"], data["audio_active"], configuration_from_wire(data["configuration"])
            )
            saved = store.set_hap_preferences(
                scope.profile_id,
                "42",
                accessory,
                prefs,
                expected_preferences_revision=data["expected_revision"],
            )
            await owner.refresh(broker.boot_id)
            return {
                "scope": data["scope"],
                "accepted": True,
                "code": "ok",
                "revision": saved.camera(scope.profile_id, "42").preferences_revision,
            }
        payload = await broker.request(message)
        trace.append(
            {
                "kind": message["kind"],
                "sequence": message["payload"].get("sequence"),
                "status": payload.get("status"),
                "code": payload.get("code"),
            }
        )
        if message["kind"] == "recording_next" and payload.get("status") == "rejected":
            job = broker._recording_jobs.get(message["payload"]["job_id"])
            delivery = job.delivery if job is not None else None
            if delivery is not None:
                outgoing = delivery.prepared._state
                trace[-1]["prior_delivery"] = {
                    "retirement_complete": delivery.prepared.retirement_complete,
                    "normal_result": outgoing.normal_result,
                    "wire_done": outgoing.wire_done.done(),
                    "source_closed": outgoing.source_closed,
                    "cleanup_failed": outgoing.cleanup_failed,
                }
        (tmp_path / "rpc.json").write_text(json.dumps(trace, indent=2))
        if message["kind"] == "policy_update":
            await owner.refresh(broker.boot_id)
        return payload

    async def ready(boot):
        await broker.ready(boot)
        await owner.ready(boot)

    async def retired(boot):
        service.homekit.fence()
        await owner.retired(boot)
        await manager.retired(boot)
        await broker.retired(boot)

    async def notice(message):
        if message["kind"] != "status":
            await broker.notice(message)
            return
        reason = message["payload"]["reason"]
        if reason == "settings-ready" and not prepared.done():
            prepared.set_result(None)
        elif reason == "stalled" and not stalled.done():
            stalled.set_result(None)
        elif not outcome.done():
            outcome.set_result(reason)

    root = Path(__file__).parents[1]
    script = SCENARIO
    for name, value in {
        "__ROOT__": ADAPTER.as_uri(),
        "__HAP__": (
            root / "homekit-adapter/node_modules/@homebridge/hap-nodejs/dist/index.js"
        ).as_uri(),
        "__GUARD__": str(root / "homekit-adapter/test/network-guard.cjs"),
        "__NETWORK__": str(tmp_path / "network.json"),
        "__MODE__": mode,
        "__OUTPUT__": str(tmp_path),
    }.items():
        script = script.replace(name, json.dumps(value))
    entry = tmp_path / "recording.mjs"
    entry.write_text(script)
    runtime = HomeKitRuntime(
        NODE,
        entry,
        build_id="native-recording-hds-fixture",
        on_ready=ready,
        on_request=request,
        on_replied=broker.replied,
        on_notice=notice,
        on_retired=retired,
        max_restarts=0,
    )
    broker.runtime = runtime
    try:
        await asyncio.wait_for(runtime.start(), 4)
        await asyncio.wait_for(prepared, 4)
        current = service.homekit.inventory().cameras[0].scope
        assert owner.status(current).state == "waiting_for_event" and not resources
        now = loop.time()
        # The delayed synthetic event spans acquisition and a full GOP. Its
        # opening credit remains short, and the broker ends on quiet + postroll.
        event[0] = RecordingEvent(1, now, now + (13 if delayed else 4))
        owner.offer(broker.boot_id, current, event[0], expires=now + 4)
        assert not resources
        await runtime.send("status", {"state": "ready", "reason": "event-ready"})
        async with asyncio.timeout(10 if delayed else 3):
            while not resources:
                await asyncio.sleep(0.001)
        base, audio_cursor = loop.time() + 0.01, 0
        audio_start = base + audio_offset_ms / 1000
        for index, packet in enumerate(video):
            receipt = base + index / 15
            await asyncio.sleep(max(0, receipt - loop.time()))
            source.append(
                EncodedPacket(
                    index + 1,
                    MediaStreamKind.VIDEO,
                    bytes(packet),
                    index * 6000,
                    receipt,
                    capture_epoch=1,
                )
            )
            if audio:
                while audio_cursor < len(opus) and audio_cursor / 50 <= index / 15:
                    if audio_loss and audio_cursor == 87:
                        audio_cursor += 1
                        continue
                    original.append_audio(
                        opus[audio_cursor],
                        audio_cursor * 960,
                        received_at=audio_start + audio_cursor / 50,
                    )
                    audio_cursor += 1
            if mode in {"shutdown", "privacy"} and stalled.done():
                break
            if outcome.done() and outcome.result() != "done":
                pytest.fail(outcome.result())
        if mode == "shutdown":
            completed, _ = await asyncio.wait(
                (stalled, outcome), timeout=4, return_when=asyncio.FIRST_COMPLETED
            )
            assert stalled in completed, outcome.result() if outcome.done() else "no stalled media"
        else:
            assert await asyncio.wait_for(outcome, 8) == "done"
        process = runtime._process
        await asyncio.wait_for(runtime.stop(), 8)
        assert process.returncode == 0
        assert json.loads((tmp_path / "network.json").read_text())["attempts"] == []
        assert opened_configurations and opened_configurations[0].video.max_bit_rate == 2000
        assert opened_configurations[0].i_frame_interval_ms == (4000 if delayed else 1000)
        assert (opened_configurations[0].audio is not None) == audio
        assert (
            not manager.pending_resources
            and not captures.pending_resources
            and not broker.recording_resources
        )
        assert len(resources) == 1
        assert not service.homekit.pending_resources and all(
            resource.closed for resource in resources
        )
        assert not _OWNED
        if mode in {"video", "audio", "delayed"}:
            summary = broker.recording_trace.snapshot(current)
            assert summary["end_reason"] == "quiet" and not summary["active"]
            assert summary["stages"]["final"]["count"] == 1
            assert summary["stages"]["hds"]["outcome"] == "acknowledged"
            assert summary["failure_code"] is None and len(summary["trace_id"]) == 12
            offsets = summary["timings_ms"]
            # This peer invokes the recording delegate without a Ring push or
            # motion characteristic write. Don't infer either from an ACK.
            assert (
                offsets["push_received"]
                is offsets["motion_sent"]
                is offsets["motion_applied"]
                is None
            )
            assert 0 <= offsets["request"] <= offsets["request_received"]
            assert (
                offsets["request_received"] <= offsets["source_ready"] <= offsets["first_fragment"]
            )
            assert offsets["first_idr"] == summary["video_delay_ms"]
            assert offsets["first_audio"] == summary["audio_delay_ms"]
            assert offsets["first_fragment"] <= offsets["final_fragment"] <= offsets["released"]
            assert offsets["acknowledged"] >= offsets["final_fragment"]
            assert summary["history_ready"] is False and summary["prebuffer_ms"] == 0
            assert summary["video_delay_ms"] >= 0
            assert (summary["audio_delay_ms"] is not None) == audio
            packets = [path.read_bytes() for path in sorted(tmp_path.glob("packet-*.mp4"))]
            assert len(packets) >= 3
            movie = inspect_init(packets[0], audio=audio)
            if delayed:
                selected = opened_configurations[0].video
                assert (selected.width, selected.height, selected.fps) == (1920, 1080, 15)
                assert len(packets) >= 4
                assert summary["video_delay_ms"] >= 6100 and summary["audio_delay_ms"] >= 6100
                assert summary["stages"]["source"]["outcome"] == "ready"
                assert summary["stages"]["stop"]["outcome"] == "released"
                assert summary["stages"]["hds"]["count"] == 1
                assert summary["stages"]["fragment"]["count"] == len(packets) - 1
                assert summary["elapsed_ms"] < 30_000
                hds = json.loads((tmp_path / "hds.json").read_text())
                assert hds["eos"] and hds["packets"] == len(packets)
                assert hds["encryptedFrames"] > hds["packets"]
            for fragment in packets[1:]:
                assert 0 < inspect_fragment(fragment, movie).duration_seconds <= 4
                with av.open(io.BytesIO(packets[0] + fragment)) as container:
                    assert bool(container.streams.audio) == audio
                    count = 0
                    for frame in container.decode(video=0):
                        assert count or frame.key_frame
                        assert not frame.is_corrupt
                        if delayed:
                            assert (frame.width, frame.height) == (1920, 1080)
                        count += 1
                    assert count
            movie_bytes = b"".join(packets)
            if audio_ends_at_idr:
                hds = json.loads((tmp_path / "hds.json").read_text())
                assert hds["eos"] and hds["packets"] == len(packets)
                with av.open(io.BytesIO(movie_bytes)) as container:
                    samples = [p for p in container.demux() if p.size]
                    pictures = [p for p in samples if p.stream.type == "video"]
                    sound = [p for p in samples if p.stream.type == "audio"]
                    assert len(pictures) == 61
                    assert pictures[-1].pts * pictures[-1].time_base == 4
                    assert (sound[-1].pts + sound[-1].duration) * sound[-1].time_base == 4
            if audio:
                # Check the actual timestamps delivered over HDS, allowing for
                # the AAC encoder's 1024-sample priming packet.
                starts = {}
                with av.open(io.BytesIO(movie_bytes)) as container:
                    for packet in container.demux():
                        kind = packet.stream.type
                        if packet.size and kind not in starts:
                            priming = 1024 if kind == "audio" else 0
                            starts[kind] = (packet.pts + priming) * packet.time_base
                            if len(starts) == 2:
                                break
                assert starts["audio"] - starts["video"] == Fraction(audio_offset_ms, 1000)
            with av.open(io.BytesIO(movie_bytes)) as container:
                if audio:
                    sound = list(container.decode(audio=0))
                    assert sound
                    if delayed:
                        assert all(
                            f.sample_rate == 24000 and f.format.name == "fltp" for f in sound
                        )
                        # Exclude codec priming and padding. Verify the generated
                        # 550 Hz tone survives, rather than accepting any noise.
                        tone = array("f")
                        assert len(sound) > 182
                        for frame in sound[1:-1]:
                            samples = array("f", bytes(frame.planes[0])[: 4 * frame.samples])
                            assert 0.05 < max(map(abs, samples)) < 1
                            tone.extend(samples)
                        cycles = sum(a < 0 <= b for a, b in zip(tone, tone[1:], strict=False))
                        assert 545 < 24000 * cycles / len(tone) < 555
        if mode == "privacy":
            assert store.load().camera(scope.profile_id, "42").preferences.active is False
    finally:
        await runtime.stop()
        await owner.close()
        await manager.close()
        await service.homekit.close()
