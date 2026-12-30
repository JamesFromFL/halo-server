"""Live UDP refusal recovery using synthetic endpoints on loopback."""

import asyncio
import errno
import logging
import socket
import threading
import time
from contextlib import asynccontextmanager
from uuid import uuid4

import pytest
from aiortc.rtp import RtcpRrPacket
from test_homekit_audio import AUDIO, CopyAudio, crypto, prepared_audio, until
from test_homekit_controller import configured
from test_homekit_live import CONFIG, DeferredAdapter, Handle, native_crypto
from test_homekit_live_recovery import prepare

from halo_server.media.homekit_live import HomeKitLiveManager


@asynccontextmanager
async def live():
    manager, controller, identity, _, video, audio = await prepared_audio(audio_factory=CopyAudio)
    try:
        await manager.start(controller.boot, controller.scope, identity, CONFIG, audio_config=AUDIO)
        session = manager._sessions[identity]
        yield manager, controller, session, video, audio
    finally:
        await manager.close()
        video.close()
        audio.close()


async def send(manager, session, track):
    if track == "audio":
        await session.audio._send(b"audio")
    else:
        await manager._send(session, b"video")


async def refuse_for(manager, session, track, duration, *, heartbeat=None):
    start = time.monotonic()
    while not session.retired and time.monotonic() - start < duration:
        await send(manager, session, track)
        if heartbeat:
            heartbeat()
        await asyncio.sleep(min(0.02, max(0, start + duration - time.monotonic())))
    elapsed = time.monotonic() - start
    logging.info("%s refusal %.3f s, retired=%s", track, elapsed, session.retired)
    return elapsed


@pytest.mark.parametrize("track", ["audio", "video"])
@pytest.mark.parametrize("duration", [0.03, 0.5])
async def test_temporary_port_refusal_keeps_live_delivery(track, duration):
    async with live() as (manager, controller, session, video, audio):
        endpoint = audio if track == "audio" else video
        port = endpoint.getsockname()
        endpoint.close()
        await refuse_for(manager, session, track, duration)
        assert not session.retired
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as recovered:
            recovered.bind(port)
            recovered.setblocking(False)
            await send(manager, session, track)
            assert (
                await asyncio.wait_for(asyncio.get_running_loop().sock_recv(recovered, 128), 0.5)
                == track.encode()
            )
            # Silence alone after an isolated refusal is not repeated refusal.
            await asyncio.sleep(1.05)
            assert session.state == "active" and not session.retired and controller.opens == 1
            assert session.metrics.snapshot()["counters"]["receiver_refusals"] > 0


@pytest.mark.parametrize("track", ["audio", "video"])
async def test_persistent_refusal_closes_normally_despite_unauthenticated_packets(track):
    async with live() as (manager, _, session, video, audio):
        endpoint, other, port = (
            (audio, video, session.prepared.port)
            if track == "audio"
            else (video, audio, session.audio.prepared.port)
        )
        endpoint.close()
        fake = bytes(RtcpRrPacket(500))
        elapsed = await refuse_for(
            manager, session, track, 1.6, heartbeat=lambda: other.sendto(fake, ("127.0.0.1", port))
        )
        assert session.retired and 0.95 <= elapsed <= 1.5
        assert session.terminal["reason"] == "receiver_closed"
        assert session.terminal["error_code"] == "none"
        await until(lambda: not manager.pending_resources)
        assert manager.cleanup_failures == 0


@pytest.mark.parametrize("track", ["audio", "video"])
async def test_authenticated_report_on_other_track_resets_refusal(track):
    async with live() as (manager, controller, session, video, audio):
        endpoint, other, port, peer = (
            (audio, video, session.prepared.port, native_crypto(500))
            if track == "audio"
            else (video, audio, session.audio.prepared.port, crypto(500))
        )
        endpoint.close()
        await refuse_for(manager, session, track, 0.6)
        assert not session.retired
        before = session.last_feedback
        other.sendto(peer.protect_rtcp(bytes(RtcpRrPacket(500))), ("127.0.0.1", port))
        await until(lambda: session.last_feedback > before)
        await refuse_for(manager, session, track, 0.6)
        assert not session.retired
        await manager.stop(controller.boot, controller.scope, session.identity)
        assert session.terminal["reason"] == "stop_request"


@pytest.mark.parametrize("track", ["audio", "video"])
async def test_refusal_on_send_retries_same_datagram_without_counting_a_failed_attempt(
    track, monkeypatch
):
    async with live() as (manager, _, session, video, audio):
        outgoing = session.socket if track == "video" else session.audio.socket
        endpoint = video if track == "video" else audio
        original = socket.socket.send
        calls = []

        def transient(sock, data):
            if sock is outgoing:
                calls.append(data)
                if len(calls) == 1:
                    raise ConnectionRefusedError(errno.ECONNREFUSED, "refused")
            return original(sock, data)

        monkeypatch.setattr(socket.socket, "send", transient)
        await send(manager, session, track)
        assert len(calls) == 2 and calls[0] is calls[1]
        assert endpoint.recv(128) == track.encode() and not session.retired


async def test_reopen_during_refused_receiver_close_waits_only_for_earlier_owner():
    async with live() as (manager, controller, session, video, audio):
        boot, scope, handle = controller.boot, controller.scope, controller.handle
        handle.close_entered, handle.close_release = asyncio.Event(), asyncio.Event()
        audio.close()
        try:
            elapsed = await refuse_for(manager, session, "audio", 1.6)
            assert session.retired and 0.95 <= elapsed <= 1.5
            await asyncio.wait_for(handle.close_entered.wait(), 1)
            second = str(uuid4())
            start = time.monotonic()
            pending = asyncio.create_task(prepare(manager, boot, scope, video, second))
            await asyncio.sleep(1.5)
            assert controller.opens == 1 and not handle.closed
            handle.close_release.set()
            await asyncio.wait_for(pending, 0.5)
            assert handle.closed and session.identity not in manager._sessions
            controller.handle = Handle()
            await manager.start(boot, scope, second, CONFIG)
            logging.info("Reopened after %.3f s", time.monotonic() - start)
            assert controller.opens == 2
        finally:
            handle.close_release.set()


async def test_grace_expiring_between_prepare_and_start_joins_same_camera_close():
    controller, backend, boot, (scope,) = await configured(1)
    manager = HomeKitLiveManager(controller, adapter_factory=DeferredAdapter)
    receiver = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    receiver.bind(("127.0.0.1", 0))
    first, second = str(uuid4()), str(uuid4())
    entered, release = threading.Event(), threading.Event()
    try:
        await prepare(manager, boot, scope, receiver, first)
        await manager.start(boot, scope, first, CONFIG)
        old = manager._sessions[first]
        resource = backend.resources[0]
        close = resource.close

        def delayed_close():
            entered.set()
            assert release.wait(5)
            close()

        resource.close = delayed_close
        manager._receiver_refused(old, "video_feedback")
        await prepare(manager, boot, scope, receiver, second)
        assert not old.retired
        old.refusal_since -= 1
        manager._receiver_refused(old, "video_feedback")
        assert await asyncio.to_thread(entered.wait, 1)
        pending = asyncio.create_task(manager.start(boot, scope, second, CONFIG))
        await asyncio.sleep(0.1)
        release.set()
        await asyncio.wait_for(pending, 1)
        assert resource.closed and manager._sessions[second].state == "active"
    finally:
        release.set()
        await manager.close()
        await controller.detach()
        receiver.close()
