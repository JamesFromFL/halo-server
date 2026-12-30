"""Real Ring SDK close behavior on a loopback-only signaling socket."""

import asyncio
import logging
import time
from contextlib import asynccontextmanager
from functools import partial
from types import SimpleNamespace

import pytest
from aiohttp import ClientSession, web
from ring_doorbell import doorbot
from test_media_session import SPS_PPS_IDR, FakeClock
from test_media_source_budget import LIVE, SubmittedClient, camera
from test_ring_media import FakeDevice, install_media_fakes

from halo_server.media import ring_media
from halo_server.media.session import CameraMediaSession
from halo_server.media.source_budget import SourceBudget, SourceBudgetExceeded
from halo_server.media.supervisor import supervise_receiver


@asynccontextmanager
async def loopback_signaling(handler):
    async def accept(request):
        connection = web.WebSocketResponse()
        await connection.prepare(request)
        await handler(connection, request.transport)
        return connection

    app = web.Application()
    app.router.add_get("/", accept)
    runner = web.AppRunner(app)
    await runner.setup()
    try:
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        url = f"ws://127.0.0.1:{runner.addresses[0][1]}/"
        async with ClientSession() as client:
            yield client, url
    finally:
        await runner.cleanup()


class LoopClient:
    def __init__(self):
        self.loop = asyncio.get_running_loop()
        self.submissions = []

    def submit(self, coroutine):
        future = asyncio.run_coroutine_threadsafe(coroutine, self.loop)
        self.submissions.append(future)
        return future


@pytest.mark.asyncio
async def test_real_sdk_lost_signaling_during_close_can_reopen_within_thirty_seconds(monkeypatch):
    """Drop all replies to a real websocket close, then restore service."""
    sockets = []
    transports = []
    callbacks = {}
    offered = asyncio.Event()
    restored = asyncio.Event()

    async def server(connection, transport):
        await connection.receive_json()
        if not restored.is_set():
            transport.pause_reading()
            offered.set()
            await restored.wait()
            transport.resume_reading()
        else:
            offered.set()
        await connection.receive()

    class LocalRing:
        devices_data = {
            "doorbots": {1: {"id": 1, "description": "Fixture", "kind": "doorbell_pro_2"}}
        }

        async def async_query(self, *_args, **_kwargs):
            return SimpleNamespace(json=lambda: {"ticket": "fixture"})

    async with loopback_signaling(server) as (http, url):

        async def local_connect(*_args, **_kwargs):
            connection = await http.ws_connect(url)
            transports.append(connection._conn.transport)
            sockets.append(connection)
            return connection

        def receiver(device, *_args, **kwargs):
            # Keep the SDK, signaling, stop and reservation paths. Only
            # physical capture/codec callbacks are replaced in this test.
            return ring_media.RingStreamReceiver(
                device,
                None,
                on_source_open=kwargs["on_source_open"],
                on_encoded_video=kwargs["on_encoded_video"],
                decode_video=False,
            )

        def install(_receiver, kind, callback, **_kwargs):
            callbacks[kind] = callback

        monkeypatch.setattr(ring_media, "install_encoded_frame_adapter", install)
        LocalRing.auth = SimpleNamespace(session=SimpleNamespace(ws_connect=local_connect))
        device = doorbot.RingDoorBell(LocalRing(), 1)
        monkeypatch.setattr(device, "get_ice_servers", lambda: [])
        peer = install_media_fakes(monkeypatch)
        client = LoopClient()
        session = CameraMediaSession(
            client,
            device,
            legacy_audio_enabled=False,
            receiver_supervisor=partial(supervise_receiver, receiver_factory=receiver),
        )
        try:
            first = session.acquire(LIVE)
            await asyncio.wait_for(offered.wait(), 3)
            old_video = callbacks["video"]
            assert old_video(SPS_PPS_IDR, 90000)
            assert session.snapshot().buffer_ready
            close_start = time.monotonic()
            await asyncio.to_thread(session.release, first.id)
            logging.info(
                "Unresponsive signaling close after %.6f s", time.monotonic() - close_start
            )
            assert peer.closed
            assert sockets[0].closed and transports[0].is_closing()
            assert session.receiver_retired
            offered.clear()
            start = time.monotonic()
            restored.set()
            next_view = session.acquire(LIVE)
            await asyncio.wait_for(offered.wait(), 3)
            assert not old_video(SPS_PPS_IDR, 180000)
            assert callbacks["video"](SPS_PPS_IDR, 180000)
            assert session.snapshot().buffer_ready
            elapsed = time.monotonic() - start
            logging.info("Replacement SDK offer after %.6f s", elapsed)
            assert elapsed < 30
            assert len(sockets) == 2
            await asyncio.to_thread(session.release, next_view.id)
            assert session.receiver_retired
        finally:
            restored.set()
            await asyncio.to_thread(session.stop_all)
            await asyncio.gather(*(socket.close() for socket in sockets), return_exceptions=True)


@pytest.mark.asyncio
async def test_cancelled_proxy_never_overlaps_a_still_running_receiver():
    clock = FakeClock()
    budget, client = SourceBudget(clock=clock), LoopClient()
    opened, closing, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    active = set()
    maximum = 0

    class Receiver:
        def __init__(self, *_args, **_kwargs):
            pass

        async def receive(self, stop):
            nonlocal maximum
            active.add(self)
            maximum = max(maximum, len(active))
            opened.set()
            try:
                while not stop.is_set():
                    await asyncio.sleep(0.01)
            except asyncio.CancelledError:
                closing.set()
                await release.wait()
                raise
            finally:
                active.remove(self)

    supervisor = partial(supervise_receiver, receiver_factory=Receiver)
    session, _ = camera(clock, budget, client=client, supervisor=supervisor)
    replacement, _ = camera(clock, budget, client=client, supervisor=supervisor)
    try:
        session.acquire(LIVE)
        await asyncio.wait_for(opened.wait(), 1)
        opened.clear()
        client.submissions[0].cancel()
        await asyncio.wait_for(closing.wait(), 1)
        clock.value = 60
        with pytest.raises(SourceBudgetExceeded, match="source_cleanup_pending"):
            replacement.acquire(LIVE)
        assert len(client.submissions) == 1
        release.set()
        async with asyncio.timeout(1):
            while active:
                await asyncio.sleep(0.005)
        clock.value = 90
        replacement.acquire(LIVE)
        await asyncio.wait_for(opened.wait(), 1)
        assert maximum == 1
    finally:
        release.set()
        await asyncio.to_thread(session.stop_all)
        await asyncio.to_thread(replacement.stop_all)


@pytest.mark.asyncio
async def test_uncertain_orphan_cannot_exhaust_shared_hourly_allowance():
    clock, client = FakeClock(), SubmittedClient()
    budget = SourceBudget(clock=clock, total_seconds_per_hour=600)
    session, _ = camera(clock, budget, client=client)
    session.acquire(LIVE)
    coroutine, future = client.submissions[0]
    coroutine.close()
    future.cancel()
    clock.value = 29
    with pytest.raises(SourceBudgetExceeded, match="source_total_time_limit"):
        budget.reserve("2")
    clock.value = 31
    other = budget.reserve("2")
    assert other.deadline - clock.value == 570  # Charge no more than the quarantine.
    budget.release(other)
    session.stop_all()


@pytest.mark.asyncio
async def test_transient_abort_error_retries_exact_socket_in_background(monkeypatch):
    peer = install_media_fakes(monkeypatch)
    stop = asyncio.Event()
    attempts = 0

    class Transport:
        def abort(self):
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise OSError("temporary")

        def is_closing(self):
            return attempts >= 2

    async def stall():
        await asyncio.Event().wait()

    async def generated(identity, _notify):
        socket = device._webrtc_streams[identity].websocket
        socket._conn = SimpleNamespace(transport=Transport())
        socket.close = stall
        stop.set()

    device = FakeDevice(on_generate=generated)
    monkeypatch.setattr(ring_media, "RECEIVER_CLOSE_TIMEOUT", 0.01)
    receiver = ring_media.RingStreamReceiver(device, None)
    await asyncio.wait_for(receiver.receive(stop), 2)
    assert attempts == 2 and peer.closed
    assert len(device.closed_sessions) == 1


@pytest.mark.asyncio
async def test_blocked_peer_close_stops_each_owned_ice_transport_once(monkeypatch):
    peer = install_media_fakes(monkeypatch)
    stop = asyncio.Event()
    retired = []

    class Ice:
        async def stop(self):
            retired.append(self)

    def transceiver(ice):
        return SimpleNamespace(receiver=SimpleNamespace(transport=SimpleNamespace(transport=ice)))

    video, audio = Ice(), Ice()
    peer.getTransceivers = lambda: [transceiver(video), transceiver(audio), transceiver(video)]

    async def hang():
        await asyncio.Event().wait()

    async def generated(_identity, _notify):
        stop.set()

    peer.close = hang
    monkeypatch.setattr(ring_media, "RECEIVER_CLOSE_TIMEOUT", 0.01)
    receiver = ring_media.RingStreamReceiver(FakeDevice(on_generate=generated), None)
    await asyncio.wait_for(receiver.receive(stop), 2)
    assert len(retired) == 2 and set(retired) == {video, audio}
