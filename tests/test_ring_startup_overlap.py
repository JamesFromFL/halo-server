"""Verify one Ring startup with synthetic signaling and local sockets only."""

import asyncio
import logging
import threading
import time
from types import SimpleNamespace

import pytest
from aioice import ice
from aiortc.sdp import SessionDescription
from ring_doorbell import doorbot, webrtcstream
from test_media_cleanup_recovery import LoopClient, loopback_signaling
from test_ring_media import install_media_fakes

from halo_server.media import ring_media
from halo_server.media.leases import LeasePurpose
from halo_server.media.session import CameraMediaSession
from halo_server.media.source_budget import SourceBudget


class FixtureRing:
    devices_data = {"doorbots": {1: {"id": 1, "description": "Fixture", "kind": "doorbell_pro_2"}}}

    def __init__(self, step):
        self.step = step
        self.requests = 0
        self.auth = SimpleNamespace(session=SimpleNamespace())

    async def async_query(self, endpoint, **kwargs):
        assert endpoint == webrtcstream.RTC_STREAMING_TICKET_ENDPOINT
        assert kwargs == {"method": "POST", "base_uri": webrtcstream.APP_API_URI}
        self.requests += 1
        await self.step("ticket")
        return SimpleNamespace(json=lambda: {"ticket": "fixture"})


class Socket:
    def __init__(self, send):
        self.send_json = send
        self.closed = asyncio.Event()
        self.reader = None

    def __aiter__(self):
        return self

    async def __anext__(self):
        self.reader = asyncio.current_task()
        await self.closed.wait()
        raise StopAsyncIteration

    async def close(self):
        self.closed.set()


async def test_offer_gathers_addresses_during_one_loopback_connection(monkeypatch, caplog):
    """Both real ICE transports must finish before the single live_view message."""
    caplog.set_level(logging.INFO, ring_media.__name__)
    start, finish = {}, {}
    stop, offered = threading.Event(), asyncio.Event()
    sockets, messages, transports = [], [], []

    async def step(name):
        start.setdefault(name, time.monotonic())
        await asyncio.sleep(0.2)
        finish[name] = time.monotonic()

    async def local_stun(protocol, _server):
        transports.append(protocol.transport)
        await step("gather")
        local = protocol.local_candidate
        return ice.Candidate(
            foundation=ice.candidate_foundation("srflx", "udp", local.host),
            component=local.component,
            transport=local.transport,
            priority=ice.candidate_priority(local.component, "srflx"),
            host=local.host,
            port=local.port,
            type="srflx",
            related_address=local.host,
            related_port=local.port,
        ), None

    async def server(connection, _transport):
        async for raw in connection:
            messages.append(raw.json())
            finish["offer"] = time.monotonic()
            stop.set()
            offered.set()

    ring = FixtureRing(step)
    device = doorbot.RingDoorBell(ring, 1)
    monkeypatch.setattr(ice, "get_host_addresses", lambda **kwargs: ["127.0.0.1"])
    monkeypatch.setattr(ice, "server_reflexive_candidate", local_stun)
    monkeypatch.setattr(device, "get_ice_servers", lambda: ["stun:127.0.0.1:3478"])
    async with loopback_signaling(server) as (http, url):

        async def local_connect(uri, **kwargs):
            assert uri.endswith("fixture")
            assert kwargs["headers"]["User-Agent"] == "android:com.ringapp"
            assert kwargs["ssl"] is True
            assert kwargs["heartbeat"] == 20
            await step("websocket")
            socket = await http.ws_connect(url)
            sockets.append((socket, socket._conn.transport))
            return socket

        ring.auth.session.ws_connect = local_connect
        receiver = ring_media.RingStreamReceiver(device, None, on_receiver_stats=lambda *_: None)
        assert not ring.requests and not sockets and not device._webrtc_streams
        await asyncio.wait_for(receiver.receive(stop), 3)
        assert offered.is_set()
        assert len(messages) == len(sockets) == ring.requests == 1
        assert not device._webrtc_streams and sockets[0][0].closed and sockets[0][1].is_closing()
        assert len(transports) == 2 and all(t.is_closing() for t in transports)
    (message,) = messages
    assert message["method"] == "live_view" and message["dialog_id"]
    body = message["body"]
    description = SessionDescription.parse(body.pop("sdp"))
    assert body == {
        "type": "offer",
        "doorbot_id": device.device_api_id,
        "stream_options": {"audio_enabled": True, "video_enabled": True},
    }
    assert {m.kind for m in description.media} == {"audio", "video"}
    assert all(m.ice_candidates_complete and m.ice_candidates for m in description.media)
    overlap = min(finish["gather"], finish["ticket"]) - max(start["gather"], start["ticket"])
    elapsed = finish["offer"] - min(start.values())
    print(f"offer_ms={elapsed * 1000:.1f} overlap_ms={overlap * 1000:.1f} sessions={len(sockets)}")
    assert finish["offer"] >= max(finish["gather"], finish["websocket"])
    assert overlap >= 0.15
    (summary,) = [r for r in caplog.records if r.msg.startswith("Ring WebRTC setup ")]
    signaling_ms, overlap_ms = summary.args
    assert signaling_ms >= 390 and overlap_ms >= 150


@pytest.mark.parametrize("phase", ["offer", "gather", "ticket", "tls", "websocket", "send"])
@pytest.mark.parametrize("fault", ["fail", "cancel", "close"])
async def test_interrupted_start_releases_every_owner(monkeypatch, phase, fault):
    peer = install_media_fakes(monkeypatch)
    entered, release = asyncio.Event(), asyncio.Event()
    sockets, tasks, results, sent = [], [], [], []

    async def step(name):
        if name != phase:
            return
        entered.set()
        if fault == "fail":
            raise OSError("synthetic startup fault")
        await release.wait()

    async def create():
        await step("offer")
        return SimpleNamespace(sdp="before-gathering", type="offer")

    async def gather(_offer):
        await step("gather")
        peer.localDescription = SimpleNamespace(sdp="complete")

    async def local_connect(*args, **kwargs):
        assert kwargs["ssl"] is True
        await step("tls")
        await step("websocket")

        async def send(raw):
            await step("send")
            sent.append(raw)

        sockets.append(Socket(send))
        return sockets[-1]

    async def supervisor(device, _video, _audio, stop, *, receiver_kwargs):
        assert receiver_kwargs["on_attempt"](1)
        receiver = ring_media.RingStreamReceiver(
            device, None, on_source_open=receiver_kwargs["on_source_open"]
        )
        worker = asyncio.create_task(receiver.receive(stop))
        tasks.append(worker)
        results.extend(await asyncio.gather(worker, return_exceptions=True))

    peer.createOffer = create
    peer.setLocalDescription = gather
    ring = FixtureRing(step)
    ring.auth.session.ws_connect = local_connect
    device = doorbot.RingDoorBell(ring, 1)
    client, budget = LoopClient(), SourceBudget(attempts=1, camera_starts_per_minute=1)
    session = CameraMediaSession(
        client,
        device,
        legacy_audio_enabled=False,
        receiver_supervisor=supervisor,
        source_budget=budget,
    )
    baseline = asyncio.all_tasks()
    retire = ()
    try:
        lease = session.acquire(LeasePurpose.HOMEKIT_LIVE)
        grant = session._source
        assert budget.pending(grant)
        await asyncio.wait_for(entered.wait(), 1)
        if fault == "cancel":
            tasks[0].cancel()
        if fault == "close":
            # Release the lease without cancelling its worker proxy.
            retire = session.fence()
        await asyncio.wait_for(asyncio.shield(asyncio.wrap_future(client.submissions[0])), 0.75)
        await asyncio.to_thread(session.release, lease.id)
        assert len(results) == len(tasks) == len(client.submissions) == 1
        if fault == "fail":
            assert isinstance(results[0], Exception)
        elif fault == "cancel":
            assert isinstance(results[0], asyncio.CancelledError)
        else:
            assert results[0] is None
        assert not budget.pending(grant) and session.receiver_retired
        assert ring.requests <= 1 and len(sockets) <= 1
        assert not sent and peer.closed and not device._webrtc_streams
        assert all(s.closed.is_set() and (not s.reader or s.reader.done()) for s in sockets)
        assert not (asyncio.all_tasks() - baseline)
    finally:
        release.set()
        await asyncio.to_thread(session.finish_fence, retire)
        await asyncio.to_thread(session.stop_all)


async def test_recheck_source_authority_after_socket_opens(monkeypatch):
    peer = install_media_fakes(monkeypatch)
    stop = threading.Event()
    sent = []
    allowed = True

    async def step(_name):
        pass

    async def send(message):
        sent.append(message)
        stop.set()

    socket = Socket(send)

    async def local_connect(*args, **kwargs):
        nonlocal allowed
        allowed = False
        return socket

    ring = FixtureRing(step)
    ring.auth.session.ws_connect = local_connect
    device = doorbot.RingDoorBell(ring, 1)
    receiver = ring_media.RingStreamReceiver(device, None, on_source_open=lambda: allowed)
    await asyncio.wait_for(receiver.receive(stop), 1)
    assert ring.requests == 1 and socket.closed.is_set() and peer.closed
    assert not sent and not device._webrtc_streams


async def test_failed_ticket_cancels_both_live_ice_transports(monkeypatch):
    bound, blocked = asyncio.Event(), asyncio.Event()
    transports, workers = [], []

    async def step(name):
        assert name == "ticket"
        await bound.wait()
        raise OSError("synthetic ticket fault")

    async def silent_stun(protocol, _server):
        workers.append(asyncio.current_task())
        transports.append(protocol.transport)
        if len(transports) == 2:
            bound.set()
        await blocked.wait()

    monkeypatch.setattr(ice, "get_host_addresses", lambda **kwargs: ["127.0.0.1"])
    monkeypatch.setattr(ice, "server_reflexive_candidate", silent_stun)
    ring = FixtureRing(step)
    device = doorbot.RingDoorBell(ring, 1)
    monkeypatch.setattr(device, "get_ice_servers", lambda: ["stun:127.0.0.1:3478"])
    receiver = ring_media.RingStreamReceiver(device, None)
    with pytest.raises(RuntimeError, match="signaling connection failed"):
        await asyncio.wait_for(receiver.receive(threading.Event()), 1)
    assert ring.requests == 1 and not device._webrtc_streams
    assert len(transports) == 2 and all(t.is_closing() for t in transports)
    assert all(task.cancelled() for task in workers)


@pytest.mark.parametrize("split", [False, True], ids=["sdk", "halo"])
async def test_sdk_reader_activates_and_reasserts_options_after_split_offer(monkeypatch, split):
    activated = asyncio.Event()
    arrivals = {}
    stop, methods = threading.Event(), []
    peer = install_media_fakes(monkeypatch)

    async def answer(description):
        assert description.sdp == "answer"
        peer.answer_started.set()

    async def step(_name):
        pass

    async def server(connection, _transport):
        async for raw in connection:
            method = raw.json()["method"]
            methods.append(method)
            arrivals[method] = time.monotonic()
            if method == "live_view":
                assert raw.json()["body"]["stream_options"] == {
                    "audio_enabled": True,
                    "video_enabled": True,
                }
                await connection.send_json(
                    {"method": "session_created", "body": {"session_id": "fixture"}}
                )
                await connection.send_json({"method": "sdp", "body": {"sdp": "answer"}})
            elif method == "activate_session":
                activated.set()
            elif method == "stream_options":
                stop.set()

    peer.setRemoteDescription = answer
    ring = FixtureRing(step)
    device = doorbot.RingDoorBell(ring, 1)
    async with loopback_signaling(server) as (http, url):

        async def local_connect(*args, **kwargs):
            return await http.ws_connect(url)

        ring.auth.session.ws_connect = local_connect
        if split:
            receiver = ring_media.RingStreamReceiver(device, None)
            await asyncio.wait_for(receiver.receive(stop), 2)
            assert peer.answer_started.is_set() and peer.closed
        else:
            await device.generate_async_webrtc_stream("offer", "attempt", lambda _msg: None)
            await asyncio.wait_for(activated.wait(), 1)
            await device.close_webrtc_stream("attempt")
    assert methods == ["live_view", "activate_session"] + (["stream_options"] if split else [])
    assert ring.requests == 1 and not device._webrtc_streams
    activation = arrivals["activate_session"] - arrivals["live_view"]
    options = (
        arrivals.get("stream_options", arrivals["activate_session"]) - arrivals["activate_session"]
    )
    print(f"split={split} activation_ms={activation * 1000:.1f} options_ms={options * 1000:.1f}")


@pytest.mark.parametrize("attribute", ["reader", "_connect"])
def test_startup_checks_pinned_offer_contract(monkeypatch, attribute):
    monkeypatch.setattr(webrtcstream.RingWebRtcStream, attribute, None)
    with pytest.raises(ring_media.MediaCompatibilityError, match="offer contract changed"):
        ring_media.validate_media_compatibility()


async def test_sdk_natural_close_cannot_forget_a_replacement():
    device = doorbot.RingDoorBell(FixtureRing(None), 1)
    old = ring_media.webrtc.register_stream(device, "attempt", None)
    replacement = webrtcstream.RingWebRtcStream(None, 1)
    device._webrtc_streams["attempt"] = replacement
    await old.handle_close_message(
        {"body": {"reason": {"code": "stream_timeout", "text": "ended"}}}
    )
    assert device._webrtc_streams["attempt"] is replacement and replacement.is_alive
    await device.close_webrtc_stream("attempt")
