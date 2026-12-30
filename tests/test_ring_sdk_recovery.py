"""Real SDK requests against loopback, without calling Ring or Firebase."""

import asyncio
import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import aiohttp
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from ring_doorbell import Ring, RingEventListener, RingEventListenerConfig
from ring_doorbell.const import OAuth
from ring_doorbell.exceptions import RingError
from test_ring_shared_auth import real_auth

from halo_server.ring import auth_refresh, push
from halo_server.ring.auth_refresh import RingSignInRequired


@pytest.fixture
async def upstream(monkeypatch):
    requests, responses, saved = [], [], []
    monkeypatch.setattr(uuid, "getnode", lambda: 42)
    clock = SimpleNamespace(now=0)
    clock.monotonic = lambda: clock.now
    monkeypatch.setattr(auth_refresh, "time", clock)

    async def receive(request):
        requests.append(request.method)
        if request.method == "POST":
            assert (await request.post())["grant_type"] == "refresh_token"
        return responses.pop(0)

    app = web.Application()
    app.router.add_route("*", "/", receive)
    async with TestServer(app) as server, aiohttp.ClientSession() as session:

        class Local:
            async def request(self, method, url, **kwargs):
                if method == "POST":
                    assert url == OAuth.ENDPOINT
                return await session.request(method, server.make_url("/"), **kwargs)

        transport = Local()
        auth = real_auth(transport, saved)
        yield SimpleNamespace(
            auth=auth,
            transport=transport,
            saved=saved,
            requests=requests,
            responses=responses,
            clock=clock,
        )
        assert responses == []


def rotated():
    return web.json_response(
        {
            "access_token": "next",
            "refresh_token": "rotated",
            "token_type": "Bearer",
            "expires_in": 3600,
        }
    )


async def test_public_session_supports_sdk_websocket(upstream):
    websocket = object()
    upstream.transport.ws_connect = Mock(return_value=websocket)
    assert upstream.auth.session.ws_connect("wss://fixture.invalid/") is websocket


@pytest.mark.parametrize("status", [429, 500, 502, 503])
async def test_refresh_uses_sdk_status_classifier_and_shared_backoff(upstream, status):
    upstream.responses.extend(
        [web.json_response({"error": "invalid_grant"}, status=status), rotated()]
    )
    outcomes = await asyncio.gather(
        *(upstream.auth.async_refresh_tokens() for _ in range(8)), return_exceptions=True
    )
    assert all(
        isinstance(exc, RingError) and not isinstance(exc, RingSignInRequired) for exc in outcomes
    )
    assert isinstance(outcomes[0].__cause__, aiohttp.ClientResponseError)
    assert upstream.requests == ["POST"]
    assert upstream.saved == []
    upstream.clock.now += 1
    await upstream.auth.async_refresh_tokens()
    assert len(upstream.saved) == 1


async def test_real_sdk_refreshes_once_before_concurrent_reads(upstream):
    upstream.auth._oauth_client._expires_at = 1
    upstream.responses.extend([rotated(), web.json_response({}), web.json_response({})])
    replies = await asyncio.gather(
        *(upstream.auth.async_query("https://fixture.invalid/") for _ in range(2))
    )
    assert [reply.status_code for reply in replies] == [200, 200]
    assert upstream.requests == ["POST", "GET", "GET"]
    assert len(upstream.saved) == 1


async def test_sdk_replay_does_not_repeat_camera_put(upstream):
    upstream.responses.extend([web.Response(status=401), rotated()])
    with pytest.raises(RingError):
        await upstream.auth.async_query("https://fixture.invalid/", method="PUT")
    assert upstream.requests == ["PUT", "POST"]
    assert len(upstream.saved) == 1


def listener_for(upstream, *, current=lambda: True):
    ring = Ring(upstream.auth)
    ring.session = {"fixture": True}
    ring.devices_data = {"fixture": True}
    return push.create_ring_event_listener(
        ring,
        {"fixture": True},
        None,
        config=RingEventListenerConfig.default_config(),
        current=current,
    )


async def test_stop_during_token_rotation_prevents_sdk_registration_replay(upstream):
    listener = listener_for(upstream, current=lambda: not upstream.saved)
    upstream.responses.extend([web.Response(status=401), rotated()])
    with pytest.raises(RingError):
        await listener.add_subscription_to_ring("offline-fixture")
    assert not listener.subscribed
    assert upstream.requests == ["PATCH", "POST"]


async def test_sdk_listener_reuses_registration_after_transport_loss(upstream, monkeypatch):
    listener = listener_for(upstream)
    receivers = []
    create = listener._create_receiver

    def offline_receiver():
        client = create()
        client.checkin_or_register = AsyncMock(return_value="offline-fixture")
        client.start = AsyncMock()
        client.is_started = lambda: True
        client.stop = AsyncMock()
        receivers.append(client)
        return client

    monkeypatch.setattr(listener, "_create_receiver", offline_receiver)
    upstream.responses.extend(
        [web.Response(status=204), web.Response(status=401), rotated(), web.Response(status=204)]
    )
    try:
        assert await listener.start()
        assert listener.connected and listener.subscribed
        await listener.stop()
        assert not listener.started and not listener.connected
        receivers[0].stop.assert_awaited_once()
        assert await listener.start()
        assert listener.connected and listener.subscribed
        assert receivers[1].credentials is receivers[0].credentials
    finally:
        await listener.stop()
    receivers[1].stop.assert_awaited_once()
    assert upstream.requests == ["PATCH", "PATCH", "POST", "PATCH"]


async def test_sdk_default_registration_retry_exceeds_event_recovery_budget(upstream, monkeypatch):
    listener = RingEventListener(Ring(upstream.auth))
    receiver = SimpleNamespace(checkin_or_register=AsyncMock(side_effect=RuntimeError("temporary")))
    monkeypatch.setattr(listener, "_create_receiver", lambda: receiver)
    started = asyncio.Event()
    delays = []

    async def wait(timeout, delay):
        delays.append(delay)
        started.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(listener, "_periodic_session_refresh", wait)
    try:
        assert await listener.start()
        await asyncio.wait_for(started.wait(), 1)
        assert not listener.connected
        assert delays == [300]
    finally:
        await listener.stop()


async def test_incomplete_stop_keeps_receiver_owned_until_close(upstream, monkeypatch):
    listener = listener_for(upstream)
    create = listener._create_receiver

    def offline_receiver():
        client = create()
        client.checkin_or_register = AsyncMock(return_value="offline-fixture")
        client.start = AsyncMock()
        client.is_started = lambda: True
        client.stop = AsyncMock(side_effect=[TimeoutError, None])
        return client

    monkeypatch.setattr(listener, "_create_receiver", offline_receiver)
    upstream.responses.append(web.Response(status=204))
    assert await listener.start()
    receiver = listener._receiver
    with pytest.raises(TimeoutError):
        await listener.stop()
    assert listener._receiver is receiver
    await listener.stop()
    assert listener._receiver is None
    assert receiver.stop.await_count == 2
