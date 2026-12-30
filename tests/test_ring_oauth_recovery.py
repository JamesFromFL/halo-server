"""Use the pinned SDK and real refresh transport against offline synthetic replies."""

import asyncio
import json
import time
from types import SimpleNamespace

import aiohttp
import pytest
from ring_doorbell.const import OAuth
from test_service import FakeListener, _service

from halo_server.ring.client import RingClient, RingSessionManager
from halo_server.ring.credentials import CredentialStore


def token(value):
    return {
        "access_token": value,
        "refresh_token": value,
        "token_type": "Bearer",
        "expires_in": 3600,
    }


GOOD = (200, json.dumps(token("fresh")))
TRANSIENT = [
    (500, "<html>error</html>"),
    (502, ""),
    (503, '{"error":"invalid_grant"}'),
    (429, '{"error":"backoff"}'),
    (200, ""),
    (200, "<html>offline</html>"),
    (200, '{"access_token":'),
    (200, '{"access_token":"missing-refresh"}'),
    (503, GOOD[1]),
]
REJECTED = [(400, '{"error":"invalid_grant"}'), (401, ""), (200, '{"error":"invalid_grant"}')]


@pytest.fixture
def oauth(tmp_path, monkeypatch):
    replies = []
    calls = []
    store = CredentialStore(tmp_path / "credentials.json")
    store.save_session(token("saved"), "fixture@example.invalid")
    store.save_event_credentials({"marker": True})
    sessions = RingSessionManager(store)
    service = _service(tmp_path, sessions)
    service._listener_factory = lambda *args, **kwargs: FakeListener(*args)

    class Response:
        headers = {}

        def __init__(self, status, text):
            self.status = status
            self.body = text.encode()
            self.content = self

        async def read(self, size):
            data, self.body = self.body[:size], self.body[size:]
            return data

        def raise_for_status(self):
            if self.status >= 400:
                raise aiohttp.ClientResponseError(
                    SimpleNamespace(real_url="offline"), (), status=self.status
                )

        async def text(self):
            return self.body.decode()

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            self.close()

        def close(self):
            self.body = b""

    async def request(_session, method, url, **kwargs):
        assert method == "POST" and url == OAuth.ENDPOINT
        assert kwargs["data"]["grant_type"] == "refresh_token"
        calls.append(time.monotonic())
        return Response(*replies.pop(0))

    async def update(_client, ring):
        await ring.auth.async_refresh_tokens()
        return time.monotonic()

    monkeypatch.setattr(aiohttp.ClientSession, "request", request)
    monkeypatch.setattr(RingClient, "_async_update_inventory", update)
    yield store, service, replies, calls
    sessions.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", TRANSIENT)
async def test_restore_keeps_profile_and_retries_one_transient_oauth_reply(oauth, fault):
    store, service, replies, calls = oauth
    before = store.path.read_bytes()
    profile = store.load().profile_id
    replies.extend((fault, GOOD))
    assert await service._try_restore_ring_session()
    assert store.path.read_bytes() == before
    service._restore_retry_initial = 0.01
    await asyncio.wait_for(service._retry_ring_session_restore(), 1)
    assert len(calls) == 2 and service.status()["account"]["authenticated"]
    assert store.load().profile_id == profile
    assert store.load().ring_token["refresh_token"] == "fresh"


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", REJECTED)
@pytest.mark.parametrize("runtime", [True, False])
async def test_confirmed_rejection_reports_sign_in_without_retry_or_profile_loss(
    oauth, fault, runtime
):
    store, service, replies, calls = oauth
    if runtime:
        replies.append(GOOD)
        assert not await service._try_restore_ring_session()
        active = service._sessions.active_client
        active._last_device_update_at = 0
    before = store.path.read_bytes()
    replies.extend((fault, GOOD))
    if runtime:
        await service._refresh_active_inventory()
    else:
        assert not await service._try_restore_ring_session()
    status = service.status()["account"]
    assert not status["authenticated"] and not status["integrations_ready"]
    assert "sign-in needed" in status["last_error"].lower()
    assert not await service._try_restore_ring_session()
    await service._refresh_active_inventory()
    assert len(calls) == (2 if runtime else 1)
    assert store.path.read_bytes() == before


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", [(503, "unavailable"), (401, "")])
async def test_shared_callers_cannot_storm_refresh_or_retry_a_revoked_grant(oauth, fault):
    _, service, replies, calls = oauth
    replies.extend((GOOD, fault, GOOD))
    assert not await service._try_restore_ring_session()
    client = service._sessions.active_client

    async def overlap():
        auth = client.ring.auth
        return await asyncio.gather(
            *(auth.async_refresh_tokens() for _ in range(8)), return_exceptions=True
        )

    results = await asyncio.to_thread(client._run, overlap())
    assert len(calls) == 2
    assert all(isinstance(result, Exception) for result in results)
    assert client.is_authenticated == (fault[0] == 503)
    if fault[0] == 401:
        assert "sign-in needed" in service.status()["account"]["last_error"].lower()
        assert not await service._try_restore_ring_session()
        assert len(calls) == 2
