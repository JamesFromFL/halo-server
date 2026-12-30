"""Offline registration checks with the pinned listener and a virtual clock."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from ring_doorbell import RingEventListener, RingEventListenerConfig
from ring_doorbell.const import OAuth
from test_ring_events import _event
from test_ring_oauth_recovery import TRANSIENT
from test_ring_shared_auth import Response, TokenResponse, real_auth

from halo_server.ring import auth_refresh, push, push_health
from halo_server.ring.events import EventListener

INTERVAL = 12 * 3600


@pytest.fixture
def clock(monkeypatch):
    clock = SimpleNamespace(now=60, delays=[], pause_after=None, paused=asyncio.Event())
    clock.monotonic = lambda: clock.now

    async def sleep(delay):
        if clock.pause_after is not None and len(clock.delays) == clock.pause_after:
            clock.paused.set()
            await asyncio.Event().wait()
        clock.delays.append(delay)
        clock.now += delay
        await asyncio.sleep(0)

    monkeypatch.setattr(push, "time", clock)
    monkeypatch.setattr(push.random, "uniform", lambda low, high: high)
    monkeypatch.setattr(push_health, "time", clock)
    monkeypatch.setattr(
        push,
        "asyncio",
        SimpleNamespace(
            sleep=sleep,
            timeout=asyncio.timeout,
            gather=asyncio.gather,
            create_task=asyncio.create_task,
        ),
    )
    return clock


def offline_receiver(listener):
    """Exercise real listener lifecycle, replacing only the FCM network."""
    create = listener._create_receiver
    transport = SimpleNamespace(
        checkin_or_register=AsyncMock(return_value="offline-fixture"),
        start=AsyncMock(),
    )

    def offline():
        receiver = create()
        receiver.checkin_or_register = transport.checkin_or_register
        receiver.start = transport.start
        receiver.is_started = lambda: True
        receiver.run_state = SimpleNamespace(name="STARTED")
        return receiver

    listener._create_receiver = offline
    return transport


@pytest.fixture
def owner():
    auth = SimpleNamespace(
        session=object(),
        get_device_model=lambda: "offline-model",
        async_query=AsyncMock(return_value=SimpleNamespace(status_code=204)),
    )
    ring = SimpleNamespace(
        auth=auth,
        session={"fixture": True},
        devices_data={"fixture": True},
        session_refresh_time=0,
        async_create_session=AsyncMock(),
        _add_event_to_dings_data=lambda event: None,
    )
    client = SimpleNamespace(ring=ring)
    sdk = push.create_ring_event_listener(
        ring,
        None,
        None,
        config=RingEventListenerConfig.default_config(),
        current=lambda: client.ring is ring,
    )
    return SimpleNamespace(
        sdk=sdk, ring=ring, client=client, query=auth.async_query, transport=offline_receiver(sdk)
    )


async def test_registration_matches_pinned_sdk_without_logging_failure_bodies(owner, caplog):
    reference = RingEventListener(owner.ring)
    await reference.add_subscription_to_ring("offline-fixture")
    await owner.sdk.add_subscription_to_ring("offline-fixture")
    assert owner.sdk.subscribed
    assert owner.query.await_args_list[0] == owner.query.await_args_list[1]
    owner.query.return_value = SimpleNamespace(status_code=401, text="private-body")
    await owner.sdk.add_subscription_to_ring("offline-fixture")
    assert not owner.sdk.subscribed
    assert owner.query.await_count == 3
    assert owner.sdk.health.halted
    assert "private-body" not in caplog.text


@pytest.mark.parametrize(
    ("responses", "expected", "refreshes"),
    [
        ([401, 204], "registered", 1),
        ([401, 401], "account-required", 1),
        ([401, 403], "account-required", 1),
        ([403], "account-required", 0),
    ],
)
async def test_sdk_registration_recovery_uses_one_receiver(
    owner, responses, expected, refreshes, monkeypatch
):
    calls, persisted, receivers = [], [], []

    class Registration(Response):
        async def read(self):
            return b"{}"

    class Session:
        async def request(self, method, url, **kwargs):
            if str(url) == OAuth.ENDPOINT:
                return TokenResponse()
            calls.append(method)
            return Registration(status=responses[len(calls) - 1])

    owner.ring.auth = real_auth(Session(), persisted)
    listener = EventListener(owner.client, lambda event: None)
    factory = push.create_ring_event_listener

    def create(*args, **kwargs):
        receiver = factory(*args, **kwargs)
        receiver.transport = offline_receiver(receiver)
        receivers.append(receiver)
        return receiver

    async def tick(_delay):
        listener._stop.set()

    monkeypatch.setattr(push, "create_ring_event_listener", create)
    monkeypatch.setattr(listener, "_sleep_until_stopped", tick)
    await asyncio.wait_for(listener._run(), timeout=2)
    report = listener.diagnostics()
    assert calls == ["PATCH"] * len(responses)
    assert len(persisted) == refreshes
    assert len(receivers) == 1 and not receivers[0].current()
    assert receivers[0].transport.start.await_count == int(expected == "registered")
    assert receivers[0].session_refresh_task is None
    assert report["reconnects"] == 0
    if expected == "registered":
        assert report["registration"] == "registered"
    else:
        assert report["registration"] == "failed"
        assert report["retry_state"] == expected


async def test_shutdown_after_refresh_prevents_registration_retry(owner):
    async def retired(*args, **kwargs):
        owner.ring.auth._halo_refresh_generation += 1
        owner.client.ring = None
        return SimpleNamespace(status_code=401)

    owner.ring.auth._halo_refresh_generation = 0
    owner.query.side_effect = retired
    assert not await owner.sdk.start()
    owner.query.assert_awaited_once()
    owner.transport.start.assert_not_awaited()
    assert not owner.sdk.health.halted


async def test_periodic_registration_can_recover_after_completed_refresh(owner, clock):
    clock.pause_after = 1
    calls, persisted = [], []

    class Session:
        async def request(self, method, url, **kwargs):
            calls.append(method)
            if str(url) == OAuth.ENDPOINT:
                return TokenResponse()
            response = Response(status=401 if len(calls) == 2 else 204)
            response.read = AsyncMock(return_value=b"")
            return response

    owner.ring.auth = real_auth(Session(), persisted)
    assert await owner.sdk.start()
    try:
        await asyncio.wait_for(clock.paused.wait(), timeout=1)
        assert owner.sdk.health.snapshot()["renewals"] == 1
        assert calls == ["PATCH", "PATCH", "POST", "PATCH"]
        assert len(persisted) == 1
        owner.transport.start.assert_awaited_once()
    finally:
        await owner.sdk.stop()


async def test_one_sdk_task_renews_over_three_days_and_joins_on_stop(owner, clock):
    sdk = owner.sdk
    clock.pause_after = 6
    assert await sdk.start()
    task = sdk.session_refresh_task
    try:
        await asyncio.wait_for(clock.paused.wait(), timeout=1)
        assert clock.delays == [INTERVAL - 60] + [INTERVAL] * 5
        assert clock.now == 3 * 24 * 3600
        assert sdk.session_refresh_task is task and not task.done()
        assert owner.query.await_count == 7  # initial registration plus six renewals
        assert owner.ring.async_create_session.await_count == 6
        clock.now += 90
        report = sdk.health.snapshot()
        assert report["renewals"] == 6 and report["renewal_failures"] == 0
        assert report["last_renewal_age_seconds"] == report["registration_age_seconds"] == 90
    finally:
        await sdk.stop()
    assert task.cancelled()
    assert sdk.session_refresh_task is None and sdk._callbacks == {}
    assert not sdk.started


async def test_transient_session_and_registration_errors_preserve_the_timer(
    owner, clock, caplog, monkeypatch
):
    clock.pause_after = 4
    observed_delays = []
    sleep = push.asyncio.sleep

    async def inspect_backoff(delay):
        if delay in push.RENEWAL_BACKOFF:
            state = owner.sdk.health.snapshot()
            observed_delays.append((state["retry_state"], state["next_retry_in_seconds"]))
        await sleep(delay)

    monkeypatch.setattr(push.asyncio, "sleep", inspect_backoff)
    owner.ring.async_create_session.side_effect = [TimeoutError("private"), None, None]
    success = SimpleNamespace(status_code=204)
    owner.query.side_effect = [success, SimpleNamespace(status_code=500), success, success]
    assert await owner.sdk.start()
    try:
        await asyncio.wait_for(clock.paused.wait(), timeout=1)
        assert clock.delays == [INTERVAL - 60, 5, 10, INTERVAL]
        assert observed_delays == [("backoff", 5), ("backoff", 10)]
        assert owner.ring.async_create_session.await_count == 3
        assert owner.query.await_count == 4
        report = owner.sdk.health.snapshot()
        assert report["renewals"] == 2 and report["renewal_failures"] == 2
        assert report["registration"] == "registered"
        assert not report["retry_exhausted"]
        assert "private" not in caplog.text
    finally:
        await owner.sdk.stop()


async def test_permanent_renewal_error_requires_account_attention(owner, clock):
    owner.query.side_effect = [SimpleNamespace(status_code=204), SimpleNamespace(status_code=403)]
    assert await owner.sdk.start()
    try:
        await asyncio.wait_for(owner.sdk.session_refresh_task, timeout=1)
        assert owner.query.await_count == 2
        assert clock.delays == [INTERVAL - 60]
        report = owner.sdk.health.snapshot()
        assert report["retry_state"] == "account-required"
        assert report["next_retry_in_seconds"] is None
        assert report["renewal_failures"] == 1
    finally:
        await owner.sdk.stop()


async def test_expired_account_cannot_register_or_accept_callbacks_after_session_creation(
    owner, clock
):
    async def detach():
        owner.client.ring = object()

    owner.ring.async_create_session.side_effect = detach
    assert await owner.sdk.start()
    try:
        await asyncio.wait_for(owner.sdk.session_refresh_task, timeout=1)
        assert clock.delays == [INTERVAL - 60]
        assert owner.query.await_count == 1
        owner.sdk._credentials_updated_cb({"fixture": "late"})
        owner.sdk._on_notification({}, "late")
        assert owner.sdk._credentials is None
        report = owner.sdk.health.snapshot()
        assert report["renewals"] == report["callbacks"] == 0
        assert report["last_renewal_age_seconds"] is None
    finally:
        await owner.sdk.stop()


async def test_failed_renewal_exhausts_once_without_replacing_the_receiver(
    owner, clock, monkeypatch
):
    listener = EventListener(owner.client, lambda _: None)
    owner.ring.async_create_session.side_effect = TimeoutError()
    sdk = owner.sdk
    sdk.health = listener._health
    monkeypatch.setattr(push, "create_ring_event_listener", lambda *args, **kwargs: sdk)

    async def tick(_delay):
        if listener.diagnostics()["retry_exhausted"] and not sdk.started:
            listener._stop.set()
        await asyncio.sleep(0)

    monkeypatch.setattr(listener, "_sleep_until_stopped", tick)
    await asyncio.wait_for(listener._run(), timeout=1)
    assert clock.delays == [INTERVAL - 60, 5, 10]
    assert owner.query.await_count == 1
    assert owner.ring.async_create_session.await_count == 3
    assert sdk.session_refresh_task is None
    assert owner.transport.checkin_or_register.await_count == 1
    report = listener.diagnostics()
    assert report["retry_exhausted"]
    assert report["transport"] == "offline"
    assert report["registration"] == "failed"
    assert report["renewal_failures"] == 3
    assert report["renewals"] == report["reconnects"] == 0


async def test_replacing_a_receiver_fences_its_callbacks_even_under_the_same_account(
    owner, monkeypatch
):
    listener = EventListener(owner.client, lambda _: None)
    previous = []

    async def start(self):
        if previous:
            stale = previous[0]
            stale._credentials_updated_cb({"fixture": "late"})
            stale._on_notification({}, "late")
            await stale.add_subscription_to_ring("offline-fixture")
            assert self.current()
            assert not stale.current()
            listener._stop.set()
        previous.append(self)
        return False

    monkeypatch.setattr(push._HaloRingEventListener, "start", start)
    monkeypatch.setattr("halo_server.ring.events.RECONNECT_MIN", 0)
    await asyncio.wait_for(listener._run(), timeout=1)
    assert len(previous) == 2
    assert listener._credentials is None
    assert owner.query.await_count == listener.diagnostics()["callbacks"] == 0


async def test_unclassified_authentication_error_retries_renewal_on_owned_receiver(owner, clock):
    from ring_doorbell import AuthenticationError

    clock.pause_after = 2
    owner.ring.async_create_session.side_effect = [AuthenticationError("temporary"), None]
    assert await owner.sdk.start()
    try:
        async with asyncio.timeout(0.3):
            while not clock.paused.is_set() and not owner.sdk.session_refresh_task.done():
                await asyncio.sleep(0)
        report = owner.sdk.health.snapshot()
        assert report["renewals"] == report["renewal_failures"] == 1
        assert not report["retry_exhausted"]
        assert owner.transport.start.await_count == 1
    finally:
        await owner.sdk.stop()


@pytest.mark.parametrize("fault", TRANSIENT)
@pytest.mark.parametrize("renewal", [False, True])
async def test_login_outage_during_push_resumes_with_one_receiver(
    owner, clock, monkeypatch, fault, renewal
):
    calls, persisted, receivers, seen = [], [], [], []
    started_at = clock.now
    monkeypatch.setattr(auth_refresh, "time", clock)

    class Registration(Response):
        async def read(self):
            return b""

    class Session:
        async def request(self, method, url, **kwargs):
            calls.append(method)
            if str(url) == OAuth.ENDPOINT:
                if len(calls) == 1:
                    return Response(fault[1].encode(), status=fault[0])
                return TokenResponse()
            return Registration(status=204)

    owner.ring.auth = real_auth(Session(), persisted, expired=True)
    factory = push.create_ring_event_listener
    listener = EventListener(owner.client, lambda event: seen.append(event.type.value))

    def create(*args, **kwargs):
        assert all(not item.current() and item.session_refresh_task is None for item in receivers)
        receiver = factory(*args, **kwargs)
        receiver.transport = offline_receiver(receiver)
        receivers.append(receiver)
        return receiver

    async def tick(delay):
        if not receivers[-1].started:
            clock.now += delay
            if clock.now - started_at > 60:
                pytest.fail("push registration did not recover within a minute")
            return
        for callback in list(receivers[-1]._callbacks.values()):
            callback(_event(kind="motion"))
            callback(_event(kind="ding"))
        listener._stop.set()

    if renewal:
        sdk = owner.sdk
        sdk.session_refresh_task = asyncio.create_task(asyncio.Event().wait())
        sdk.fcm_token = "offline-fixture"
        try:
            assert await sdk._renew_registration()
            assert sdk.health.snapshot()["renewal_failures"] == 1
            assert sdk.health.snapshot()["renewals"] == 1
            assert clock.now - started_at == 5
        finally:
            await sdk.stop()
    else:
        monkeypatch.setattr(push, "create_ring_event_listener", create)
        monkeypatch.setattr(listener, "_sleep_until_stopped", tick)
        await asyncio.wait_for(listener._run(), 1)
        assert len(receivers) == 2
        assert sum(item.transport.start.await_count for item in receivers) == 1
        assert seen == ["motion", "doorbell"]
        assert 0.8 <= clock.now - started_at <= 1.21
    assert calls == ["POST", "POST", "PATCH"] and len(persisted) == 1
