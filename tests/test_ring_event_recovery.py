"""Account-level Ring push recovery with only the SDK receiver stubbed."""

import asyncio
import time
from types import SimpleNamespace

import pytest
from ring_doorbell import AuthenticationError
from test_ring_events import _event
from test_service import FakeSessions, _service, _start_service

from halo_server.ring import events, push
from halo_server.ring.events import EventConnectionState, EventListener


@pytest.mark.parametrize("fault", ["authentication-error", "halt", "slow-stop", "stop-failed"])
async def test_service_repairs_push_only_after_receiver_cleanup(tmp_path, monkeypatch, fault):
    sessions = FakeSessions()
    client = sessions.client
    client.ring = object()
    loop = asyncio.get_running_loop()
    client.submit = lambda coroutine: asyncio.run_coroutine_threadsafe(coroutine, loop)
    sessions.restore_results = [client]
    service = _service(tmp_path, sessions)
    service._listener_factory = EventListener
    service._restore_retry_initial = 0.02
    monkeypatch.setattr(events, "STOP_TIMEOUT", 0.04)
    monkeypatch.setattr(events, "MONITOR_INTERVAL", 0.005)
    monkeypatch.setattr(events, "RECONNECT_MIN", 0.02)
    active, receivers = [], []
    begin = asyncio.Event()

    class Receiver:
        def __init__(self, *args, health, **kwargs):
            assert not active
            self.health = health
            self._receiver = SimpleNamespace(tasks=[], run_state=SimpleNamespace(name="STARTED"))
            self.stops = 0
            receivers.append(self)
            active.append(self)

        def add_notification_callback(self, callback):
            self.callback = callback

        async def start(self):
            await begin.wait()
            if self is receivers[0]:
                if fault == "authentication-error":
                    raise AuthenticationError("unclassified SDK error")
                if fault == "halt":
                    self.health.halt("account-required")
                return False
            return True

        async def stop(self):
            self.stops += 1
            if self is receivers[0] and self.stops == 1:
                if fault == "slow-stop":
                    await asyncio.sleep(0.06)
                if fault == "stop-failed":
                    raise RuntimeError("cleanup failed once")
            active.remove(self)

    monkeypatch.setattr(push, "create_ring_event_listener", Receiver)
    seen = []
    service._receive_event = lambda generation, event: seen.append(event.type.value)
    await _start_service(service)
    try:
        pending = service.status()["account"]
        original = service._listener
        begin.set()
        async with asyncio.timeout(2):
            while (
                service._event_state != EventConnectionState.CONNECTED
                or not service.status()["account"]["integrations_ready"]
            ):
                await asyncio.sleep(0.005)
        assert pending["authenticated"] and not pending["integrations_ready"]
        assert "event delivery" in pending["last_error"]
        assert len(receivers) == 2 and active == [receivers[1]]
        if fault != "authentication-error":
            assert service._listener is not original
        assert sessions.restore_calls == 1
        account = service.status()["account"]
        assert account["integrations_ready"] and account["last_error"] is None
        for receiver in receivers:
            receiver.callback(_event(now=time.time(), kind="ding"))
            receiver.callback(_event(now=time.time(), kind="motion"))
        assert seen == ["doorbell", "motion"]
    finally:
        begin.set()
        await service.stop()
    assert not active


async def test_replacement_waits_for_previous_stop_even_across_failed_repair(tmp_path):
    sessions = FakeSessions()
    sessions.active_client = sessions.client
    service = _service(tmp_path, sessions)
    calls = []

    def stop():
        calls.append(1)
        if len(calls) == 1:
            raise TimeoutError()

    previous = SimpleNamespace(stop=stop)
    service._listener = previous
    with pytest.raises(TimeoutError):
        await service._replace_listener(sessions.client)
    assert service._listener is previous
    await service._replace_listener(sessions.client)
    assert len(calls) == 2 and service._listener is not previous


def test_stop_timeout_keeps_ownership_until_the_supervisor_has_finished(monkeypatch):
    import concurrent.futures

    future = concurrent.futures.Future()

    def submit(coroutine):
        coroutine.close()
        return future

    monkeypatch.setattr(events, "STOP_TIMEOUT", 0.001)
    listener = EventListener(SimpleNamespace(submit=submit), lambda _: None)
    listener.start()
    with pytest.raises(TimeoutError, match="cleanup still pending"):
        listener.stop()
    assert listener.running and not future.cancelled()
    assert listener.start() is future
    future.set_result(None)
    listener.stop()
    assert not listener.running


async def test_slow_receiver_cleanup_can_finish_despite_a_short_first_deadline(monkeypatch):
    monkeypatch.setattr(events, "STOP_TIMEOUT", 0.01)
    monkeypatch.setattr(events, "RECONNECT_MIN", 0.001)
    listener = EventListener(SimpleNamespace(ring=object()), lambda _: None)
    closed = asyncio.Event()

    class Receiver:
        async def stop(self):
            await asyncio.sleep(0.015)
            closed.set()

    await asyncio.wait_for(listener._stop_receiver(Receiver()), 0.25)
    assert closed.is_set()
