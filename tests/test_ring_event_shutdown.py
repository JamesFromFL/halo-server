"""Exercise the real daemon stop path and Ring loop with a local receiver stub."""

import asyncio
import signal
import threading
from types import SimpleNamespace

import pytest
from test_service_expiry_isolation import daemon, until

from halo_server import cli
from halo_server.ring import events, push
from halo_server.ring.client import RingClient
from halo_server.ring.events import EventListener


@pytest.mark.parametrize("delay_at", ["registration", "close"])
async def test_daemon_sigterm_retires_slow_push_before_closing_ring(
    tmp_path, monkeypatch, delay_at
):
    owner = daemon(tmp_path, monkeypatch)
    client = RingClient()
    order = []
    started = threading.Event()
    handlers = {}

    async def close_auth():
        order.append("auth closed")

    client._ring = SimpleNamespace(
        auth=SimpleNamespace(async_close=close_auth),
        devices=lambda: SimpleNamespace(all_devices=[]),
    )
    client._authenticated = True
    owner._sessions.restore_results = [client]
    owner._listener_factory = EventListener
    shutdown = owner._sessions.shutdown

    def stop_session():
        client.stop()
        shutdown()

    owner._sessions.shutdown = stop_session

    class Receiver:
        _receiver = SimpleNamespace(tasks=[], run_state=SimpleNamespace(name="STARTED"))

        def __init__(self, *args, **kwargs):
            order.append("created")

        def add_notification_callback(self, callback):
            pass

        async def start(self):
            started.set()
            if delay_at == "registration":
                try:
                    await asyncio.Event().wait()
                finally:
                    order.append("registration retired")
            return True

        async def stop(self):
            if delay_at == "close":
                await asyncio.sleep(0.08)
            order.append("receiver closed")

    monkeypatch.setattr(push, "create_ring_event_listener", Receiver)
    monkeypatch.setattr(events, "STOP_TIMEOUT", 0.04)
    monkeypatch.setattr(events, "MONITOR_INTERVAL", 0.005)
    monkeypatch.setattr(events, "RECONNECT_MIN", 0.01)
    monkeypatch.setattr("halo_server.service.HaloService", lambda *a, **kw: owner)
    monkeypatch.setattr(
        asyncio.get_running_loop(), "add_signal_handler", lambda s, fn: handlers.update({s: fn})
    )
    task = asyncio.create_task(cli._run_daemon(owner.paths, configuration=owner.configuration))
    try:
        await until(lambda: owner._listener is not None and started.is_set())
        listener = owner._listener
        worker = client._loop_thread
        handlers[signal.SIGTERM]()
        assert await asyncio.wait_for(asyncio.shield(task), 2) == 0
        assert order == [
            "created",
            *(["registration retired"] if delay_at == "registration" else []),
            "receiver closed",
            "auth closed",
        ]
        assert not listener.running and not worker.is_alive()
        assert owner._listener is None and not owner._shutdown_stages
        assert owner._shutdown_complete and owner._source_guard_lease is None
    finally:
        owner.request_stop()
        await asyncio.gather(task, return_exceptions=True)
        if not owner._shutdown_complete:
            await owner.stop()


async def test_final_shutdown_wakes_receiver_cleanup_retry(monkeypatch):
    loop = asyncio.get_running_loop()
    client = SimpleNamespace(
        ring=object(), submit=lambda coro: asyncio.run_coroutine_threadsafe(coro, loop)
    )
    attempts = []
    listener = EventListener(client, lambda _: None)

    class Receiver:
        def __init__(self, *args, **kwargs):
            pass

        def add_notification_callback(self, callback):
            pass

        async def start(self):
            return False

        async def stop(self):
            attempts.append(self)
            if len(attempts) == 1:
                raise TimeoutError("temporary close failure")

    monkeypatch.setattr(push, "create_ring_event_listener", Receiver)
    # A live receiver can be waiting up to 30 s to retry a failed close.
    monkeypatch.setattr(events, "RECONNECT_MIN", 15.0)
    future = listener.start()
    try:
        await until(lambda: listener.diagnostics()["retry_state"] == "cleanup-failed")
        await asyncio.wait_for(listener.shutdown(), 1)
        assert attempts == [attempts[0], attempts[0]]
        assert future.done() and not future.cancelled()
    finally:
        if not future.done():
            future.cancel()


async def test_unfinished_receiver_keeps_daemon_shutdown_owned(tmp_path, monkeypatch):
    import concurrent.futures

    owner = daemon(tmp_path, monkeypatch)
    await owner.start()
    await owner._initial_restore_task
    pending = concurrent.futures.Future()

    def submit(coroutine):
        coroutine.close()
        return pending

    monkeypatch.setattr("halo_server.service.EVENT_SHUTDOWN_TIMEOUT", 0.02)
    owner._listener = listener = EventListener(SimpleNamespace(submit=submit), lambda _: None)
    listener.start()
    try:
        with pytest.raises(ExceptionGroup) as failure:
            await owner.stop()
        assert any("Ring event listener" in str(error) for error in failure.value.exceptions)
        assert not pending.done() and owner._listener is listener
        assert owner._source_guard_lease is not None and not owner._shutdown_complete
        assert "Ring event listener" in owner._shutdown_stages
    finally:
        pending.set_result(None)
        await owner.stop()
    assert not listener.running and owner._listener is None
    assert owner._source_guard_lease is None and owner._shutdown_complete
