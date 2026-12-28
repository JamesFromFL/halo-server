"""Fault injection for the daemon timer using only fake camera sessions."""

import asyncio
import threading
from types import SimpleNamespace

import pytest
from test_service import FakeListener, FakeMediaSession, FakeSessions

from halo_server.api.admin import AdminProtocolError
from halo_server.configuration import ServerConfiguration, ServerMode
from halo_server.media.expiry import ExpiryWorkers
from halo_server.paths import ServerPaths
from halo_server.service import HaloService


def daemon(tmp_path, monkeypatch):
    monkeypatch.setattr("halo_server.service.TICK_INTERVAL", 0.01)
    return HaloService(
        ServerPaths(tmp_path / "state", tmp_path / "runtime"),
        configuration=ServerConfiguration(mode=ServerMode.RING_ONLY),
        session_manager=FakeSessions(),
        listener_factory=FakeListener,
        media_session_factory=FakeMediaSession,
    )


async def until(check):
    async with asyncio.timeout(2):
        while not check():
            await asyncio.sleep(0.01)


@pytest.mark.asyncio
@pytest.mark.parametrize("stop_at", [None, "rtsp", "plugin"])
async def test_admin_readiness_follows_local_startup_and_no_restore_after_stop(
    tmp_path, monkeypatch, stop_at
):
    owner = daemon(tmp_path, monkeypatch)
    rtsp_entered, rtsp_release = threading.Event(), threading.Event()
    plugin_entered, plugin_release = asyncio.Event(), asyncio.Event()
    order = []

    def start_rtsp():
        rtsp_entered.set()
        assert rtsp_release.wait(5)
        order.append("rtsp")

    async def start_plugin():
        plugin_entered.set()
        await plugin_release.wait()
        order.append("plugin")

    async def stop_plugin():
        order.append("plugin stopped")

    owner._rtsp_gateway = SimpleNamespace(
        start=start_rtsp, stop=lambda: order.append("rtsp stopped")
    )
    owner._plugin_api = SimpleNamespace(start=start_plugin, stop=stop_plugin)
    starting = asyncio.create_task(owner.start())
    try:
        await until(rtsp_entered.is_set)
        assert not owner.paths.admin_socket.exists() and not plugin_entered.is_set()
        if stop_at == "rtsp":
            stopping = asyncio.create_task(owner.stop())
            await until(lambda: "RTSP gateway" in owner._shutdown_stages)
            assert "rtsp stopped" not in order
            rtsp_release.set()
            await asyncio.wait_for(asyncio.gather(starting, stopping), 2)
            assert "plugin" not in order and order.index("rtsp") < order.index("rtsp stopped")
        else:
            rtsp_release.set()
            await asyncio.wait_for(plugin_entered.wait(), 2)
            assert not owner.paths.admin_socket.exists() and owner._initial_restore_task is None
            if stop_at == "plugin":
                owner.request_stop()
            plugin_release.set()
            await asyncio.wait_for(starting, 2)
            assert order[:2] == ["rtsp", "plugin"]
        if stop_at:
            assert not owner.paths.admin_socket.exists()
            assert owner._initial_restore_task is None and owner._tick_task is None
            assert owner._sessions.restore_calls == 0
        else:
            assert owner.paths.admin_socket.exists()
            await owner._initial_restore_task
            assert owner._sessions.restore_calls == 1
    finally:
        rtsp_release.set()
        plugin_release.set()
        await asyncio.gather(starting, return_exceptions=True)
        await asyncio.wait_for(owner.stop(), 2)
    assert order.count("rtsp stopped") == 1 and order.count("plugin stopped") == 1
    assert owner._shutdown_complete and owner._source_guard_lease is None


@pytest.mark.asyncio
async def test_expiry_exception_retires_only_the_failed_camera(tmp_path, monkeypatch):
    owner = daemon(tmp_path, monkeypatch)
    first = FakeMediaSession(None, SimpleNamespace(id=1))
    second = FakeMediaSession(None, SimpleNamespace(id=2))

    def fail():
        first.expire_calls += 1
        raise RuntimeError("synthetic expiry fault")

    first.expire = fail
    await owner.start()
    try:
        owner._media_sessions.update({"1": first, "2": second})
        await until(lambda: bool(first.stop_reasons) and second.expire_calls >= 3)
        assert not owner._tick_task.done() and not owner._stop_requested.is_set()
        assert owner._media_sessions == {"2": second}
        assert first.expire_calls == 1 and first.stop_reasons == ["expiry_failed"]
        assert not second.stop_reasons
    finally:
        await owner.stop()
    assert second.stop_reasons == ["service_stop"]
    assert owner._sessions.shutdown_called
    assert not owner._expiry_tasks and owner._shutdown_complete


@pytest.mark.asyncio
async def test_stalled_expiry_cannot_overlap_or_claim_clean_shutdown(tmp_path, monkeypatch):
    owner = daemon(tmp_path, monkeypatch)
    monkeypatch.setattr("halo_server.service.MEDIA_EXPIRY_TIMEOUT", 0.1)
    first = FakeMediaSession(None, SimpleNamespace(id=1))
    second = FakeMediaSession(None, SimpleNamespace(id=2))
    resume = threading.Event()

    def stall():
        first.expire_calls += 1
        assert resume.wait(5)

    first.expire = stall
    await owner.start()
    try:
        owner._media_sessions.update({"1": first, "2": second})
        await until(lambda: bool(first.stop_reasons) and second.expire_calls >= 3)
        assert first.expire_calls == 1
        assert first.stop_reasons == ["expiry_timeout"]
        assert "1" in owner._expiry_tasks and "1" not in owner._media_sessions
        assert not owner._tick_task.done()
        with pytest.raises(ExceptionGroup) as failed:
            await asyncio.wait_for(owner.stop(), timeout=2)
        assert any("expiry is still pending" in str(exc) for exc in failed.value.exceptions)
        assert owner._sessions.shutdown_called and second.stop_reasons == ["service_stop"]
        assert not owner._shutdown_complete and owner._source_guard_lease is not None
        with pytest.raises(RuntimeError, match="Previous source release"):
            await owner.start()
    finally:
        resume.set()
        await until(lambda: not owner._expiry_tasks)
        await owner.stop()
    assert owner._shutdown_complete and owner._source_guard_lease is None


@pytest.mark.asyncio
async def test_late_expiry_failure_cannot_retire_a_replacement(tmp_path, monkeypatch):
    owner = daemon(tmp_path, monkeypatch)
    old = FakeMediaSession(None, SimpleNamespace(id=1))
    new = FakeMediaSession(None, SimpleNamespace(id=1))
    entered = threading.Event()
    resume = threading.Event()

    def fail_late():
        entered.set()
        assert resume.wait(5)
        raise RuntimeError("retired worker")

    old.expire = fail_late
    owner._media_sessions["1"] = old
    owner._schedule_media_expiry()
    try:
        await until(entered.is_set)
        owner._media_sessions["1"] = new
        resume.set()
        await until(lambda: not owner._expiry_tasks)
        assert owner._media_sessions == {"1": new}
        assert not new.stop_reasons
    finally:
        resume.set()
        await owner.stop()


@pytest.mark.asyncio
async def test_full_expiry_pool_keeps_cleanup_available_and_cancels_queued_work(monkeypatch):
    monkeypatch.setattr("halo_server.media.expiry.EXPIRY_WORKERS", 1)
    monkeypatch.setattr("halo_server.media.expiry.MAX_NATIVE_CAMERAS", 1)
    workers = ExpiryWorkers()
    entered, resume = threading.Event(), threading.Event()
    queued = threading.Event()

    def stall():
        assert threading.current_thread().daemon
        entered.set()
        assert resume.wait(5)

    active = workers.submit(stall)
    try:
        await until(entered.is_set)
        pending = workers.submit(queued.set)
        with pytest.raises(RuntimeError, match="queue unavailable"):
            workers.submit(queued.set)
        assert await asyncio.wait_for(asyncio.to_thread(lambda: True), 1)
        workers.close()
        assert pending.cancelled() and not active.done()
        with pytest.raises(RuntimeError, match="queue unavailable"):
            workers.submit(queued.set)
    finally:
        workers.close()
        resume.set()
    assert await asyncio.wait_for(asyncio.wrap_future(active), 1) is None
    assert not queued.is_set()


@pytest.mark.asyncio
async def test_global_timer_failure_requests_shutdown_and_cleanup_continues(tmp_path, monkeypatch):
    owner = daemon(tmp_path, monkeypatch)
    camera = FakeMediaSession(None, SimpleNamespace(id=42))
    listener = FakeListener(None, None, None)

    def fail():
        raise RuntimeError("synthetic global fault")

    monkeypatch.setattr(owner._camera_privacy, "expire", fail)
    await owner.start()
    try:
        owner._media_sessions["42"] = camera
        owner._listener = listener
        await asyncio.wait_for(owner.wait_for_stop(), 2)
        with pytest.raises(ExceptionGroup) as failed:
            await owner.stop()
        assert any("synthetic global fault" in str(exc) for exc in failed.value.exceptions)
        assert listener.stopped and camera.stop_reasons == ["service_stop"]
        assert owner._sessions.shutdown_called
        assert not owner._shutdown_complete and owner._source_guard_lease is not None
    finally:
        await owner.stop()
    assert owner._shutdown_complete and owner._source_guard_lease is None


@pytest.mark.asyncio
@pytest.mark.parametrize("label", ["admin API", "HomeKit adapter", "media sessions"])
async def test_stalled_stage_is_rejoined_without_admitting_new_work(tmp_path, monkeypatch, label):
    monkeypatch.setattr("halo_server.service.SHUTDOWN_STAGE_TIMEOUT", 0.1)
    owner = daemon(tmp_path, monkeypatch)
    owner._sessions.restore_results = [owner._sessions.client]
    await owner.start()
    await owner._initial_restore_task
    camera = FakeMediaSession(None, SimpleNamespace(id=42))
    owner._media_sessions["42"] = camera
    entered, release = asyncio.Event(), asyncio.Event()
    calls = []

    async def noop():
        pass

    if label == "HomeKit adapter":
        owner._homekit_bridge = SimpleNamespace(
            stop=noop, _pairing_admin=SimpleNamespace(close=noop)
        )
    target, method = {
        "HomeKit adapter": (owner._homekit_bridge, "stop"),
        "admin API": (owner._admin, "stop"),
        "media sessions": (owner, "_stop_media_sessions"),
    }[label]
    original = getattr(target, method)

    async def stalled(*args):
        calls.append(label)
        entered.set()
        await release.wait()
        await original(*args)

    monkeypatch.setattr(target, method, stalled)
    stopping = asyncio.create_task(owner.stop())
    try:
        await asyncio.wait_for(entered.wait(), 1)
        assert not owner._account_authority_current()
        assert owner._create_media_session("42") is None
        with pytest.raises(AdminProtocolError, match="stopping"):
            await owner.handle_admin("logout", {})
        with pytest.raises(RuntimeError, match="Previous source release"):
            await owner.start()
        results = await asyncio.wait_for(
            asyncio.gather(stopping, owner.stop(), return_exceptions=True), 1
        )
        assert all(isinstance(error, ExceptionGroup) for error in results)
        assert any(label in str(error) for error in results[0].exceptions)
        operation = owner._shutdown_stages[label]
        assert not operation.done()
        assert camera.stop_reasons == ["service_stop"]
        assert owner._sessions.shutdown_called
        assert not owner._shutdown_complete and owner._source_guard_lease is not None
        with pytest.raises(ExceptionGroup):
            await asyncio.wait_for(owner.stop(), 1)
        assert owner._shutdown_stages[label] is operation
        assert calls == [label]
    finally:
        release.set()
        await asyncio.gather(stopping, return_exceptions=True)
        await asyncio.wait_for(owner.stop(), 1)
    assert calls == [label]
    assert owner._shutdown_complete and owner._source_guard_lease is None
    assert not owner._shutdown_stages


@pytest.mark.asyncio
@pytest.mark.parametrize("label", ["Ring event listener", "Ring session", "media sessions"])
async def test_stalled_worker_retains_actual_operation_and_guard(tmp_path, monkeypatch, label):
    monkeypatch.setattr("halo_server.service.SHUTDOWN_STAGE_TIMEOUT", 0.1)
    owner = daemon(tmp_path, monkeypatch)
    await owner.start()
    await owner._initial_restore_task
    camera = FakeMediaSession(None, SimpleNamespace(id=42))
    owner._media_sessions["42"] = camera
    listener = owner._listener = FakeListener(None, None, None)
    target, method = {
        "Ring event listener": (listener, "stop"),
        "Ring session": (owner._sessions, "shutdown"),
        "media sessions": (camera, "stop_all"),
    }[label]
    original = getattr(target, method)
    entered, release = threading.Event(), threading.Event()
    calls = []

    def stalled(*args):
        calls.append(label)
        entered.set()
        assert release.wait(5)
        original(*args)

    monkeypatch.setattr(target, method, stalled)
    try:
        with pytest.raises(ExceptionGroup):
            await asyncio.wait_for(owner.stop(), 1)
        assert entered.is_set() and not owner._shutdown_stages[label].done()
        if label == "media sessions":
            assert owner._captures.retiring == {"42": camera}
        else:
            assert camera.stop_reasons == ["service_stop"]
        if label != "Ring session":
            assert owner._sessions.shutdown_called
        with pytest.raises(ExceptionGroup):
            await asyncio.wait_for(owner.stop(), 1)
        assert calls == [label]
        assert not owner._shutdown_complete and owner._source_guard_lease is not None
    finally:
        release.set()
        await asyncio.wait_for(owner.stop(), 1)
    assert calls == [label]
    assert listener.stopped and owner._listener is None
    assert not owner._captures.retiring and not owner._shutdown_stages
    assert owner._shutdown_complete and owner._source_guard_lease is None


@pytest.mark.asyncio
async def test_shutdown_keeps_restore_that_ignores_cancellation_and_drains_account(
    tmp_path, monkeypatch
):
    monkeypatch.setattr("halo_server.service.SHUTDOWN_STAGE_TIMEOUT", 0.1)
    owner = daemon(tmp_path, monkeypatch)
    entered, release = asyncio.Event(), asyncio.Event()
    cancelled = []

    async def stubborn_restore():
        entered.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.append(True)
            await release.wait()
            await owner._reconcile_account_integrations(owner._sessions.client)

    monkeypatch.setattr(owner, "_initial_restore", stubborn_restore)
    await owner.start()
    await entered.wait()
    account = asyncio.create_task(release.wait())
    owner._account_tasks.add(account)
    account.add_done_callback(owner._account_tasks.discard)
    try:
        with pytest.raises(ExceptionGroup):
            await asyncio.wait_for(owner.stop(), 1)
        assert not owner._initial_restore_task.done()
        assert set(owner._shutdown_stages) == {"initial Ring restore", "account operations"}
        assert cancelled == [True]
        assert owner._sessions.shutdown_called
        assert not owner._shutdown_complete and owner._source_guard_lease is not None
    finally:
        release.set()
        await asyncio.wait_for(owner.stop(), 1)
    assert owner._initial_restore_task is None and not owner._account_tasks
    assert owner._listener is None and not owner._accept_events
    assert not owner._account_integrations_ready and not owner._shutdown_stages
    assert owner._shutdown_complete and owner._source_guard_lease is None


@pytest.mark.asyncio
async def test_failed_listener_stop_retains_exact_listener_until_retry(tmp_path, monkeypatch):
    owner = daemon(tmp_path, monkeypatch)
    await owner.start()
    await owner._initial_restore_task
    listener = owner._listener = FakeListener(None, None, None)
    original = listener.stop

    def fail():
        raise RuntimeError("synthetic listener shutdown failure")

    monkeypatch.setattr(listener, "stop", fail)
    try:
        with pytest.raises(ExceptionGroup) as failed:
            await owner.stop()
        assert any("synthetic listener" in str(error) for error in failed.value.exceptions)
        assert owner._listener is listener and not listener.stopped
        assert owner._sessions.shutdown_called
        assert not owner._shutdown_complete and owner._source_guard_lease is not None
    finally:
        monkeypatch.setattr(listener, "stop", original)
        await owner.stop()
    assert listener.stopped and owner._listener is None and owner._shutdown_complete


@pytest.mark.asyncio
async def test_one_shutdown_deadline_still_dispatches_later_cleanup(tmp_path, monkeypatch):
    monkeypatch.setattr("halo_server.service.SHUTDOWN_STAGE_TIMEOUT", 3)
    monkeypatch.setattr("halo_server.service.SHUTDOWN_TIMEOUT", 0.15)
    owner = daemon(tmp_path, monkeypatch)
    await owner.start()
    await owner._initial_restore_task
    admin_stop = owner._admin.stop
    monitor_close = owner._device_monitor.close
    entered, release = set(), asyncio.Event()

    async def stalled_admin():
        entered.add("admin")
        await release.wait()
        await admin_stop()

    async def stalled_monitor():
        entered.add("monitor")
        await release.wait()
        await monitor_close()

    monkeypatch.setattr(owner._admin, "stop", stalled_admin)
    monkeypatch.setattr(owner._device_monitor, "close", stalled_monitor)
    try:
        with pytest.raises(ExceptionGroup):
            await asyncio.wait_for(owner.stop(), 1)
        assert entered == {"admin", "monitor"}
        assert {"admin API", "Ring device monitoring"} <= set(owner._shutdown_stages)
        await until(lambda: owner._sessions.shutdown_called)
        assert owner._source_guard_lease is not None and not owner._shutdown_complete
    finally:
        release.set()
        await asyncio.wait_for(owner.stop(), 1)
    assert owner._shutdown_complete and owner._source_guard_lease is None


@pytest.mark.asyncio
async def test_in_progress_listener_is_retired_without_publication(tmp_path, monkeypatch):
    monkeypatch.setattr("halo_server.service.SHUTDOWN_STAGE_TIMEOUT", 0.1)
    owner = daemon(tmp_path, monkeypatch)
    owner._sessions.restore_results = [owner._sessions.client]
    entered, release = threading.Event(), threading.Event()
    stopped = []

    class WaitingListener(FakeListener):
        def wait_until_started(self):
            entered.set()
            assert release.wait(5)

        def stop(self):
            stopped.append(self)
            release.set()
            super().stop()

    owner._listener_factory = WaitingListener
    await owner.start()
    try:
        await until(entered.is_set)
        initial = owner._starting_listener
        assert owner._listener is None and not owner._accept_events
        await asyncio.wait_for(owner.stop(), 1)
        assert stopped == [initial]
        assert owner._source_guard_lease is None and owner._shutdown_complete
    finally:
        release.set()
        await asyncio.wait_for(owner.stop(), 1)
    assert stopped == [initial]
    assert owner._starting_listener is None and owner._listener is None
    assert not owner._accept_events and not owner._account_integrations_ready
    assert owner._shutdown_complete and owner._source_guard_lease is None
