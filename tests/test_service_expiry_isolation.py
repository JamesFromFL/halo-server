"""Fault injection for the daemon timer using only fake camera sessions."""

import asyncio
import threading
from types import SimpleNamespace

import pytest
from test_service import FakeListener, FakeMediaSession, FakeSessions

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
