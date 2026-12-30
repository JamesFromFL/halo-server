"""Exercise both supervisor loops with a synthetic clock and child."""

import asyncio
from types import SimpleNamespace

import pytest

from halo_server.devices.runtime import DeviceBridgeRuntime
from halo_server.homekit.runtime import HomeKitRuntime


@pytest.mark.parametrize("runtime", [DeviceBridgeRuntime, HomeKitRuntime])
async def test_sustained_service_replenishes_only_consecutive_crash_budget(
    runtime, tmp_path, monkeypatch
):
    child = runtime(tmp_path, tmp_path, build_id="fixture", on_retired=None, max_restarts=1)
    now = 0
    lifetimes = iter([1, 300, 299])
    delays = []

    async def wait():
        nonlocal now
        now += next(lifetimes)
        return 1

    async def launch():
        child._process = SimpleNamespace(wait=wait)

    async def cleanup():
        nonlocal now
        now += 400

    async def sleep(coro, delay):
        coro.close()
        delays.append(delay)
        if len(delays) == 3:
            child._stopping.set()
        raise TimeoutError

    monkeypatch.setattr(asyncio.get_running_loop(), "time", lambda: now)
    monkeypatch.setattr(asyncio, "wait_for", sleep)
    child._launch, child._cleanup = launch, cleanup
    await child._run()
    assert len(delays) == 3 and all(1 <= d <= 1.25 for d in delays[:2])
    assert 60 <= delays[2] <= 300
    assert child.restart_count == 3 and child.state == "degraded"


@pytest.mark.parametrize("runtime", [DeviceBridgeRuntime, HomeKitRuntime])
async def test_four_crashes_then_recovery_keeps_a_live_supervisor(runtime, tmp_path, monkeypatch):
    child = runtime(tmp_path, tmp_path, build_id="fixture", on_retired=None)
    launches = 0
    delays = []

    async def wait():
        if launches == 5:
            assert child.state == "ready"
            child._stopping.set()
        return 1

    async def launch():
        nonlocal launches
        launches += 1
        child._process = SimpleNamespace(wait=wait)

    async def cleanup():
        pass

    async def sleep(coro, delay):
        coro.close()
        delays.append(delay)
        assert len(delays) < 5
        raise TimeoutError

    monkeypatch.setattr(asyncio, "wait_for", sleep)
    child._launch, child._cleanup = launch, cleanup
    await child._run()
    assert launches == 5 and child.restart_count == 4
    assert all(s <= d <= s * 1.25 for s, d in zip((1, 2, 4), delays[:3], strict=True))
    assert 60 <= delays[3] <= 300


@pytest.mark.parametrize("runtime", [DeviceBridgeRuntime, HomeKitRuntime])
async def test_retirement_retry_joins_old_resources_before_next_boot(
    runtime, tmp_path, monkeypatch
):
    child = runtime(tmp_path, tmp_path, build_id="fixture", on_retired=None)
    events = []

    async def wait():
        if len(events) > 1:
            child._stopping.set()
        return 1

    async def launch():
        events.append("launch")
        child._process = SimpleNamespace(wait=wait)

    async def cleanup():
        events.append("retire")
        if len(events) == 2:
            raise RuntimeError("not joined")

    async def sleep(coro, delay):
        coro.close()
        assert 1 <= delay <= 1.25
        raise TimeoutError

    monkeypatch.setattr(asyncio, "wait_for", sleep)
    child._launch, child._cleanup = launch, cleanup
    await child._run()
    assert events == ["launch", "retire", "retire", "launch", "retire"]


async def test_device_cold_crashes_release_publisher_lock_before_slow_retry(tmp_path, monkeypatch):
    child = DeviceBridgeRuntime(tmp_path, tmp_path, build_id="fixture", max_restarts=1)
    delayed = asyncio.Event()
    resume = asyncio.Event()
    stop = asyncio.Event()
    attempts = 0

    async def launch():
        nonlocal attempts
        attempts += 1
        if attempts <= 2:
            raise RuntimeError("injected failure")
        child._process = SimpleNamespace(wait=stop.wait)

    async def cleanup():
        pass

    async def sleep(coro, delay):
        coro.close()
        if delay >= 60:
            delayed.set()
            await resume.wait()
        raise TimeoutError

    monkeypatch.setattr(asyncio, "wait_for", sleep)
    child._launch, child._cleanup = launch, cleanup
    try:
        async with asyncio.timeout(2):
            with pytest.raises(RuntimeError, match="retrying startup"):
                await child.start()
            assert delayed.is_set() and not child._supervisor.done()
            resume.set()
            while child.state != "ready":
                await asyncio.sleep(0)
            await child.start()
            assert attempts == 3
    finally:
        resume.set()
        stop.set()
        child._stopping.set()
        await child._supervisor


async def test_device_cold_retirement_failure_does_not_hold_publisher_lock(tmp_path, monkeypatch):
    child = DeviceBridgeRuntime(tmp_path, tmp_path, build_id="fixture")
    entered = asyncio.Event()
    release = asyncio.Event()
    stop = asyncio.Event()
    attempts = []

    async def launch():
        attempts.append("launch")
        if len(attempts) == 1:
            raise RuntimeError
        child._process = SimpleNamespace(wait=stop.wait)

    async def cleanup():
        attempts.append("cleanup")
        if len(attempts) == 2:
            raise RuntimeError

    async def sleep(coro, delay):
        coro.close()
        entered.set()
        await release.wait()
        raise TimeoutError

    monkeypatch.setattr(asyncio, "wait_for", sleep)
    child._launch, child._cleanup = launch, cleanup
    startup = asyncio.create_task(child.start())
    try:
        async with asyncio.timeout(2):
            await entered.wait()
            assert child._first_ready.done()
            with pytest.raises(RuntimeError, match="retrying startup"):
                await startup
            assert attempts == ["launch", "cleanup"]
            release.set()
            while child.state != "ready":
                await asyncio.sleep(0)
            assert attempts == ["launch", "cleanup", "cleanup", "launch"]
            await child.start()
    finally:
        release.set()
        stop.set()
        child._stopping.set()
        await asyncio.gather(startup, child._supervisor, return_exceptions=True)
