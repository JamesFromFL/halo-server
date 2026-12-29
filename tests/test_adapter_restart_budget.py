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
        raise TimeoutError

    monkeypatch.setattr(asyncio.get_running_loop(), "time", lambda: now)
    monkeypatch.setattr(asyncio, "wait_for", sleep)
    child._launch, child._cleanup = launch, cleanup
    await child._run()
    assert delays == [1, 1]
    assert child.restart_count == 2 and child.state == "failed"
