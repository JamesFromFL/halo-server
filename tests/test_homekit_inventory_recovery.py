"""Exercise the bridge and real bounded supervisor without a physical accessory."""

import asyncio
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from test_homekit_bridge import ADAPTER, NODE, wait_until
from test_native_service import service_fixture

from halo_server.homekit.bridge import AdapterResources
from halo_server.homekit.registry import RegistryError
from halo_server.homekit.runtime import HomeKitRuntime


class Child:
    returncode = None

    def __init__(self):
        self.exited = asyncio.Event()

    def terminate(self):
        self.returncode = 1
        self.exited.set()

    async def wait(self):
        await self.exited.wait()
        return self.returncode

    def close(self):
        self.terminate()

    async def wait_closed(self):
        await self.wait()


class InventoryRuntime(HomeKitRuntime):
    fault = None

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.boots = []
        self.resets = []
        self.configs = []

    async def _launch(self):
        self._boot_id = str(uuid4())
        self.boots.append(self.boot_id)
        self._process = self._writer = Child()
        await self._on_ready(self.boot_id)

    async def _send_envelope(self, envelope, **kwargs):
        kind, payload = envelope["kind"], envelope["payload"]
        if kind == "inventory_reset":
            if self.fault == "write":
                self.fault = None
                raise BrokenPipeError
            self.resets.append((self.boot_id, payload["scope"]))
        elif kind in {"accessory_config", "shutdown"}:
            reply = {}
            if kind == "accessory_config":
                self.configs.append((self.boot_id, payload["scope"]))
                if self.fault == "ack":
                    self.fault = None
                    self._process.terminate()
                    # Leave the real request pending until supervisor cleanup.
                    return
                reply = {"accepted": self.fault != "reject", "code": "ok"}
            else:
                self._process.terminate()
            self._pending[envelope["request_id"]].future.set_result({"payload": reply})


async def start_bridge(tmp_path, factory=InventoryRuntime):
    service, _, sessions = service_fixture(tmp_path)
    bridge = service._homekit_bridge
    bridge._runtime_factory = factory
    bridge._resources = AdapterResources(NODE, ADAPTER / "main.js")
    for manager in (bridge._live, bridge._snapshots, bridge._recording):
        manager.qualify = AsyncMock()
    bridge.start()
    await wait_until(lambda: bridge.state == "control_ready")
    return bridge, bridge._runtime, sessions


async def test_exit_immediately_after_first_config_ack_keeps_the_restart_budget(tmp_path):
    class ExitAfterAck(InventoryRuntime):
        async def _launch(self):
            await super()._launch()
            if len(self.boots) == 1:
                self._process.terminate()

    bridge, runtime, _ = await start_bridge(tmp_path, ExitAfterAck)
    try:
        assert runtime.restart_count == 1 and len(runtime.boots) == 2
        assert runtime.state == "ready" and not bridge._task.done()
        assert bridge._broker.boot_id == runtime.boots[1]
    finally:
        await bridge.stop()


@pytest.mark.parametrize("fault", ["between", "write", "ack"])
async def test_refresh_survives_child_loss_and_reapplies_current_scope(tmp_path, fault):
    bridge, runtime, sessions = await start_bridge(tmp_path)
    try:
        first = runtime.boot_id
        assert runtime.configs[0][1] is not None
        if fault == "between":
            runtime._process.terminate()
        else:
            runtime.fault = fault
            bridge._config_signature = None
            bridge.notify_inventory()
        await wait_until(lambda: runtime.restart_count == 1)
        assert bridge._broker.boot_id is None
        sessions.logout()
        bridge.notify_inventory()
        await wait_until(lambda: runtime.state == "ready")
        second = runtime.boot_id
        assert first != second and runtime.boots == [first, second]
        assert runtime.resets[-1] == runtime.configs[-1] == (second, None)
        assert not runtime._pending and bridge._broker.boot_id == second
        assert bridge.state == "control_ready" and not bridge._task.done()
        await runtime.retire_transport(first)
        assert runtime.state == "ready"
        count = len(runtime.resets)
        bridge.notify_inventory()
        await wait_until(lambda: len(runtime.resets) > count)
        assert runtime.restart_count == 1
    finally:
        await bridge.stop()


async def test_configuration_rejection_remains_terminal(tmp_path):
    bridge, runtime, _ = await start_bridge(tmp_path)
    try:
        runtime.fault = "reject"
        bridge._config_signature = None
        bridge.notify_inventory()
        await wait_until(bridge._task.done)
        assert bridge.reason == "adapter_control_failed"
        assert runtime.state == "stopped" and not runtime.restart_count
    finally:
        await bridge.stop()


async def test_rejected_replacement_configuration_never_launches_a_third_boot(tmp_path):
    bridge, runtime, _ = await start_bridge(tmp_path)
    try:
        runtime.fault = "reject"
        runtime._process.terminate()
        await wait_until(runtime._supervisor.done)
        assert runtime.state == "failed" and runtime.reason == "adapter_configuration_rejected"
        assert runtime.restart_count == 1 and len(runtime.boots) == 2
        assert not runtime.retirement_pending
    finally:
        await bridge.stop()


async def test_refresh_transport_loss_does_not_bypass_incomplete_retirement(tmp_path):
    bridge, runtime, _ = await start_bridge(tmp_path)
    first = runtime.boot_id
    retire = runtime._on_retired
    try:
        runtime._on_retired = AsyncMock(side_effect=RuntimeError("retirement incomplete"))
        runtime.fault = "write"
        bridge.notify_inventory()
        await wait_until(lambda: runtime.state == "failed")
        assert runtime.reason == "adapter_retirement_failed" and not runtime.restart_count
        assert runtime.retirement_pending and runtime.boots == [first]
        assert bridge._broker.controller.boot_id is None
    finally:
        runtime._on_retired = retire
        await bridge.stop()


@pytest.mark.parametrize(
    "stage,target,method,error,reason",
    [
        ("live_qualification", "_live", "qualify", OSError, "adapter_io_error"),
        ("snapshot_qualification", "_snapshots", "qualify", TimeoutError, "adapter_timeout"),
        (
            "recording_qualification",
            "_recording",
            "qualify",
            RuntimeError,
            "adapter_control_failed",
        ),
        ("runtime_start", "_runtime", "start", OSError, "adapter_io_error"),
        ("registry_load", "", "_load_registry", RegistryError, "registry_unavailable"),
        ("inventory_setup", "_broker", "ready", RuntimeError, "adapter_control_failed"),
        ("registry_refresh", "", "_load_registry", RegistryError, "registry_unavailable"),
        ("media_refresh", "_live", "refresh", OSError, "adapter_io_error"),
        ("inventory_reset", "_broker", "refresh", TimeoutError, "adapter_timeout"),
        ("recording_policy_refresh", "_recording_policy", "refresh", OSError, "adapter_io_error"),
        ("accessory_configuration", "", "_configure", TimeoutError, "adapter_timeout"),
    ],
)
async def test_transient_bridge_failure_recovers_without_another_notification(
    tmp_path, stage, target, method, error, reason, monkeypatch
):
    service, client, _ = service_fixture(tmp_path)
    bridge = service._homekit_bridge
    bridge._resources = AdapterResources(NODE, ADAPTER / "main.js")
    bridge._runtime_factory = InventoryRuntime
    for manager in (bridge._live, bridge._snapshots, bridge._recording):
        manager.qualify = AsyncMock()
    broker = bridge._broker
    internal = stage in ("registry_load", "inventory_setup")
    cold = stage.endswith("_qualification") or stage == "runtime_start" or internal
    if not cold:
        bridge.start()
        await wait_until(lambda: bridge.state == "control_ready")
    old = bridge._runtime
    owner = (
        InventoryRuntime if target == "_runtime" else getattr(bridge, target) if target else bridge
    )
    healthy = getattr(owner, method)
    fired = asyncio.Event()

    async def fail_once(*args, **kwargs):
        if not fired.is_set():
            fired.set()
            raise error("private content")
        return await healthy(*args, **kwargs)

    monkeypatch.setattr(owner, method, fail_once)
    try:
        if cold:
            bridge.start()
        else:
            bridge.notify_inventory()
        await asyncio.wait_for(fired.wait(), 2)
        start = asyncio.get_running_loop().time()
        await wait_until(lambda: bridge.status()["reason"] == reason or bridge._task.done())
        status = bridge.status()
        assert status["reason"] == reason
        assert status["failure_stage"] == stage
        assert "private content" not in str(status)
        assert not bridge._task.done()
        await wait_until(lambda: bridge.state == "control_ready" and bridge.reason is None)
        elapsed = asyncio.get_running_loop().time() - start
        print(f"{stage} recovered in {elapsed:.3f}s")
        assert elapsed < 30
        if not internal:  # First boot retries inside the runtime supervisor.
            assert bridge._broker is not broker
        if old is not None:
            assert bridge._runtime is not old and old.state == "stopped"
        assert bridge.status()["failure_stage"] is None
        assert bridge._broker.boot_id == bridge._runtime.boot_id
        assert bridge._runtime.configs[-1][0] == bridge._runtime.boot_id
        assert client.submissions == 0
    finally:
        await bridge.stop()


async def test_retry_does_not_replace_runtime_while_retirement_is_pending(tmp_path, monkeypatch):
    bridge, runtime, _ = await start_bridge(tmp_path)
    old = bridge._broker
    stop = runtime.stop
    attempts = []

    async def blocked_stop():
        if len(attempts) < 2:
            attempts.append(bridge._runtime)
            raise RuntimeError
        await stop()

    monkeypatch.setattr(runtime, "stop", blocked_stop)
    old.cleanup_failed = True
    bridge.notify_inventory()
    try:
        await wait_until(lambda: bridge.state == "degraded")
        await wait_until(lambda: bridge.state == "control_ready", timeout=12)
        assert attempts == [runtime, runtime]
        assert runtime.state == "stopped" and runtime.boot_id is None
        assert bridge._broker is not old and bridge._runtime is not runtime
    finally:
        await bridge.stop()


async def test_local_recheck_recovers_failed_codec_and_repaired_audio_without_child_restart(
    tmp_path, monkeypatch
):
    from types import SimpleNamespace

    monkeypatch.setattr("halo_server.homekit.bridge._LOCAL_RECHECK_SECONDS", 0.1, raising=False)
    service, _, _ = service_fixture(tmp_path)
    bridge = service._homekit_bridge
    bridge._runtime_factory = InventoryRuntime
    bridge._resources = AdapterResources(NODE, ADAPTER / "main.js")
    await bridge._load_registry()
    path = bridge._audio_store.path
    original = path.read_bytes()
    path.write_bytes(b"")
    restored = False

    async def qualify_live():
        bridge._live.capabilities = SimpleNamespace(ready=True)
        bridge._live.ready = True
        bridge._live.audio_ready = restored

    bridge._live.qualify = AsyncMock(side_effect=qualify_live)
    bridge._snapshots.ready = bridge._recording.ready = True
    bridge._snapshots.qualify = bridge._recording.qualify = AsyncMock()
    bridge.start()
    try:
        await wait_until(lambda: bridge.state == "control_ready")
        boot = bridge._runtime.boot_id
        assert not bridge.status()["live_audio_ready"]
        assert bridge.status()["audio_settings_error"] == "homekit/audio-settings.json"
        assert path.read_bytes() == b""
        restored = True
        await wait_until(lambda: bridge._live.audio_ready, timeout=2)
        assert not bridge.status()["live_audio_ready"]
        path.write_bytes(original)
        await wait_until(lambda: bridge.status()["live_audio_ready"], timeout=2)
        assert bridge.status()["audio_settings_error"] is None
        assert bridge._runtime.boot_id == boot and bridge._runtime.restart_count == 0
        assert bridge._live.qualify.await_count == 2
    finally:
        await bridge.stop()


async def test_resource_discovery_retries_with_bounded_jitter_until_available(
    tmp_path, monkeypatch
):
    from unittest.mock import Mock

    from halo_server.homekit import bridge as module

    service, _, _ = service_fixture(tmp_path)
    bridge = service._homekit_bridge
    bridge._runtime_factory = InventoryRuntime
    for manager in (bridge._live, bridge._snapshots, bridge._recording):
        manager.qualify = AsyncMock()
    resources = AdapterResources(NODE, ADAPTER / "main.js")
    unavailable = [FileNotFoundError() for _ in range(7)]
    discover = Mock(side_effect=[*unavailable, resources])
    monkeypatch.setattr(module, "development_resources", discover)
    waits = []

    def record_wait(low, high):
        waits.append((low, high))
        return 0

    monkeypatch.setattr(module.random, "uniform", record_wait)
    bridge.start()
    try:
        await wait_until(lambda: bridge.state == "control_ready")
        assert discover.call_count == 8
        assert [high for _, high in waits] == [1, 2, 5, 15, 60, 60, 60]
        assert all(0.8 * high <= low < high for low, high in waits)
    finally:
        await bridge.stop()
