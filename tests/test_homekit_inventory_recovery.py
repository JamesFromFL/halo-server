"""Exercise the bridge and real bounded supervisor without a physical accessory."""

import asyncio
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from test_homekit_bridge import ADAPTER, NODE, wait_until
from test_native_service import service_fixture

from halo_server.homekit.bridge import AdapterResources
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
