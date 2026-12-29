"""Supervisor diagnostics retain failure stage without logging peer data."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from halo_server.homekit.bridge import HomeKitBridge


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error,reason",
    [
        (OSError("token=private-url"), "adapter_resources_unavailable"),
        (RuntimeError("pairing-code=private"), "adapter_control_failed"),
    ],
)
async def test_qualification_failure_logs_stage_and_class_only(caplog, error, reason):
    bridge = HomeKitBridge.__new__(HomeKitBridge)
    bridge._resources = object()
    bridge._runtime = None
    bridge._live = SimpleNamespace(qualify=AsyncMock(side_effect=error))
    await bridge._run()
    assert bridge.state == "degraded" and bridge.reason == reason
    assert "stage=live_qualification" in caplog.text
    assert f"error_class={type(error).__name__}" in caplog.text
    assert str(error) not in caplog.text
