"""Supervisor diagnostics retain failure stage without logging peer data."""

import asyncio
from unittest.mock import AsyncMock

import pytest
from test_homekit_bridge import wait_until
from test_native_service import service_fixture


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error,reason",
    [
        (OSError("token=private-url"), "adapter_io_error"),
        (RuntimeError("pairing-code=private"), "adapter_control_failed"),
    ],
)
async def test_qualification_failure_logs_stage_and_class_only(tmp_path, caplog, error, reason):
    service, _, _ = service_fixture(tmp_path)
    bridge = service._homekit_bridge
    bridge._resources = object()
    bridge._live.qualify = AsyncMock(side_effect=error)
    bridge.start()
    try:
        await wait_until(lambda: bridge.state == "degraded")
        assert bridge.reason == reason and not bridge._task.done()
    finally:
        await asyncio.wait_for(bridge.stop(), 2)
    assert "stage=live_qualification" in caplog.text
    assert f"error_class={type(error).__name__}" in caplog.text
    assert str(error) not in caplog.text
