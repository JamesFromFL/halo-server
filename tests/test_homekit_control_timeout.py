"""A slow Ring command has a finite outcome independent of adapter health."""

import asyncio
from dataclasses import asdict
from uuid import uuid4

import pytest
from test_homekit_runtime_bursts import message, running
from test_homekit_selection import selected_bridge

from halo_server.homekit.ipc import encode_frame
from halo_server.homekit.models import CameraPolicy


async def dispatch(runtime, reader, scope):
    command = message(
        runtime,
        "control_request",
        {
            "scope": scope,
            "operation_id": str(uuid4()),
            "control": "light",
            "enabled": True,
        },
    )
    reader.feed_data(encode_frame(command))
    async with asyncio.timeout(10):
        while not runtime._writer.messages and not runtime._terminate.called:
            await asyncio.sleep(0.01)
    assert not runtime._terminate.called
    (reply,) = runtime._writer.messages
    assert reply["request_id"] == command["request_id"]
    assert reply["kind"] == "control_result"
    result = reply["payload"]
    assert result["scope"] == scope
    assert result["operation_id"] == command["payload"]["operation_id"]
    assert await runtime.request("ping", {}, expected="pong") == {}
    return result["status"], result["code"]


@pytest.mark.asyncio
async def test_real_ring_deadlines_leave_another_camera_streaming(tmp_path):
    async def check(delay):
        bridge, boot, scope, service, client, _ = await selected_bridge(
            tmp_path / str(delay), count=2
        )
        calls = []

        async def setter(on):
            calls.append(on)
            await asyncio.sleep(delay)

        client.all_devices[0].async_set_light = setter
        try:
            other = await service.homekit.update_policy(
                boot,
                service.homekit.inventory().cameras[1].scope,
                CameraPolicy(synchronized=True, streaming=True),
            )
            handle = await service.homekit.open_live(boot, other)
            async with running(request=bridge._request) as (runtime, reader):
                runtime._boot_id = boot
                result = await dispatch(runtime, reader, asdict(scope))
                assert calls == [True] and handle.is_current() and await handle.renew()
                return result
        finally:
            await bridge._broker.retired(boot)

    assert await asyncio.gather(*(check(t) for t in (4.9, 5.2, 7.1))) == [
        ("accepted", "ok"),
        ("accepted", "ok"),
        ("unknown", "timeout"),
    ]


@pytest.mark.asyncio
async def test_control_handler_timeout_returns_uncertain_once(monkeypatch):
    monkeypatch.setattr("halo_server.homekit.runtime.CONTROL_SECONDS", 0.03)
    calls = []

    async def stalled(command):
        calls.append(command)
        await asyncio.Event().wait()

    scope = dict(
        profile_id=str(uuid4()),
        account_generation=1,
        camera_id="1",
        device_generation=1,
        privacy_generation=1,
    )
    async with running(request=stalled) as (runtime, reader):
        assert await dispatch(runtime, reader, scope) == ("unknown", "timeout")
        assert len(calls) == 1
