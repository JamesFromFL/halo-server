"""Synthetic Ring readbacks must prove siren state independently of write success."""

import asyncio
import time
from dataclasses import asdict
from uuid import uuid4

import pytest
from test_camera_light_confirmation import install_inventory
from test_homekit_broker import request
from test_homekit_selection import selected_bridge
from test_native_service import service_fixture


@pytest.mark.parametrize("outcome", ["observed", "unavailable", "late"])
async def test_siren_invalidates_before_send_and_confirms_once(tmp_path, monkeypatch, outcome):
    bridge, boot, scope, service, client, _ = await selected_bridge(tmp_path)
    camera = client.all_devices[0]
    camera.capabilities.add("siren")
    camera._attrs["siren_status"] = {"seconds_remaining": 0}
    calls = []

    def observed():
        return service._observed_camera_controls(scope.camera_id, camera)[1]

    async def write(seconds):
        assert observed() is None
        calls.append(seconds)
        camera._attrs["siren_status"]["seconds_remaining"] = seconds

    async def refresh():
        calls.append("get")
        if outcome == "unavailable":
            raise RuntimeError
        if outcome == "late":
            await asyncio.sleep(1)

    monkeypatch.setattr("halo_server.service.CONTROL_CONFIRMATION_TIMEOUT_SECONDS", 0.05)
    camera.async_set_siren = write
    install_inventory(service, client, refresh)
    assert observed() is False
    try:
        for enabled in (True, False):
            payload = {
                "scope": asdict(scope),
                "operation_id": str(uuid4()),
                "control": "siren",
                "enabled": enabled,
            }
            operation = request(boot, "control_request", payload)
            assert (await bridge._request(operation))["status"] == "accepted"
            result = await bridge._request(
                request(
                    boot,
                    "control_state_request",
                    {"scope": asdict(scope), "operation_id": str(uuid4())},
                )
            )
            assert result["siren"] is (enabled if outcome == "observed" else None)
            assert (await bridge._request(operation))["code"] == "conflict"
        assert calls == [30, "get", 0, "get"]
    finally:
        await bridge._broker.retired(boot)


async def test_siren_expired_countdown_becomes_unknown(tmp_path):
    service, client, _ = service_fixture(tmp_path)
    camera = client.all_devices[0]
    camera.capabilities.add("siren")
    camera._attrs["siren_status"] = {"seconds_remaining": 30}
    for age, expected in ((1, True), (30, None), (40, None)):
        service._remember_control_observations(client, refreshed_at=time.monotonic() - age)
        assert service._observed_camera_controls("42", camera)[1] is expected


async def test_pending_readback_does_not_block_stop_or_republish_old_state(tmp_path):
    service, client, _ = service_fixture(tmp_path)
    camera = client.all_devices[0]
    camera.capabilities.add("siren")
    camera._attrs["siren_status"] = {"seconds_remaining": 0}
    calls = []
    reading, release, stopped = (asyncio.Event() for _ in range(3))

    async def write(seconds):
        calls.append(seconds)
        if not seconds:
            stopped.set()

    async def refresh():
        if not reading.is_set():
            reading.set()
            await release.wait()
            camera._attrs["siren_status"]["seconds_remaining"] = 30
        else:
            service._remember_control_observations(client)
            assert service._observed_camera_controls("42", camera)[1] is None
            camera._attrs["siren_status"]["seconds_remaining"] = 0

    camera.async_set_siren = write
    install_inventory(service, client, refresh)
    start = asyncio.create_task(service._set_camera_control("42", "siren", True))
    await asyncio.wait_for(reading.wait(), 1)
    stop = asyncio.create_task(service._set_camera_control("42", "siren", False))
    try:
        await asyncio.wait_for(stopped.wait(), 1)
    finally:
        release.set()
        await asyncio.gather(start, stop)
    assert calls == [30, 0]
    assert service._observed_camera_controls("42", camera)[1] is False
