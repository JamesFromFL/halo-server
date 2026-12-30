"""Stop must reach the real bridge even when its ordinary IPC requests are full."""

import asyncio
from dataclasses import asdict
from uuid import uuid4

import pytest
from test_camera_light_confirmation import install_inventory
from test_homekit_runtime_bursts import ACCOUNT, message, running, until
from test_homekit_selection import selected_bridge

from halo_server.homekit.ipc import HomeKitProtocolError, encode_frame
from halo_server.homekit.runtime import MAX_CHILD_REQUESTS


def stop_payload(scope):
    return {"scope": scope, "operation_id": str(uuid4()), "control": "siren", "enabled": False}


@pytest.mark.asyncio
async def test_homekit_stop_and_confirmation_with_all_regular_and_cleanup_slots_busy(
    tmp_path, monkeypatch
):
    monkeypatch.setattr("halo_server.homekit.runtime.MAX_CHILD_CLEANUP", 1)
    bridge, boot, scope, service, client, _ = await selected_bridge(tmp_path)
    device = client.all_devices[0]
    device.capabilities.add("siren")
    device._attrs["siren_status"] = {"seconds_remaining": 30}
    calls = []

    async def setter(seconds):
        calls.append(seconds)
        device._attrs["siren_status"]["seconds_remaining"] = seconds

    async def refresh():
        calls.append("get")

    device.async_set_siren = setter
    install_inventory(service, client, refresh)
    data = stop_payload(asdict(scope))
    proof = {k: data[k] for k in ("scope", "operation_id")}
    blocked = asyncio.Event()

    async def handler(envelope):
        if envelope["kind"] == "recording_stop" or (
            envelope["kind"] == "control_state_request" and envelope["payload"] != proof
        ):
            await blocked.wait()
        return await bridge._request(envelope)

    try:
        async with running(request=handler) as (runtime, reader):
            runtime._boot_id = boot
            requests = [
                message(runtime, "control_state_request", proof | {"operation_id": str(uuid4())})
                for _ in range(MAX_CHILD_REQUESTS)
            ]
            requests.append(
                message(runtime, "recording_stop", {"scope": asdict(scope), "job_id": str(uuid4())})
            )
            reader.feed_data(b"".join(map(encode_frame, requests)))
            await until(lambda: len(runtime._child_tasks) == len(requests))

            async def send(kind, payload):
                envelope = message(runtime, kind, payload)
                reader.feed_data(encode_frame(envelope))
                await until(lambda: runtime._writer.messages or runtime._terminate.called)
                assert not runtime._terminate.called
                reply = runtime._writer.messages.pop(0)
                assert reply["request_id"] == envelope["request_id"]
                assert reply["payload"]["operation_id"] == data["operation_id"]
                return reply["payload"]

            assert (await send("control_request", data))["status"] == "accepted"
            # An unrelated state read, even with the same operation UUID, cannot
            # use or consume the one confirmation for this camera generation.
            stale = proof | {"scope": asdict(scope) | {"privacy_generation": 100}}
            with pytest.raises(HomeKitProtocolError, match="too many"):
                runtime._admit_child(message(runtime, "control_state_request", stale))
            result = await send("control_state_request", proof)
            assert result["status"] == "accepted" and result["siren"] is False
            with pytest.raises(HomeKitProtocolError, match="too many"):
                runtime._admit_child(message(runtime, "control_state_request", proof))
            assert (await send("control_request", data))["code"] == "conflict"
            with pytest.raises(HomeKitProtocolError, match="too many"):
                runtime._admit_child(message(runtime, "control_state_request", proof))
            assert calls == [0, "get"]
            assert all(row["request_id"] in runtime._active_child_ids for row in requests)
            assert await runtime.request("ping", {}, expected="pong") == {}
    finally:
        await bridge._broker.retired(boot)


@pytest.mark.asyncio
async def test_only_siren_off_can_use_bounded_stop_slots_and_shutdown_still_fences_commands(
    monkeypatch,
):
    monkeypatch.setattr("halo_server.homekit.runtime.MAX_CHILD_REQUESTS", 1)
    scope = ACCOUNT | {"camera_id": "42", "device_generation": 1, "privacy_generation": 1}
    async with running() as (runtime, _):
        hold = asyncio.Event()
        stop = stop_payload(scope)
        runtime._start_child_task(
            message(runtime, "control_request", stop | {"enabled": True}), hold.wait()
        )
        for ordinary in (stop | {"enabled": True}, stop | {"control": "light"}):
            with pytest.raises(HomeKitProtocolError, match="too many"):
                runtime._start_child_task(
                    message(runtime, "control_request", ordinary), hold.wait()
                )
        for _ in range(2):
            runtime._start_child_task(
                message(runtime, "control_request", stop_payload(scope)), hold.wait()
            )
        with pytest.raises(HomeKitProtocolError, match="too many"):
            runtime._start_child_task(message(runtime, "control_request", stop), hold.wait())
        runtime._stopping.set()
        with pytest.raises(HomeKitProtocolError, match="stopping"):
            runtime._start_child_task(message(runtime, "control_request", stop), hold.wait())


@pytest.mark.asyncio
async def test_stop_reservation_outlives_a_delayed_reply_and_is_retired_with_boot(monkeypatch):
    monkeypatch.setattr("halo_server.homekit.runtime.REQUEST_SECONDS", 0.1)
    monkeypatch.setattr("halo_server.homekit.runtime.MAX_CHILD_REQUESTS", 1)
    scope = ACCOUNT | {"camera_id": "42", "device_generation": 1, "privacy_generation": 1}
    accepted = asyncio.Event()

    async def handler(envelope):
        accepted.set()
        return {
            "scope": scope,
            "operation_id": envelope["payload"]["operation_id"],
            "status": "accepted",
            "code": "ok",
        }

    async with running(request=handler) as (runtime, reader):
        runtime._start_child_task(message(runtime), asyncio.Event().wait())
        stop = stop_payload(scope)
        async with runtime._write_lock:
            reader.feed_data(encode_frame(message(runtime, "control_request", stop)))
            await asyncio.wait_for(accepted.wait(), 1)
            # A blocked writer can wait longer than a state request's timeout
            # while still within the command deadline.
            await asyncio.sleep(0.15)
        await until(lambda: bool(runtime._writer.messages))
        proof = {"scope": scope, "operation_id": stop["operation_id"]}
        assert (
            runtime._admit_child(message(runtime, "control_state_request", proof)).lane
            == "siren_confirmation"
        )
        reader.feed_data(encode_frame(message(runtime, "control_request", stop_payload(scope))))
        await until(lambda: len(runtime._writer.messages) == 2)
        assert runtime._stop_confirmations
    assert not runtime._stop_confirmations


@pytest.mark.asyncio
async def test_expired_or_uncertain_stop_cannot_reserve_a_state_read(monkeypatch):
    monkeypatch.setattr("halo_server.homekit.runtime.MAX_CHILD_REQUESTS", 1)
    monkeypatch.setattr("halo_server.homekit.runtime.STOP_CONFIRMATION_SECONDS", 0)
    scope = ACCOUNT | {"camera_id": "42", "device_generation": 1, "privacy_generation": 1}

    async def handler(envelope):
        return {
            "scope": scope,
            "operation_id": envelope["payload"]["operation_id"],
            "status": status,
            "code": "ok" if status == "accepted" else "timeout",
        }

    async with running(request=handler) as (runtime, reader):
        runtime._start_child_task(message(runtime), asyncio.Event().wait())
        for status in ("unknown", "accepted"):
            stop = stop_payload(scope)
            reader.feed_data(encode_frame(message(runtime, "control_request", stop)))
            await until(lambda: bool(runtime._writer.messages))
            assert runtime._writer.messages.pop()["payload"]["status"] == status
            if status == "unknown":
                assert not runtime._stop_confirmations
            proof = {"scope": scope, "operation_id": stop["operation_id"]}
            with pytest.raises(HomeKitProtocolError, match="too many"):
                runtime._admit_child(message(runtime, "control_state_request", proof))
