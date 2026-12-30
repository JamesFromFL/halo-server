"""Inventory and event progress with saturated control channels and large graphs."""

import asyncio
import time
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from test_homekit_bridge import ADAPTER, NODE, wait_until
from test_homekit_protocol_s12 import fixture
from test_homekit_runtime_bursts import ACCOUNT, message, running
from test_homekit_storage_owner import pairing_directory

from halo_server.homekit.ipc import HomeKitProtocolError
from halo_server.homekit.runtime import MAX_CHILD_REQUESTS, HomeKitRuntime


@pytest.mark.asyncio
@pytest.mark.parametrize("synchronize_first", [False, True])
async def test_one_inventory_and_one_event_sync_reservation_in_either_order(synchronize_first):
    hold = asyncio.Event()
    async with running() as (runtime, _):
        sync = [
            message(
                runtime, "inventory_request", {"scope": ACCOUNT, "revision": 0, "cursor": None}
            ),
            message(runtime, "event_sync", {"scope": ACCOUNT, "epoch": None, "sequence": 0}),
        ]
        scope = ACCOUNT | {"camera_id": "42", "device_generation": 1, "privacy_generation": 1}
        reads = [
            message(
                runtime, "control_state_request", {"scope": scope, "operation_id": str(uuid4())}
            )
            for _ in range(MAX_CHILD_REQUESTS)
        ]
        ordered = sync + reads if synchronize_first else reads + sync
        for item in ordered:
            runtime._start_child_task(item, hold.wait())
        assert len(runtime._child_tasks) == MAX_CHILD_REQUESTS + 2
        for item in [*sync, reads[0]]:
            with pytest.raises(HomeKitProtocolError, match="too many"):
                runtime._admit_child(item)
        assert await runtime.request("ping", {}, expected="pong") == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("count", [7, 32, 64, 96])
async def test_compiled_adapter_configures_paged_inventory_while_events_and_heartbeat_flow(
    tmp_path, count
):
    # Exercise the real private channels and manager with publication disabled.
    page = fixture("inventory_page")["payload"]
    account, prototype = page["scope"], page["devices"][0]
    cameras = [
        prototype | {"scope": prototype["scope"] | {"camera_id": str(i)}} for i in range(count)
    ]
    entries = [
        {
            "camera_id": str(i),
            "accessory_id": str(uuid4()),
            "username": f"02:11:22:33:44:{i:02X}",
            "doorbell": False,
            "audio": None,
        }
        for i in range(count)
    ]
    pages = (count + 31) // 32
    cursors = [None] + [str(uuid4()) for _ in range(pages - 1)] + [None]
    configured, updated = [], []
    epoch = str(uuid4())
    synced = asyncio.Event()
    inventory_requests = 0

    async def request(envelope):
        nonlocal inventory_requests
        kind, payload = envelope["kind"], envelope["payload"]
        if kind == "inventory_request":
            inventory_requests += 1
            index = cursors.index(payload["cursor"])
            return page | {
                "revision": len(updated) + 1,
                "cursor": payload["cursor"],
                "next_cursor": cursors[index + 1],
                "devices": cameras[32 * index : 32 * (index + 1)],
                "total": count,
            }
        if kind == "policy_update":
            scope = payload["scope"]
            camera = cameras[int(scope["camera_id"])]
            assert camera["scope"] == scope
            camera["scope"]["privacy_generation"] += 1
            updated.append(scope["camera_id"])
            await runtime.send(
                "event_state",
                {
                    "scope": cameras[0]["scope"],
                    "epoch": epoch,
                    "sequence": len(updated),
                    "synchronized": True,
                    "source_state": "connected",
                    "motion": True,
                    "ttl_ms": 30000,
                    "expires_at_ms": int(time.monotonic() * 1000) + 30000,
                },
            )
            if len(updated) == count // 2:
                assert await runtime.request("ping", {}, expected="pong") == {}
            return {"scope": scope, "accepted": True, "code": "ok"}
        assert kind == "event_sync"
        synced.set()
        return {
            "scope": account,
            "accepted": True,
            "code": "ok",
            "epoch": epoch,
            "sequence": len(updated),
        }

    async def notice(envelope):
        if envelope["kind"] == "accessory_status":
            configured.append(envelope["payload"]["configured"])

    runtime = HomeKitRuntime(
        NODE,
        ADAPTER / "main.js",
        build_id="inventory-capacity",
        pairing_directory=pairing_directory(tmp_path),
        on_request=request,
        on_notice=notice,
        on_retired=AsyncMock(),
        max_restarts=0,
    )
    try:
        await runtime.start()
        await runtime.send("inventory_reset", {"scope": account, "revision": 1})
        await wait_until(lambda: inventory_requests == pages)
        for index in range(pages):
            result = await runtime.request(
                "accessory_config",
                {
                    "scope": account,
                    "revision": 1,
                    "generation": 1,
                    "page_index": index,
                    "total_pages": pages,
                    "entries": entries[32 * index : 32 * (index + 1)],
                    "media_ready": False,
                },
                expected="accessory_config_ack",
            )
            assert result["accepted"]
        await wait_until(lambda: synced.is_set() and count in configured)
        assert sorted(updated, key=int) == [str(i) for i in range(count)]
        assert inventory_requests <= pages * (count + 1)
        assert await runtime.request("ping", {}, expected="pong") == {}
    finally:
        await runtime.stop()
