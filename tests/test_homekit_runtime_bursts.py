"""Buffered private control bursts remain bounded without starving replies."""

import asyncio
import contextlib
import uuid
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from halo_server.homekit.ipc import decode_body, encode_frame
from halo_server.homekit.runtime import HomeKitRuntime

ACCOUNT = {"profile_id": "00000000-0000-0000-0000-000000000010", "account_generation": 1}
PAGE = {
    "scope": ACCOUNT,
    "revision": 1,
    "cursor": None,
    "next_cursor": None,
    "total": 0,
    "complete": True,
    "devices": [],
}


def message(runtime, kind="status", payload=None, request_id=None):
    return {
        "v": 1,
        "kind": kind,
        "boot_id": runtime.boot_id,
        "request_id": request_id or str(uuid.uuid4()),
        "payload": {"state": "ready", "reason": ""} if payload is None else payload,
    }


class Writer:
    def __init__(self, reader):
        self.reader = reader
        self.messages = []

    def write(self, data):
        envelope = decode_body(data[4:])
        self.messages.append(envelope)
        if envelope["kind"] in {"ping", "shutdown"}:
            self.reader.feed_data(
                encode_frame(
                    {
                        **envelope,
                        "kind": "pong" if envelope["kind"] == "ping" else "shutdown_ack",
                        "payload": {},
                    }
                )
            )

    async def drain(self):
        pass

    def close(self):
        pass

    async def wait_closed(self):
        pass


@contextlib.asynccontextmanager
async def running(*, notice=None, request=None):
    runtime = HomeKitRuntime(
        Path("/unused/node"),
        Path("/unused/main.js"),
        build_id="buffered-fixture",
        on_retired=AsyncMock(),
        on_notice=notice,
        on_request=request,
    )
    runtime._boot_id = str(uuid.uuid4())
    runtime._handshake_complete = True
    runtime.state = "ready"
    runtime._terminate = AsyncMock()
    reader = asyncio.StreamReader()
    runtime._writer = Writer(reader)
    runtime._reader_task = asyncio.create_task(runtime._read(reader))
    try:
        yield runtime, reader
    finally:
        runtime._stopping.set()
        await runtime._cleanup()


async def until(predicate):
    async with asyncio.timeout(1):
        while not predicate():
            await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_buffered_status_burst_keeps_adapter_and_latest_observation():
    observed = []

    async def notice(envelope):
        observed.append(envelope["payload"]["reason"])

    async with running(notice=notice) as (runtime, reader):
        reader.feed_data(
            b"".join(
                encode_frame(message(runtime, payload={"state": "ready", "reason": str(index)}))
                for index in range(17)
            )
        )
        await until(lambda: observed and observed[-1] == "16")
        assert not runtime._terminate.called
        assert len(runtime._notice_queue) <= 3
        assert not runtime._child_tasks
        assert await runtime.request("ping", {}, expected="pong") == {}


@pytest.mark.asyncio
async def test_buffered_immediate_requests_do_not_exhaust_concurrent_handler_limit():
    observed = []

    async def request(envelope):
        observed.append(envelope["request_id"])
        return PAGE

    async with running(request=request) as (runtime, reader):
        reader.feed_data(
            b"".join(
                encode_frame(
                    message(
                        runtime,
                        "inventory_request",
                        {
                            "scope": ACCOUNT,
                            "revision": 0,
                            "cursor": None,
                        },
                    )
                )
                for _ in range(80)
            )
        )
        await until(lambda: len(observed) == 80)
        assert not runtime._terminate.called
        assert await runtime.request("ping", {}, expected="pong") == {}


@pytest.mark.asyncio
async def test_full_request_lane_and_slow_notice_lane_keep_heartbeat_responsive():
    entered = []
    request_release, notice_release = asyncio.Event(), asyncio.Event()
    notices = []

    async def request(envelope):
        entered.append(envelope["request_id"])
        await request_release.wait()
        return PAGE

    async def notice(envelope):
        notices.append(envelope["payload"]["reason"])
        await notice_release.wait()

    async with running(request=request, notice=notice) as (runtime, reader):
        reader.feed_data(
            b"".join(
                encode_frame(
                    message(
                        runtime,
                        "inventory_request",
                        {
                            "scope": ACCOUNT,
                            "revision": 0,
                            "cursor": None,
                        },
                    )
                )
                for _ in range(16)
            )
        )
        await until(lambda: len(entered) == 16)
        reader.feed_data(
            b"".join(
                encode_frame(message(runtime, payload={"state": "ready", "reason": str(index)}))
                for index in range(100)
            )
        )
        await until(
            lambda: (
                bool(runtime._notice_queue)
                and runtime._notice_queue["status"]["payload"]["reason"] == "99"
            )
        )
        assert len(runtime._child_tasks) == 16
        assert len(runtime._notice_queue) == 1
        assert len(runtime._active_child_ids) == 18
        assert await runtime.request("ping", {}, expected="pong") == {}
        assert not runtime._terminate.called
        request_release.set()
        notice_release.set()
        await until(lambda: notices[-1] == "99" and not runtime._child_tasks)


@pytest.mark.asyncio
@pytest.mark.parametrize("inventory", [0, 4])
async def test_recording_stop_and_replacement_remain_available_during_saturation(inventory):
    started, waiting = [], asyncio.Event()
    stopped, released = asyncio.Event(), asyncio.Event()

    async def request(envelope):
        kind, data = envelope["kind"], envelope["payload"]
        if kind == "recording_stop":
            stopped.set()
            await released.wait()
            return data | {"status": "stopped", "code": "ok"}
        started.append(envelope["request_id"])
        await waiting.wait()
        if kind == "inventory_request":
            return PAGE
        return data | {
            "status": "eos",
            "code": "ok",
            "kind": None,
            "transfer_id": None,
            "total_bytes": 0,
            "duration_ms": 0,
        }

    async with running(request=request) as (runtime, reader):
        pulls = [
            message(
                runtime,
                "recording_next",
                {
                    "scope": ACCOUNT
                    | {"camera_id": str(n), "device_generation": 1, "privacy_generation": 1},
                    "job_id": str(uuid.uuid4()),
                    "sequence": 0,
                },
            )
            for n in range(16 - inventory)
        ]
        poll = {"scope": ACCOUNT, "revision": 0, "cursor": None}
        requests = pulls + [message(runtime, "inventory_request", poll) for _ in range(inventory)]
        reader.feed_data(b"".join(map(encode_frame, requests)))
        await until(lambda: len(started) == 16)
        first = pulls[0]
        stop = message(
            runtime, "recording_stop", {k: first["payload"][k] for k in ("scope", "job_id")}
        )
        reader.feed_data(
            encode_frame(stop) + encode_frame(message(runtime, "inventory_request", poll))
        )
        await until(lambda: stopped.is_set() and len(started) == 17)
        assert first["request_id"] in runtime._active_child_ids
        assert len(runtime._child_tasks) == 18
        assert await runtime.request("ping", {}, expected="pong") == {}
        released.set()
        await until(lambda: stop["request_id"] not in runtime._active_child_ids)
        assert len(runtime._child_tasks) == 17 and not runtime._terminate.called
        waiting.set()
        await until(lambda: not runtime._child_tasks)
        assert len(runtime._writer.messages) == 19 and not runtime._terminate.called


@pytest.mark.asyncio
async def test_cleanup_has_its_own_finite_limit_and_cannot_free_a_different_scope(monkeypatch):
    monkeypatch.setattr("halo_server.homekit.runtime.MAX_CHILD_CLEANUP", 1)
    async with running(request=AsyncMock(side_effect=asyncio.Event().wait)) as (runtime, reader):
        scope = ACCOUNT | {"camera_id": "1", "device_generation": 1, "privacy_generation": 1}
        owner = {"scope": scope, "job_id": str(uuid.uuid4())}
        wait = asyncio.Event()
        pull = message(runtime, "recording_next", owner | {"sequence": 0})
        runtime._start_child_task(pull, wait.wait())
        wrong = message(
            runtime, "recording_stop", owner | {"scope": scope | {"privacy_generation": 2}}
        )
        runtime._start_child_task(wrong, wait.wait())
        assert sorted(item.lane for item in runtime._child_tasks.values()) == ["active", "cleanup"]
        reader.feed_data(encode_frame(message(runtime, "recording_stop", owner)))
        await until(lambda: runtime._terminate.called)
        assert len(runtime._child_tasks) == 2


@pytest.mark.asyncio
async def test_coalesced_notice_id_still_rejected_if_replayed():
    release = asyncio.Event()
    observed = []

    async def notice(envelope):
        observed.append(envelope["request_id"])
        await release.wait()

    async with running(notice=notice) as (runtime, reader):
        first, replaced, latest = [message(runtime) for _ in range(3)]
        reader.feed_data(encode_frame(first))
        await until(lambda: bool(observed))
        reader.feed_data(b"".join(encode_frame(row) for row in [replaced, latest, replaced]))
        await until(lambda: runtime._terminate.called)
        assert observed == [first["request_id"]]
        assert runtime._notice_queue["status"]["request_id"] == latest["request_id"]


@pytest.mark.asyncio
async def test_notice_from_retired_boot_cannot_enter_observation_lane():
    observed = []

    async def notice(envelope):
        observed.append(envelope)

    async with running(notice=notice) as (runtime, reader):
        stale = message(runtime)
        stale["boot_id"] = str(uuid.uuid4())
        reader.feed_data(encode_frame(stale))
        await until(lambda: runtime._terminate.called)
        assert not observed and not runtime._notice_queue


@pytest.mark.asyncio
async def test_stop_retains_notice_owner_until_cancellation_compensation_joins():
    entered, cancelling, release = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def notice(_envelope):
        entered.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelling.set()
            await release.wait()
            raise

    async with running(notice=notice) as (runtime, reader):
        reader.feed_data(encode_frame(message(runtime)))
        await entered.wait()
        boot = runtime.boot_id
        stop = asyncio.create_task(runtime.stop())
        await asyncio.wait_for(cancelling.wait(), 1)
        assert runtime.boot_id == boot and not stop.done()
        release.set()
        await asyncio.wait_for(stop, 1)
        assert runtime.boot_id is None
        assert runtime._notice_task is None
        assert not runtime._notice_queue and not runtime._active_child_ids


@pytest.mark.asyncio
async def test_mixed_notice_burst_retains_only_latest_three_observations():
    release = asyncio.Event()
    observed = []

    async def notice(envelope):
        observed.append(envelope)
        await release.wait()

    async with running(notice=notice) as (runtime, reader):
        reader.feed_data(encode_frame(message(runtime)))
        await until(lambda: bool(observed))
        rows = []
        for index in range(1, 301):
            rows.extend(
                [
                    message(runtime, payload={"state": "ready", "reason": str(index)}),
                    message(runtime, "error", {"code": "diagnostic", "message": str(index)}),
                    message(
                        runtime,
                        "accessory_status",
                        {
                            "scope": ACCOUNT,
                            "revision": index,
                            "generation": index + 1,
                            "configured": 7,
                            "published": 7,
                            "advertised": 7,
                        },
                    ),
                ]
            )
        reader.feed_data(b"".join(encode_frame(row) for row in rows))
        await until(
            lambda: (
                len(runtime._notice_queue) == 3
                and runtime._notice_queue["accessory_status"]["payload"]["revision"] == 300
            )
        )
        assert len(runtime._active_child_ids) == 4
        assert not runtime._child_tasks and not runtime._terminate.called
        release.set()
        await until(lambda: len(observed) == 4 and runtime._notice_task is None)
        latest = {row["kind"]: row["payload"] for row in observed}
        assert latest["status"]["reason"] == "300"
        assert latest["error"]["message"] == "300"
        assert latest["accessory_status"]["revision"] == 300
        assert not runtime._notice_queue and not runtime._active_child_ids


@pytest.mark.asyncio
async def test_active_notice_duplicate_rejected_after_recent_history_eviction():
    observed = []

    async def notice(envelope):
        observed.append(envelope)
        await asyncio.Event().wait()

    async with running(notice=notice) as (runtime, reader):
        first = message(runtime)
        reader.feed_data(encode_frame(first))
        await until(lambda: bool(observed))
        reader.feed_data(
            b"".join(
                encode_frame(
                    message(runtime, "error", {"code": "diagnostic", "message": str(index)})
                )
                for index in range(300)
            )
        )
        await until(
            lambda: (
                runtime._notice_queue.get("error", {}).get("payload", {}).get("message") == "299"
            )
        )
        assert first["request_id"] not in runtime._child_history
        assert first["request_id"] in runtime._active_child_ids
        reader.feed_data(encode_frame(first))
        await until(lambda: runtime._terminate.called)
        assert observed == [first]
