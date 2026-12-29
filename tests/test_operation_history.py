"""Regression tests at and beyond the original lifetime command limits."""

import asyncio
import json
import time
from types import SimpleNamespace
from uuid import uuid4

import pytest
from test_device_light import command, policy_request, ready
from test_web_operations import paths as paths  # noqa: F401

from halo_server.api.admin import AdminProtocolError
from halo_server.devices.ipc import DeviceBridgeProtocolError
from halo_server.devices.runtime import DeviceBridgeRuntime
from halo_server.homekit.broker import HomeKitBroker
from halo_server.web.errors import WebError
from halo_server.web.operations import MAX_OPERATIONS, Journal, JournalError, Operations
from halo_server.web.server import WebHealth


def uid():
    return str(uuid4())


async def test_five_thousand_commands_across_both_adapters(tmp_path):
    async def setter(payload, current):
        return {"accepted": True, "observed_on": payload["target"]}

    accepted = []

    async def result(request, response):
        accepted.append(response["accepted"])

    rt = DeviceBridgeRuntime(tmp_path, tmp_path, build_id="fixture", on_light_set=setter)
    boot = rt._boot_id = uid()
    rt._handshake_complete = True
    rt._writer = object()
    rt._send_command_result = result
    account = dict(profile_id=uid(), account_generation=1)
    child = dict(
        device_id="1" * 64,
        accessory_uuid=uid(),
        mappings=["lightbulb"],
        available=True,
        light=dict(control_enabled=True, on=False),
    )
    config = dict(scope=account, registry_revision=1, sequence=1)
    rt._accept_publication(
        dict(**config, children=[child], expires_at_ms=int(time.monotonic() * 1000) + 60000)
    )
    writes = []

    async def write(*args):
        writes.append(args[-1])

    broker = HomeKitBroker(SimpleNamespace(set_control=write), None)
    broker.boot_id = boot
    scope = dict(**account, camera_id="lamp", device_generation=1, privacy_generation=1)
    for i in range(5002):
        enabled = i < 5001
        msg = dict(
            v=1,
            kind="light_set",
            request_id=uid(),
            boot_id=boot,
            payload=dict(
                **config,
                device_id=child["device_id"],
                accessory_uuid=child["accessory_uuid"],
                target=enabled,
            ),
        )
        await rt._dispatch_command(msg)
        await asyncio.sleep(0)
        camera = dict(
            v=1,
            kind="control_request",
            request_id=uid(),
            boot_id=boot,
            payload=dict(scope=scope, operation_id=uid(), control="light", enabled=enabled),
        )
        assert (await broker.request(camera))["status"] == "accepted"
        if not i:
            first_msg, first_camera = msg, camera
    assert len(accepted) == len(writes) == 5002 and all(accepted) and writes[-1] is False
    assert (await broker.request(first_camera))["code"] == "conflict"
    with pytest.raises(DeviceBridgeProtocolError):
        await rt._dispatch_command(first_msg)
    assert len(accepted) == len(writes) == 5002


async def test_light_renewals_allow_off_and_fence_old_ids(tmp_path):
    _, _, sessions, monitor, provider, row = await ready(tmp_path)
    calls = []

    async def set_light(device, target, **params):
        calls.append(target)
        return {"status": "confirmed", "code": None, "possibly_sent": True, "on": target}

    provider.set_light = set_light
    try:
        await monitor.light.configure(**policy_request(sessions, monitor, row))
        first = command(sessions, monitor, row)
        await monitor.light.set_light(**first)
        for _ in range(5000):
            await monitor.light.set_light(**command(sessions, monitor, row))
        await monitor.light.set_light(**command(sessions, monitor, row, target=False))
        with pytest.raises(AdminProtocolError, match="expired"):
            await monitor.light.set_light(**first)
        assert len(monitor.light._operations) <= 256 and len(calls) == 5002 and calls[-1] is False
    finally:
        await monitor.close()


def seed(identifier, status="completed"):
    return dict(
        operation_id=identifier,
        kind="control",
        digest="0" * 64,
        status=status,
        code="ok",
        result=None,
        possibly_sent=status == "unknown",
    )


async def test_journal_retires_over_five_thousand_receipts_across_restart(paths):  # noqa: F811
    ops = Operations(paths)
    first, uncertain = uid(), uid()
    ops.store.save(
        Journal(
            entries=(seed(uncertain, "pending"), seed(first))
            + tuple(seed(uid()) for _ in range(MAX_OPERATIONS - 2))
        )
    )
    await ops.start()
    sent = []

    async def send():
        sent.append(1)
        return {"status": "accepted"}

    second = uid()
    for i in range(1000):
        result = await ops.run(uid() if i else second, "control", {}, send)
        assert result["status"] == "completed"
    assert len(ops.rows) < 130 and len(ops.tasks) <= 1
    await ops.close()
    ops = Operations(paths)
    await ops.start()
    for identifier in (first, second, uncertain):
        with pytest.raises(WebError) as error:
            await ops.run(identifier, "control", {}, send)
        assert error.value.code == "operation_conflict"
    assert ops.get(uncertain)["code"] == "interrupted"
    assert len(sent) == 1000 and ops.availability()["accepting_operations"]
    await ops.close()


async def test_health_distinguishes_full_unresolved_journal_and_stop_after_restart(paths):  # noqa: F811
    ops = Operations(paths)
    ops.store.save(Journal(entries=tuple(seed(uid(), "unknown") for _ in range(MAX_OPERATIONS))))
    for _ in range(2):
        ops = Operations(paths)
        await ops.start()
        health = WebHealth(
            SimpleNamespace(
                draining=False,
                state=SimpleNamespace(boot_id=uid()),
                web_status=ops.availability,
                pending_operations=0,
            )
        )
        health.ready = True
        local = await health.handle("status", {})
        assert local["web"]["read_available"] and not local["accepting_operations"]
        assert local["web"]["write_blocked_reason"] == "capacity"
        assert local["web"]["operation_capacity"] == 0 and local["web"]["siren_stop_available"]
        await ops.close()


async def test_failed_receipt_disables_admission_and_reports_read_only(paths, monkeypatch):  # noqa: F811
    ops = Operations(paths)
    await ops.start()

    def fail(*args):
        raise OSError

    async def send():
        monkeypatch.setattr(ops.store, "update", fail)
        return {}

    identifier = uid()
    receipt = await ops.run(identifier, "configuration", {}, send)
    assert receipt["possibly_sent"] and receipt["status"] == "unknown"
    assert not ops.availability()["accepting_operations"]
    assert ops.availability()["write_blocked_reason"] == "journal_unavailable"
    await ops.close()
    ops = Operations(paths)
    await ops.start()
    assert ops.get(identifier)["code"] == "interrupted"
    await ops.close()


async def test_interrupted_archive_and_last_slot_do_not_replay(paths, monkeypatch):  # noqa: F811
    ops = Operations(paths)
    first = uid()
    unresolved = [seed(uid(), "unknown") for _ in range(MAX_OPERATIONS - 1)]
    ops.store.save(Journal(entries=tuple(unresolved + [seed(first)])))
    original = ops.store._write_locked

    def fail(*args):
        raise OSError("fixture interruption after archive commit")

    monkeypatch.setattr(ops.store, "_write_locked", fail)
    with pytest.raises(JournalError, match="Cannot access"):
        await ops.start()
    monkeypatch.setattr(ops.store, "_write_locked", original)
    await ops.close()
    ops = Operations(paths)
    await ops.start()
    calls = []

    async def send():
        calls.append(True)
        return {"status": "accepted"}

    for _ in range(2):
        receipt = await ops.run(uid(), "control", {}, send)
        assert receipt["status"] == "completed"
        assert ops.get(receipt["operation_id"]) == receipt
    with pytest.raises(WebError, match="expired"):
        await ops.run(first, "control", {}, send)
    assert len(calls) == 2
    await ops.close()


async def test_nonretirable_byte_limit_disables_only_ordinary_writes(paths):  # noqa: F811
    ops = Operations(paths)
    # Leave just under one maximum-size result of headroom.
    sample = seed(uid(), "unknown") | {"result": {"value": "x" * 16000}}
    count = (4 * 1024 * 1024 - 128) // (len(json.dumps(sample, separators=(",", ":"))) + 1)
    rows = tuple(sample | {"operation_id": uid()} for _ in range(count))
    ops.store.save(Journal(entries=rows))
    await ops.start()
    assert ops.availability()["write_blocked_reason"] == "capacity"
    assert ops.availability()["siren_stop_available"]
    await ops.close()
