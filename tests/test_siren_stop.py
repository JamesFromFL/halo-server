"""Siren Stop must remain usable under load. All setters and transports are fixtures."""

import asyncio
from uuid import uuid4

import pytest
from test_homekit_broker import permit, request, setup_broker
from test_native_service import Camera, service_fixture
from test_owner_admin import control
from test_web_http import console as console  # noqa: F401
from test_web_operations import paths as paths  # noqa: F401

from halo_server.api.admin import AdminProtocolError
from halo_server.homekit.broker import MAX_WRITE_OPERATIONS
from halo_server.owner_client import AdminClientError
from halo_server.web.errors import WebError
from halo_server.web.operations import MAX_OPERATIONS, Journal, Operations


def siren(enabled=False, camera="42"):
    return dict(
        profile_id="profile-a",
        account_generation=1,
        camera_id=camera,
        device_generation=1,
        operation_id=str(uuid4()),
        control="siren",
        enabled=enabled,
    )


async def test_stop_during_save_survives_disconnect_and_deduplicates_after_restart(paths):  # noqa: F811
    ops = Operations(paths)
    await ops.start()
    saving, release, stopping, finish = (asyncio.Event() for _ in range(4))
    calls = []
    command = siren()
    identifier = command["operation_id"]

    async def save():
        saving.set()
        await release.wait()
        return {"revision": 2}

    async def stop():
        calls.append("stop")
        stopping.set()
        await finish.wait()
        raise AdminClientError("request_failed", "fixture lost its reply")

    save_task = asyncio.create_task(ops.run(str(uuid4()), "configuration", {}, save))
    await saving.wait()
    waiter = asyncio.create_task(ops.run(identifier, "control", command, stop))
    try:
        await asyncio.wait_for(stopping.wait(), 1)
        assert ops.pending == 2
        for params in (siren(True), siren() | {"control": "light"}):
            with pytest.raises(WebError, match="pending"):
                await ops.run(params["operation_id"], "control", params, stop)
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter
        finish.set()
        assert (await ops.run(identifier, "control", command, stop))["status"] == "unknown"
        assert not save_task.done()
    finally:
        release.set()
        finish.set()
        await asyncio.gather(save_task, waiter, return_exceptions=True)
        await ops.close()

    reopened = Operations(paths)
    await reopened.start()
    try:
        assert (await reopened.run(identifier, "control", command, stop))["possibly_sent"]
        with pytest.raises(WebError) as error:
            await reopened.run(identifier, "control", command | {"enabled": True}, stop)
        assert error.value.code == "operation_conflict"
        assert calls == ["stop"]
    finally:
        await reopened.close()


async def test_full_ordinary_journal_cannot_use_up_stop_receipts(paths):  # noqa: F811
    ops = Operations(paths)
    rows = tuple(
        dict(
            operation_id=str(uuid4()),
            kind="control",
            digest="b" * 64,
            status="completed",
            code="ok",
            result={"status": "accepted"},
            possibly_sent=False,
        )
        for _ in range(MAX_OPERATIONS)
    )
    ops.store.save(Journal(entries=rows))
    calls = []

    async def stop():
        calls.append("stop")
        return {"status": "accepted"}

    for _ in range(2):
        ops = Operations(paths)
        await ops.start()
        try:
            value = siren()
            receipt = await ops.run(value["operation_id"], "control", value, stop)
            assert receipt["status"] == "completed"
            with pytest.raises(WebError) as error:
                await ops.run(rows[0]["operation_id"], "control", siren(True), stop)
            assert error.value.code == "operation_conflict"
            assert ops.get(rows[-1]["operation_id"])["status"] == "completed"
        finally:
            await ops.close()
    assert calls == ["stop", "stop"]


async def test_stop_overtakes_queued_on_and_saturated_web_rpc_pool(console):  # noqa: F811
    headers = await console.enroll()
    writes = []
    pool = console.web.pool

    async def write(**params):
        writes.append(params["enabled"])
        return {"status": "accepted"}

    console.owner.camera_control = write

    async def send(command):
        response = await console.call("POST", "/controls", json=command, headers=headers)
        assert response.status == 200
        return (await response.json())["result"]

    held = 0
    while not pool.semaphore.locked():
        await pool.semaphore.acquire()
        held += 1
    on = asyncio.create_task(send(siren(True)))
    try:
        async with asyncio.timeout(2):
            while not pool.waiting:
                await asyncio.sleep(0.005)
        assert (await asyncio.wait_for(send(siren()), 1))["status"] == "completed"
    finally:
        for _ in range(held):
            pool.semaphore.release()
        start = await on
    assert start["status"] == "rejected" and not start["possibly_sent"]
    assert writes == [False]


async def test_stop_has_daemon_capacity_and_does_not_wait_on_lighting(tmp_path):
    camera = Camera(capabilities=("video", "light", "siren"))
    service, client, _ = service_fixture(tmp_path, cameras=[camera])
    page = await service.handle_admin("camera_control_list", {})
    command = control(page["cameras"][0], page, control="siren", enabled=False)
    calls = []

    async def setter(seconds):
        calls.append(seconds)

    camera.async_set_siren = setter
    admin = service._owner_admin
    done = asyncio.get_running_loop().create_future()
    done.set_result({"status": "accepted"})
    for _ in range(4096):
        admin.controls[str(uuid4())] = (None, done)
    oldest = next(iter(admin.controls))
    assert (
        await service.handle_admin(
            "camera_control", command | {"operation_id": str(uuid4()), "enabled": True}
        )
    )["status"] == "accepted"
    with pytest.raises(AdminProtocolError) as error:
        await service.handle_admin(
            "camera_control", command | {"operation_id": oldest, "enabled": True}
        )
    assert error.value.code == "operation_conflict"
    async with service._camera_control_lock("42"):
        for _ in range(2):
            result = await asyncio.wait_for(service.handle_admin("camera_control", command), 1)
            assert result["status"] == "accepted"
    assert calls == [30, 0] and client.submissions == 2


async def test_stop_has_homekit_capacity_without_permitting_replay(tmp_path):
    camera = Camera(capabilities=("video", "siren"))
    broker, boot, *_ = await setup_broker(tmp_path, cameras=[camera])
    writes = []

    async def setter(seconds):
        writes.append(seconds)

    camera.async_set_siren = setter
    try:
        scope = await permit(broker, boot, controls=True)
        broker._writes.update(str(uuid4()) for _ in range(MAX_WRITE_OPERATIONS))
        value = dict(scope=scope, operation_id=str(uuid4()), control="siren", enabled=False)
        assert (await broker.request(request(boot, "control_request", value)))[
            "status"
        ] == "accepted"
        assert (await broker.request(request(boot, "control_request", value)))["code"] == "conflict"
        start = value | {"operation_id": str(uuid4()), "enabled": True}
        assert (await broker.request(request(boot, "control_request", start)))["code"] == "ok"
        assert writes == [0, 30]
    finally:
        await broker.retired(boot)


async def test_stop_follows_sent_start_and_supersedes_unsent_start(tmp_path):
    camera = Camera(capabilities=("video", "siren"))
    service, _, _ = service_fixture(tmp_path, cameras=[camera])
    started, release = asyncio.Event(), asyncio.Event()
    calls = []

    async def setter(seconds):
        calls.append(seconds)
        if seconds:
            started.set()
            await release.wait()

    camera.async_set_siren = setter
    first = asyncio.create_task(service._set_camera_control("42", "siren", True))
    await asyncio.wait_for(started.wait(), 1)
    queued = asyncio.create_task(service._set_camera_control("42", "siren", True))
    stop = asyncio.create_task(service._set_camera_control("42", "siren", False))
    await asyncio.sleep(0)
    assert calls == [30] and not stop.done()
    release.set()
    results = await asyncio.gather(first, queued, stop, return_exceptions=True)
    assert calls == [30, 0]
    assert results[0] is results[2] is None
    assert results[1].code == "control_superseded"


async def test_full_ordinary_byte_budget_does_not_disable_stop(paths, monkeypatch):  # noqa: F811
    ops = Operations(paths)
    await ops.start()
    # Allow the ordinary pending row, then overflow its result on disk.
    monkeypatch.setattr(ops.store, "_max_bytes", 512)
    calls = []

    async def save():
        return {"saved": "x" * 1024}

    async def stop():
        calls.append(0)
        return {"status": "accepted"}

    try:
        receipt = await ops.run(str(uuid4()), "configuration", {}, save)
        assert receipt["status"] == "unknown" and receipt["code"] == "journal_unavailable"
        with pytest.raises(WebError):
            await ops.run(str(uuid4()), "configuration", {}, save)
        command = siren()
        result = await ops.run(command["operation_id"], "control", command, stop)
        assert result["status"] == "completed" and calls == [0]
    finally:
        await ops.close()
    with pytest.raises(WebError) as error:
        await ops.run(str(uuid4()), "control", siren(), stop)
    assert error.value.code == "service_stopping" and calls == [0]


async def test_stop_is_the_only_control_admitted_when_web_requests_are_full(console):  # noqa: F811
    headers = await console.enroll()
    calls = []

    async def write(**params):
        calls.append(params["enabled"])
        return {"status": "accepted"}

    console.owner.camera_control = write
    console.web.active_requests = 32
    try:
        for value in (siren(True), siren() | {"control": "light"}):
            response = await console.call("POST", "/controls", json=value, headers=headers)
            assert response.status == 429
        response = await console.call("POST", "/controls", json=siren(), headers=headers)
        assert response.status == 200
        assert calls == [False]
    finally:
        console.web.active_requests = 0


async def test_admin_socket_retains_stop_capacity_with_ordinary_peers_connected(tmp_path):
    from halo_server.api.admin import MAX_CONNECTIONS
    from halo_server.owner_client import AdminClient

    camera = Camera(capabilities=("video", "siren"))
    service, _, _ = service_fixture(tmp_path, cameras=[camera])
    page = await service.handle_admin("camera_control_list", {})
    off = control(page["cameras"][0], page, control="siren", enabled=False)
    calls = []

    async def setter(seconds):
        calls.append(seconds)

    camera.async_set_siren = setter
    server = service._admin
    # Use a short path under pytest's temporary base for the Unix socket.
    server.socket_path = tmp_path / "run" / "a"
    peers = []
    await server.start()
    try:
        for _ in range(MAX_CONNECTIONS):
            peers.append(await asyncio.open_unix_connection(server.socket_path))
        async with asyncio.timeout(2):
            while len(server._connections) != MAX_CONNECTIONS:
                await asyncio.sleep(0)
        owner = AdminClient(server.socket_path)
        with pytest.raises(AdminClientError):
            await owner.camera_control(**(off | {"enabled": True}))
        result = await owner.camera_control(**off)
        assert result["status"] == "accepted" and calls == [0]
    finally:
        for _, writer in peers:
            writer.close()
        await server.stop()


async def test_pending_homekit_starts_cannot_consume_stop_slots():
    from test_homekit_controller import configured

    from halo_server.homekit.models import HomeKitOperationError

    controller, backend, boot, scopes = await configured(3)
    release = asyncio.Event()
    calls = []

    async def write(scope, control, on, *, admission):
        assert admission()
        calls.append(on)
        if on:
            await release.wait()

    backend.set_control = write
    starts = [
        asyncio.create_task(controller.set_control(boot, scope, "siren", True))
        for scope in scopes[:2]
    ]
    try:
        async with asyncio.timeout(2):
            while len(calls) < 2:
                await asyncio.sleep(0)
            with pytest.raises(HomeKitOperationError) as error:
                await controller.set_control(boot, scopes[2], "siren", True)
            assert error.value.code == "busy"
            await controller.set_control(boot, scopes[0], "siren", False)
            assert calls == [True, True, False]
    finally:
        release.set()
        await asyncio.gather(*starts)
        await controller.close()


async def test_stop_waits_for_cancelled_sdk_setter_to_finish(tmp_path):
    camera = Camera(capabilities=("video", "siren"))
    service, client, _ = service_fixture(tmp_path, cameras=[camera])
    started, cancelling, release = (asyncio.Event() for _ in range(3))
    calls = []

    async def setter(seconds):
        if seconds:
            started.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelling.set()
                await release.wait()
        calls.append(seconds)

    camera.async_set_siren = setter
    first = asyncio.create_task(service._set_camera_control("42", "siren", True))
    await asyncio.wait_for(started.wait(), 1)
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    await asyncio.wait_for(cancelling.wait(), 1)
    stop = asyncio.create_task(service._set_camera_control("42", "siren", False))
    try:
        async with asyncio.timeout(1):
            while client.submissions != 2:
                await asyncio.sleep(0)
        # Run the submitted callback and the resulting SDK task.
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert not calls
    finally:
        release.set()
        await asyncio.wait_for(stop, 1)
    assert calls == [30, 0]


async def test_stop_during_unix_connect_revokes_unsent_start(paths, monkeypatch):  # noqa: F811
    from halo_server.api.admin import AdminServer
    from halo_server.web.routes import WebConsole

    web = WebConsole(paths, None)
    calls = []
    connecting, release = asyncio.Event(), asyncio.Event()
    connect = asyncio.open_unix_connection

    async def handler(method, params):
        assert method == "camera_control"
        calls.append(params["enabled"])
        return {"status": "accepted"}

    async def delayed(*args, **kwargs):
        if not connecting.is_set():
            connecting.set()
            await release.wait()
        return await connect(*args, **kwargs)

    async def send(value):
        return await web.operations.run(
            value["operation_id"], "control", value, lambda: web.client.camera_control(**value)
        )

    server = AdminServer(paths.runtime_directory / "a", handler)
    web.client.socket_path = server.socket_path
    await server.start()
    await web.operations.start()
    monkeypatch.setattr(asyncio, "open_unix_connection", delayed)
    start = asyncio.create_task(send(siren(True)))
    try:
        await asyncio.wait_for(connecting.wait(), 1)
        assert (await send(siren()))["status"] == "completed"
        release.set()
        receipt = await start
        assert receipt["status"] == "rejected" and not receipt["possibly_sent"]
        assert calls == [False]
    finally:
        release.set()
        await asyncio.gather(start, return_exceptions=True)
        await web.operations.close()
        await server.stop()
