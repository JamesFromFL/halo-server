"""Exercise the live video request path without cameras or an adapter process."""

import asyncio
import logging
import socket
import threading
import time
from dataclasses import asdict
from types import SimpleNamespace
from uuid import uuid4

import pytest
from test_homekit_bridge import ADAPTER, NODE
from test_homekit_broker import request
from test_homekit_controller import configured
from test_homekit_live import CONFIG, KEY, SALT, DeferredAdapter, Handle, encoded_picture, prepared
from test_homekit_video_broker import sample

from halo_server.homekit import runtime
from halo_server.homekit.broker import HomeKitBroker
from halo_server.homekit.ipc import HomeKitProtocolError, validate_reply
from halo_server.homekit.models import HomeKitOperationError
from halo_server.media.homekit_live import HomeKitLiveManager


def handler(on_request):
    replies = []

    async def send(reply, **_kwargs):
        replies.append(reply)

    adapter = runtime.HomeKitRuntime(
        NODE,
        ADAPTER / "main.js",
        build_id="live-recovery",
        on_retired=on_request,
        on_request=on_request,
    )
    adapter._send_envelope = send
    return adapter, replies


async def prepare(manager, boot, scope, receiver, identity):
    return await manager.prepare(
        boot,
        scope,
        identity,
        source_address="127.0.0.1",
        target_address="127.0.0.1",
        address_version="ipv4",
        target_port=receiver.getsockname()[1],
        key=KEY,
        salt=SALT,
    )


@pytest.mark.asyncio
async def test_wire_stop_fences_immediately_while_ten_second_close_spares_second_camera():
    controller, backend, boot, (a, b) = await configured(2)
    manager = HomeKitLiveManager(controller, adapter_factory=DeferredAdapter)
    receiver = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    receiver.bind(("127.0.0.1", 0))
    first, second = str(uuid4()), str(uuid4())
    close_entered, close_release = threading.Event(), threading.Event()

    async def dispatch(message):
        return await HomeKitBroker._video_request(
            SimpleNamespace(live_manager=manager), boot, message["kind"], message["payload"]
        )

    adapter, replies = handler(dispatch)
    try:
        await prepare(manager, boot, a, receiver, first)
        await manager.start(boot, a, first, CONFIG)
        await prepare(manager, boot, b, receiver, second)
        await manager.start(boot, b, second, CONFIG)
        slow, other = backend.resources
        original_close = slow.close

        def delayed_close():
            close_entered.set()
            assert close_release.wait(20)
            original_close()

        slow.close = delayed_close
        old = manager._sessions[first]
        stop = request(boot, "video_stop", {"scope": asdict(a), "session_id": first})
        async with asyncio.timeout(1):
            start = time.monotonic()
            await adapter._dispatch(stop)
            logging.info("Fenced STOP reply after %.6f s", time.monotonic() - start)
            validate_reply(stop, replies[0])
            assert replies[0]["payload"]["status"] == "accepted"
            assert old.retired and old.socket.fileno() == -1
            assert await asyncio.to_thread(close_entered.wait, 1)
        # Pass both the former five-second request and cleanup deadlines.
        for i in range(10):
            await asyncio.sleep(1)
            assert not slow.closed and not other.closed
            assert controller.pending_resources == manager.pending_resources == 2
            before = manager._sessions[second].packets
            other.buffer.append_video(encoded_picture(), (i + 1) * 90000)
            async with asyncio.timeout(1):
                while manager._sessions[second].packets <= before:
                    await asyncio.sleep(0.005)
        close_release.set()
        async with asyncio.timeout(1):
            while first in manager._sessions:
                await asyncio.sleep(0.005)
        assert slow.closed and slow.closes == 1 and not other.closed
        assert controller.pending_resources == manager.pending_resources == 1
        assert manager._sessions[second].state == "active"
    finally:
        close_release.set()
        await manager.close()
        await controller.detach()
        receiver.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("revoked", [False, True])
async def test_rapid_prepare_waits_for_close_and_rechecks_authority(revoked):
    manager, controller, first, _, receiver = await prepared(adapter_factory=DeferredAdapter)
    boot, scope, handle = controller.boot, controller.scope, controller.handle
    handle.close_entered, handle.close_release = asyncio.Event(), asyncio.Event()
    await manager.start(boot, scope, first, CONFIG)
    stop = asyncio.create_task(manager.stop(boot, scope, first))
    try:
        await asyncio.wait_for(handle.close_entered.wait(), 1)
        next_id = str(uuid4())
        start = time.monotonic()
        pending = asyncio.create_task(prepare(manager, boot, scope, receiver, next_id))
        await asyncio.sleep(0.01 if revoked else 1.5)
        controller.allowed = not revoked
        assert not handle.closed and controller.opens == 1
        handle.close_release.set()
        if revoked:
            with pytest.raises(HomeKitOperationError) as rejected:
                await pending
            assert rejected.value.code == "policy_denied"
        else:
            await asyncio.wait_for(pending, 1)
            assert handle.closed and first not in manager._sessions
            controller.handle = Handle()
            await manager.start(boot, scope, next_id, CONFIG)
            logging.info("Rapid replacement started after %.6f s", time.monotonic() - start)
            assert controller.opens == 2
    finally:
        handle.close_release.set()
        await stop
        receiver.close()
        await manager.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kind", ["video_prepare", "video_start", "video_reconfigure", "video_stop"]
)
@pytest.mark.parametrize("fault", [TimeoutError, RuntimeError])
async def test_video_operation_failure_returns_correlated_rejection(kind, fault):
    async def failed(_request):
        raise fault("not-for-export")

    adapter, replies = handler(failed)
    message = request(str(uuid4()), kind, sample(kind))
    await adapter._dispatch(message)
    validate_reply(message, replies[0])
    result = replies[0]["payload"]
    assert result["status"] == "rejected"
    assert result["code"] == ("timeout" if fault is TimeoutError else "source-failed")
    assert "not-for-export" not in repr(replies)
    if kind == "video_prepare":
        assert result["endpoint"] is None


@pytest.mark.asyncio
async def test_video_protocol_error_still_fails_channel():
    async def failed(_request):
        raise HomeKitProtocolError("stale boot")

    adapter, replies = handler(failed)
    with pytest.raises(HomeKitProtocolError):
        await adapter._dispatch(request(str(uuid4()), "video_prepare", sample("video_prepare")))
    assert not replies


@pytest.mark.asyncio
async def test_video_operation_deadline_still_leaves_time_for_reply(monkeypatch):
    async def stalled(_message):
        await asyncio.Event().wait()

    adapter, replies = handler(stalled)
    monkeypatch.setattr(runtime, "VIDEO_OPERATION_SECONDS", 0.01)
    message = request(str(uuid4()), "video_prepare", sample("video_prepare"))
    await asyncio.wait_for(adapter._dispatch(message), 1)
    validate_reply(message, replies[0])
    assert replies[0]["payload"]["code"] == "timeout"
