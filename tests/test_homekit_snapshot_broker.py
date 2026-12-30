"""READY, transfer reservation and terminal image delivery have exact owners."""

import asyncio
from dataclasses import asdict
from types import SimpleNamespace
from uuid import uuid4

import pytest
from test_homekit_broker import permit, request, setup_broker

from halo_server.homekit.bulk import BulkTransferError
from halo_server.homekit.ipc import validate_reply


class Prepared:
    def __init__(self, parameters):
        self.parameters = parameters
        self.chunks = []
        self.cancelled = None
        self.fail_cancel = False
        self.done = asyncio.Event()

    async def send(self, source):
        async for chunk in source:
            assert self.parameters["valid"]()
            self.chunks.append(bytes(chunk))
        self.done.set()

    async def cancel(self, code="cancelled"):
        if self.fail_cancel:
            raise RuntimeError("Injected producer cleanup failure")
        self.cancelled = code
        self.done.set()

    @property
    def retirement_complete(self):
        return self.cancelled is not None and not self.fail_cancel


class Channel:
    def __init__(self):
        self.handles = []
        self.busy = False

    def prepare_send(self, **parameters):
        if self.busy:
            raise BulkTransferError("busy")
        handle = Prepared(parameters)
        self.handles.append(handle)
        return handle


class Images:
    ready = True

    def __init__(self):
        self.cancelled = []

    async def get(self, boot, scope, identity, width, height, reason):
        return SimpleNamespace(data=b"image" * 20000)

    def cancel(self, *identity):
        self.cancelled.append(identity)


async def configured(tmp_path):
    broker, boot, peer, service, client, _ = await setup_broker(tmp_path)
    scope = await permit(broker, boot, snapshots=True)
    channel = peer.bulk_channel = Channel()
    images = broker.snapshot_manager = Images()
    data = {
        "scope": scope,
        "job_id": str(uuid4()),
        "width": 320,
        "height": 240,
        "reason": "unknown",
    }
    envelope = request(boot, "snapshot_request", data)
    return broker, boot, service, client, channel, images, envelope


@pytest.mark.asyncio
async def test_image_transfer_cannot_open_before_correlated_ready_is_flushed(tmp_path):
    broker, boot, _, client, channel, _, envelope = await configured(tmp_path)
    try:
        payload = await broker.request(envelope)
        reply = envelope | {"kind": "snapshot_result", "payload": payload}
        validate_reply(envelope, reply)
        assert payload["status"] == "ready" and len(channel.handles) == 1
        prepared = channel.handles[0]
        await asyncio.sleep(0)
        assert not prepared.chunks
        wrong = envelope | {"payload": envelope["payload"] | {"job_id": str(uuid4())}}
        await broker.replied(wrong, reply)
        await asyncio.sleep(0)
        assert not prepared.chunks
        await broker.replied(envelope, reply)
        await asyncio.wait_for(prepared.done.wait(), 1)
        assert b"".join(prepared.chunks) == b"image" * 20000
        assert all(len(chunk) <= 65536 for chunk in prepared.chunks)
        assert not broker._snapshot_jobs and client.submissions == 0
    finally:
        await broker.retired(boot)


@pytest.mark.asyncio
async def test_image_capacity_failure_rejects_before_ready(tmp_path):
    broker, boot, _, _, channel, _, envelope = await configured(tmp_path)
    channel.busy = True
    try:
        result = await broker.request(envelope)
        assert result["status"] == "rejected" and result["code"] == "busy"
        assert result["transfer_id"] is None and not broker._snapshot_jobs
    finally:
        await broker.retired(boot)


@pytest.mark.asyncio
@pytest.mark.parametrize("retirement", ["cancel", "privacy", "boot"])
async def test_retirement_after_ready_before_open_cannot_emit_image(tmp_path, retirement):
    broker, boot, service, _, channel, images, envelope = await configured(tmp_path)
    try:
        payload = await broker.request(envelope)
        reply = envelope | {"kind": "snapshot_result", "payload": payload}
        prepared = channel.handles[0]
        if retirement == "cancel":
            await broker.notice(
                request(
                    boot,
                    "snapshot_cancel",
                    {
                        "scope": envelope["payload"]["scope"],
                        "job_id": envelope["payload"]["job_id"],
                    },
                )
            )
        elif retirement == "privacy":
            scope = service.homekit.inventory().cameras[0].scope
            assert asdict(scope) == envelope["payload"]["scope"]
            service.homekit.fence_camera(boot, scope)
        else:
            await broker.retired(boot)
        await broker.replied(envelope, reply)
        await asyncio.wait_for(prepared.done.wait(), 1)
        assert prepared.cancelled is not None and not prepared.chunks
        if retirement != "privacy":
            assert images.cancelled
    finally:
        await broker.retired(boot)


@pytest.mark.asyncio
async def test_failed_snapshot_cleanup_reports_retained_job_and_recovers_on_retry(tmp_path):
    broker, boot, _, _, channel, _, envelope = await configured(tmp_path)
    try:
        await broker.request(envelope)
        prepared = channel.handles[0]
        prepared.fail_cancel = True
        with pytest.raises(RuntimeError):
            await broker.notice(
                request(
                    boot,
                    "snapshot_cancel",
                    {
                        "scope": envelope["payload"]["scope"],
                        "job_id": envelope["payload"]["job_id"],
                    },
                )
            )
        task = broker._snapshot_jobs[envelope["payload"]["job_id"]].task
        await asyncio.gather(task, return_exceptions=True)
        with pytest.raises(ExceptionGroup):
            await broker.retired(boot)
        assert broker.cleanup_failed and broker._snapshot_jobs
        prepared.fail_cancel = False
        await broker.retired(boot)
        assert prepared.retirement_complete
        assert not broker.cleanup_failed and not broker._snapshot_jobs
    finally:
        for prepared in channel.handles:
            prepared.fail_cancel = False
        await broker.retired(boot)


@pytest.mark.parametrize("failure", [BulkTransferError("source-failed"), BrokenPipeError()])
async def test_failed_snapshot_send_with_retired_source_never_disables_broker(tmp_path, failure):
    from unittest.mock import AsyncMock

    broker, boot, _, _, channel, _, envelope = await configured(tmp_path)
    try:
        result = await broker.request(envelope)
        handle = channel.handles[0]
        handle.send = AsyncMock(side_effect=failure)
        await broker.replied(envelope, {"payload": result})
        delivery = broker._snapshot_jobs[envelope["payload"]["job_id"]]
        await delivery.task
        assert not broker.cleanup_failed
        assert handle.retirement_complete and not broker._snapshot_jobs
    finally:
        await broker.retired(boot)


async def test_snapshot_cleanup_is_per_camera_and_releases_on_retry(tmp_path):
    from unittest.mock import AsyncMock

    from test_homekit_bridge import wait_until
    from test_native_service import Camera

    from halo_server.homekit.models import CameraPolicy

    broker, boot, peer, _, _, _ = await setup_broker(tmp_path, cameras=[Camera("42"), Camera("43")])
    channel = peer.bulk_channel = Channel()
    broker.snapshot_manager = Images()
    first = await permit(broker, boot, snapshots=True)
    second = await broker.controller.update_policy(
        boot,
        broker.controller.inventory().cameras[1].scope,
        CameraPolicy(synchronized=True, snapshots=True),
    )

    def picture(scope):
        return request(
            boot,
            "snapshot_request",
            dict(scope=scope, job_id=str(uuid4()), width=320, height=240, reason="unknown"),
        )

    try:
        envelope = picture(first)
        result = await broker.request(envelope)
        handle = channel.handles[0]
        handle.send = AsyncMock(side_effect=BulkTransferError("cleanup_pending"))
        handle.fail_cancel = True
        await broker.replied(envelope, {"payload": result})
        delivery = broker._snapshot_jobs[envelope["payload"]["job_id"]]
        await delivery.task
        assert delivery.cleanup_failed and not broker.cleanup_failed
        assert broker.snapshot_cleanup_failures == 1
        assert (await broker.request(picture(first)))["code"] == "busy"
        assert (await broker.request(picture(asdict(second))))["status"] == "ready"
        handle.fail_cancel = False
        await wait_until(lambda: delivery.identity not in broker._snapshot_jobs)
        assert handle.retirement_complete and not broker.snapshot_cleanup_failures
        assert (await broker.request(picture(first)))["status"] == "ready"
    finally:
        for handle in channel.handles:
            handle.fail_cancel = False
        await broker.retired(boot)


async def test_snapshot_cancel_notice_cannot_turn_camera_cleanup_into_child_failure(tmp_path):
    from test_homekit_bridge import wait_until

    broker, boot, service, _, channel, _, envelope = await configured(tmp_path)
    bridge = service._homekit_bridge
    bridge._broker = broker
    await broker.request(envelope)
    handle = channel.handles[0]
    handle.fail_cancel = True
    try:
        payload = envelope["payload"]
        await bridge._notice(
            request(
                boot,
                "snapshot_cancel",
                {"scope": payload["scope"], "job_id": payload["job_id"]},
            )
        )
        assert bridge.status()["snapshot_cleanup_failures"] == 1
        assert not broker.cleanup_failed
        handle.fail_cancel = False
        await wait_until(lambda: not broker._snapshot_jobs)
        assert bridge.status()["snapshot_cleanup_failures"] == 0
    finally:
        handle.fail_cancel = False
        await broker.retired(boot)


async def test_failed_snapshot_cancel_after_retirement_releases_the_camera(tmp_path):
    broker, boot, _, _, channel, _, envelope = await configured(tmp_path)
    await broker.request(envelope)
    handle = channel.handles[0]

    async def cancelled_before_failure(code):
        handle.cancelled = code
        raise BrokenPipeError

    handle.cancel = cancelled_before_failure
    await broker.retired(boot)
    assert handle.retirement_complete and not broker._snapshot_jobs and not broker.cleanup_failed


async def test_late_snapshot_cancel_retry_releases_a_completed_sender(tmp_path):
    broker, boot, _, _, channel, _, envelope = await configured(tmp_path)
    await broker.request(envelope)
    handle = channel.handles[0]
    handle.fail_cancel = True
    payload = envelope["payload"]
    cancel = request(
        boot,
        "snapshot_cancel",
        {"scope": payload["scope"], "job_id": payload["job_id"]},
    )
    try:
        with pytest.raises(RuntimeError):
            await broker.notice(cancel)
        delivery = broker._snapshot_jobs[payload["job_id"]]
        await delivery.task
        handle.fail_cancel = False
        await broker.notice(cancel)
        assert handle.retirement_complete and not broker._snapshot_jobs
    finally:
        handle.fail_cancel = False
        await broker.retired(boot)


async def test_snapshot_release_that_finishes_during_retirement_does_not_poison_boot(tmp_path):
    broker, boot, _, _, channel, _, envelope = await configured(tmp_path)
    await broker.request(envelope)
    handle = channel.handles[0]
    cancel = handle.cancel
    attempts = []

    async def delayed_cancel(code):
        attempts.append(code)
        if len(attempts) == 1:
            raise RuntimeError
        await cancel(code)

    handle.cancel = delayed_cancel
    await broker.retired(boot)
    assert len(attempts) == 2 and handle.retirement_complete
    assert not broker._snapshot_jobs and not broker.cleanup_failed
