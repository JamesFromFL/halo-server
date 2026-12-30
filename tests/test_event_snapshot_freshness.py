"""Synthetic event and tile requests through the pinned SDK, with no account."""

import asyncio
import json
import time
from email.utils import formatdate
from types import SimpleNamespace

import pytest
from test_homekit_controller import configured
from test_homekit_snapshots import Worker, fetch, manager
from test_native_service import select, service_fixture
from test_receiver_comparison import comparison
from test_ring_snapshots import Response, mains_fixture

from halo_server.homekit.models import HomeKitOperationError
from halo_server.media.jpeg import inspect_jpeg
from halo_server.media.ring_media import SourceClockObservation
from halo_server.media.snapshots import HomeKitSnapshots
from halo_server.ring.client import RingClient

OLD = b"\xff\xd8old\xff\xd9"
NEW = b"\xff\xd8new\xff\xd9"
AGE = 3 * 86400


async def synthetic_ring(tmp_path, monkeypatch, *, delay=None, missing=False, headers=None):
    service, client, _ = service_fixture(tmp_path)
    boot, scope = await select(service, snapshots=True)
    reader, transport, session, device = mains_fixture([])
    client._ring = reader._ring
    client._snapshot_reader = reader
    client.supports_snapshot_admission = True
    client._async_snapshot_bytes = RingClient._async_snapshot_bytes.__get__(client)
    client.submit_snapshot_for_device = RingClient.submit_snapshot_for_device.__get__(client)
    device._attrs["settings"] = client.all_devices[0]._attrs["settings"]
    client.all_devices[0].async_get_snapshot = device.async_get_snapshot
    client.all_devices[0].kind = device.kind
    start = int(time.time())
    clock = SimpleNamespace(seconds=0, calls=[])

    async def sleep(seconds):
        clock.seconds += seconds
        await asyncio.sleep(0)

    async def request(method, url, **kwargs):
        clock.calls.append(method)
        fresh = delay is not None and clock.seconds >= delay
        if method == "POST":
            stamp = start + delay if fresh else start - AGE
            return Response(json.dumps({"timestamps": [{"timestamp": stamp * 1000}]}).encode())
        if missing and "POST" not in clock.calls:
            return Response(status=404)
        return Response(NEW if fresh else OLD, headers=headers)

    monkeypatch.setattr(time, "time", lambda: start + clock.seconds)
    monkeypatch.setattr("ring_doorbell.videodevice.asyncio", SimpleNamespace(sleep=sleep))
    session.request = request
    images = HomeKitSnapshots(service.homekit, worker_factory=Worker)
    images.ready = True
    service._homekit_bridge._snapshots = images
    return service, images, boot, scope, clock, transport


@pytest.mark.asyncio
@pytest.mark.parametrize("delay", [1.5, 3, None])
async def test_event_waits_for_updated_image_or_marks_old_fallback(
    tmp_path, monkeypatch, caplog, delay
):
    service, images, boot, scope, clock, transport = await synthetic_ring(
        tmp_path, monkeypatch, delay=delay
    )
    try:
        image = await fetch(images, boot, scope, reason="event")
        old = delay is None
        print(f"delay={delay} elapsed={clock.seconds} old={image.data.startswith(OLD)}")
        assert image.data.startswith(OLD if old else NEW)
        assert (delay or 5.5) <= clock.seconds <= 6
        assert clock.calls.count("GET") == 1
        status = service._homekit_bridge.status()["snapshot_diagnostics"]
        assert status["last_event"]["old"] is old
        assert status["last_event"]["age_basis"] == "ring_timestamp"
        assert status["old_events"] == int(old)
        assert status["last_event"]["age_seconds"] == pytest.approx(
            AGE + clock.seconds if old else clock.seconds - delay, abs=0.01
        )
        assert ("old event snapshot" in caplog.text) is old
        assert scope.profile_id not in caplog.text
    finally:
        await images.close()
        await service.homekit.close()
        await transport.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("missing", [False, True])
async def test_homekit_tiles_never_trigger_capture_even_on_mains_cache_miss(
    tmp_path, monkeypatch, missing
):
    stamp = int(time.time()) - AGE
    service, images, boot, scope, clock, transport = await synthetic_ring(
        tmp_path,
        monkeypatch,
        missing=missing,
        delay=1,
        headers={"Last-Modified": formatdate(stamp, usegmt=True)},
    )
    try:
        if missing:
            with pytest.raises(HomeKitOperationError):
                await fetch(images, boot, scope)
        else:
            image = await fetch(images, boot, scope)
            assert image.data.startswith(OLD)
            assert image.capture_time == stamp
            assert images.diagnostics()["last_image"]["age_seconds"] >= AGE
            assert images.diagnostics()["last_image"]["old"]
            assert images.diagnostics()["last_image"]["age_basis"] == "last_modified"
        assert clock.calls == ["GET"]
    finally:
        await images.close()
        await service.homekit.close()
        await transport.close()


@pytest.mark.asyncio
async def test_unproven_age_is_old_and_previous_event_cannot_satisfy_new_request(caplog):
    images, controller, _, boot, scope, workers, _ = await manager()
    try:
        await fetch(images, boot, scope, reason="event")
        await fetch(images, boot, scope, reason="event")
        assert len(workers) == 2
        await fetch(images, boot, scope)
        assert images.diagnostics()["last_event"]["age_seconds"] is None
        assert images.diagnostics()["old_events"] == 2
        assert "old event snapshot" in caplog.text
    finally:
        await images.close()
        await controller.close()


def observe_live_read(source):
    loop = asyncio.get_running_loop()
    entered = asyncio.Event()
    read = source.buffer.read

    def observed(**kwargs):
        loop.call_soon_threadsafe(entered.set)
        return read(**kwargs)

    source.buffer.read = observed
    return entered


@pytest.mark.asyncio
@pytest.mark.parametrize("timed", [False, True])
async def test_event_uses_next_live_idr_without_waking_ring_or_consuming_view(timed):
    controller, backend, boot, (scope,) = await configured()
    handle = await controller.open_live(boot, scope)
    images = HomeKitSnapshots(controller)
    images.ready = True
    source = backend.resources[0]
    reading = observe_live_read(source)
    frame = comparison.source_frames()[0]
    backend.entered.clear()
    try:
        request = asyncio.create_task(fetch(images, boot, scope, reason="event"))
        await asyncio.wait_for(reading.wait(), 1)
        if timed:
            now = time.time()
            report = SourceClockObservation(
                "video",
                1,
                90000,
                int((now + 2_208_988_800) * 2**32),
                time.monotonic(),
                source.buffer.capture_epoch,
            )
            source.source_clock_callback = lambda: (report,)
        source.buffer.append_video(frame, 90000)
        view_read = asyncio.create_task(handle.read(timeout=0))
        image = await asyncio.wait_for(request, 3)
        header = inspect_jpeg(image.data)
        assert (header.width, header.height) == (640, 480)
        assert not backend.entered.is_set()
        event = images.diagnostics()["last_event"]
        assert event["source"] == "live_keyframe"
        assert event["old"] is not timed
        assert event["age_basis"] == ("sender_report" if timed else "unknown")
        assert event["received_age_seconds"] >= 0
        if timed:
            assert image.capture_time == pytest.approx(now, abs=0.001)
        else:
            assert image.capture_time is None
        assert handle.is_current()
        assert (await view_read).packets[0].payload == frame
        assert len(backend.resources) == 1
    finally:
        await images.close()
        await controller.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("revoke", [False, True])
async def test_snapshot_wait_cannot_extend_or_outlive_live_authority(revoke):
    images, controller, backend, boot, scope, _, _ = await manager()
    handle = await controller.open_live(boot, scope)
    reading = observe_live_read(backend.resources[0])
    calls = []
    snapshot = backend.snapshot

    async def observed(scope, fresh, **kwargs):
        calls.append(fresh)
        return await snapshot(scope, fresh, **kwargs)

    backend.snapshot = observed
    try:
        request = asyncio.create_task(fetch(images, boot, scope, reason="event"))
        await asyncio.wait_for(reading.wait(), 1)
        if revoke:
            controller.fence_camera(boot, scope)
            with pytest.raises(HomeKitOperationError):
                await asyncio.wait_for(request, 1)
            assert not calls
        else:
            await handle.close()
            await asyncio.wait_for(request, 1)
            assert calls == [False]
            assert images.diagnostics()["last_event"]["old"]
        assert len(backend.resources) == 1
    finally:
        await images.close()
        await controller.close()


@pytest.mark.asyncio
async def test_header_contradicting_new_poll_prevents_claiming_current_event(
    tmp_path, monkeypatch, caplog
):
    service, images, boot, scope, _, transport = await synthetic_ring(
        tmp_path,
        monkeypatch,
        delay=1,
        headers={"Last-Modified": formatdate(time.time() - AGE, usegmt=True)},
    )
    try:
        await fetch(images, boot, scope, reason="event")
        assert images.diagnostics()["last_event"]["age_seconds"] >= AGE
        assert images.diagnostics()["last_event"]["age_basis"] == "last_modified"
        assert images.diagnostics()["last_event"]["old"]
        assert "old event snapshot" in caplog.text
    finally:
        await images.close()
        await service.homekit.close()
        await transport.close()


@pytest.mark.asyncio
async def test_unknown_timestamp_still_allows_a_marked_cached_image(monkeypatch):
    async def immediate(_delay):
        await asyncio.sleep(0)

    monkeypatch.setattr("ring_doorbell.videodevice.asyncio", SimpleNamespace(sleep=immediate))
    reader, transport, session, device = mains_fixture(
        [
            Response(b"{}"),
            # Null now means pending to the SDK. Exhaust all six polls.
            *(Response(b'{"timestamps":[{"timestamp":null}]}') for _ in range(6)),
            Response(OLD, headers={"Last-Modified": "invalid", "Date": formatdate(usegmt=True)}),
        ]
    )
    try:
        image = await reader.fetch(device, homekit=True, fresh=True)
        assert image.data == OLD
        assert image.capture_time is None
        assert image.source == "ring_cached"
        assert [call[0] for call in session.calls] == ["POST"] * 7 + ["GET"]
    finally:
        await transport.close()


@pytest.mark.asyncio
async def test_slow_event_poll_is_cancelled_before_the_cached_get(monkeypatch):
    from halo_server.ring import snapshots

    reader, transport, session, device = mains_fixture([Response(OLD)])
    finished = asyncio.Event()

    async def slow(**kwargs):
        try:
            await asyncio.sleep(30)
        finally:
            finished.set()

    monkeypatch.setattr(snapshots, "SNAPSHOT_FRESH_SECONDS", 0.03)
    monkeypatch.setattr(device, "async_get_snapshot", slow)
    try:
        result = await asyncio.wait_for(reader.fetch(device, homekit=True, fresh=True), 1)
        assert finished.is_set()
        assert result.data == OLD and result.capture_time is None
        assert [call[0] for call in session.calls] == ["GET"]
        assert not reader._tasks
    finally:
        await transport.close()


@pytest.mark.asyncio
async def test_closing_live_view_cannot_restart_eight_second_snapshot_deadline(monkeypatch):
    from halo_server.homekit import controller as native

    assert native.SNAPSHOT_SECONDS == 8 and native.SNAPSHOT_FRESH_SECONDS == 6
    monkeypatch.setattr(native, "SNAPSHOT_SECONDS", 0.8)
    controller, backend, boot, (scope,) = await configured()
    handle = await controller.open_live(boot, scope)
    reading = observe_live_read(backend.resources[0])
    calls = []

    async def slow_cache(scope, fresh, **kwargs):
        calls.append(fresh)
        await asyncio.sleep(0.5)
        return OLD

    backend.snapshot = slow_cache
    try:
        request = asyncio.create_task(controller.snapshot(boot, scope, fresh=True))
        await asyncio.wait_for(reading.wait(), 1)
        await asyncio.sleep(0.5)
        await handle.close()
        with pytest.raises(HomeKitOperationError) as failure:
            await request
        assert failure.value.code == "timeout"
        assert calls == [False]
        assert not controller.pending_resources
    finally:
        await controller.close()
