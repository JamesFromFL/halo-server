"""Real daemon leases stay independent of unsolicited direct-mode events."""

import asyncio
import time
from dataclasses import replace

import pytest
from test_homekit_admin import ring_event
from test_native_service import service_fixture

from halo_server.configuration import ServerMode
from halo_server.media.leases import LeasePurpose
from halo_server.ring.events import RingEventType


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", list(ServerMode))
@pytest.mark.parametrize("kind", [RingEventType.MOTION, RingEventType.DOORBELL])
async def test_notification_alone_never_opens_media_in_any_mode(tmp_path, mode, kind):
    service, _, _ = service_fixture(tmp_path, mode=mode)
    service._main_loop = asyncio.get_running_loop()
    event = ring_event(kind, received_at=time.monotonic())
    service._process_event(event)
    service._process_event(event)
    await service._drain_media_tasks()
    assert not service._media_sessions
    assert service._plugin_events.latest_sequence == 1
    coordinator = service._incidents["42"]
    current = coordinator.snapshot()
    assert current.readiness_deadline is None
    assert not coordinator.tick(now=current.started_at + 3)
    assert coordinator.snapshot().failure is None
    assert not coordinator.on_media_ready(current.generation)
    assert not coordinator.on_media_failed(current.generation, "unrelated")


@pytest.mark.asyncio
async def test_service_rejects_background_warm_consumers_before_camera_lookup(tmp_path):
    service, client, _ = service_fixture(tmp_path)
    with pytest.raises(ValueError, match="purpose"):
        await service._acquire_camera_consumer("42", LeasePurpose.HOMEKIT_RECORDING_WARM)
    assert not service._media_sessions and client.submissions == 0


@pytest.mark.asyncio
async def test_recording_consumer_uses_exact_independent_purpose(tmp_path):
    service, _, _ = service_fixture(tmp_path)
    service._main_loop = asyncio.get_running_loop()
    purpose = LeasePurpose.HOMEKIT_RECORDING
    capture, lease = await service._acquire_camera_consumer("42", purpose, admission=lambda: True)
    assert capture.acquired == [purpose]
    assert lease.startswith("homekit-recording-")
    assert await service._renew_camera_consumer("42", capture, lease, admission=lambda: True)
    await service._release_camera_consumer("42", capture, lease)
    assert not capture.leases


@pytest.mark.asyncio
async def test_recording_lease_cannot_start_after_admission_was_revoked(tmp_path):
    service, _, _ = service_fixture(tmp_path)
    service._main_loop = asyncio.get_running_loop()
    with pytest.raises(RuntimeError, match="authority"):
        await service._acquire_camera_consumer(
            "42", LeasePurpose.HOMEKIT_RECORDING, admission=lambda: False
        )
    assert not service._media_sessions


@pytest.mark.parametrize("mode", list(ServerMode))
@pytest.mark.parametrize("kind", [RingEventType.MOTION, RingEventType.DOORBELL])
@pytest.mark.parametrize(
    "source_age,queued,ttl", [(600, 0, 180), (0, 31, None), (-60, 0, 5), (2, 0, 1)]
)
def test_expired_push_is_discarded_before_notification_or_media(
    tmp_path, mode, kind, source_age, queued, ttl
):
    service, _, _ = service_fixture(tmp_path, mode=mode)
    event = replace(
        ring_event(kind, received_at=time.monotonic() - queued),
        occurred_at=time.time() - source_age,
        source_expires_in=ttl,
    )
    service._process_event(event)
    assert service._expired_events == 1
    assert not service._incidents and not service._recent_events
    assert not service._media_tasks and not service._media_sessions
    assert service._plugin_events.latest_sequence == 0


def test_event_age_subtracts_queue_delay_once_and_never_extends_source_lifetime():
    event = replace(ring_event(received_at=10), occurred_at=100, source_expires_in=9)
    assert event.remaining_seconds(wall_now=107, now=15) == 2
    assert event.remaining_seconds(wall_now=100, now=15) == 4
    assert event.remaining_seconds(wall_now=95, now=10) == 9
    assert event.remaining_seconds(wall_now=109, now=10) == 0
    assert replace(event, source_expires_in=None).remaining_seconds(wall_now=100, now=10) == 30
    assert replace(event, occurred_at=0).remaining_seconds(wall_now=0, now=10) == 0


@pytest.mark.parametrize("kind", [RingEventType.MOTION, RingEventType.DOORBELL])
@pytest.mark.parametrize(
    "age,update,allowed", [(0, False, True), (15, False, False), (0, True, False)]
)
def test_each_distinct_fresh_trigger_offers_permission_once(tmp_path, kind, age, update, allowed):
    service, client, _ = service_fixture(tmp_path)
    offers = []
    service._homekit_bridge.offer_recording = lambda camera_id, **kw: offers.append((camera_id, kw))
    event = replace(
        ring_event(kind, received_at=time.monotonic()),
        occurred_at=time.time() - age,
        source_expires_in=20,
        is_update=update,
    )
    service._process_event(event)
    service._process_event(event)
    assert len(offers) == int(allowed)
    service._process_event(replace(event, event_id="second"))
    assert len(offers) == 2 * int(allowed)
    if allowed:
        camera_id, grant = offers[0]
        assert grant["received_at"] == event.received_at
        assert (
            camera_id == "42" and grant["started_at"] < grant["expires"] <= event.received_at + 12
        )
    assert not service._media_sessions and client.submissions == 0


def test_push_diagnostics_distinguish_transport_deduplication_and_policy_without_any_media(
    tmp_path,
):
    from types import SimpleNamespace

    service, client, _ = service_fixture(tmp_path)
    service._listener = SimpleNamespace(diagnostics=lambda: {"transport": "connected", "parsed": 3})
    event = ring_event(received_at=time.monotonic())
    service._process_event(event)
    service._process_event(event)
    service._process_event(
        replace(event, event_id="late", occurred_at=time.time() - 15, source_expires_in=30)
    )
    health = service.status()["events"]
    assert health["listener"]["parsed"] == 3
    assert health["processing"] == {
        "distinct": 2,
        "duplicate": 1,
        "recording_not_armed": 1,
        "recording_too_late": 1,
    }
    assert "subscribed_motions" in health["enrollment"]
    service._retire_account_observations()
    assert service.status()["events"]["processing"] == {}
    assert client.submissions == 0 and not service._media_sessions
