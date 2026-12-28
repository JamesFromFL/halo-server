"""Event permission is inert until a corresponding HomeKit request arrives."""

import asyncio
from dataclasses import replace
from uuid import uuid4

import pytest
from test_recording_capture import setup

from halo_server.homekit.broker import RecordingEvent
from halo_server.homekit.models import HomeKitOperationError
from halo_server.media.h264 import VideoConfiguration
from halo_server.media.recording import RecordingAudioConfiguration, RecordingConfiguration
from halo_server.media.recording_policy import RecordingAuthority, RecordingPolicyOwner


def configuration():
    return RecordingConfiguration(
        VideoConfiguration(1280, 720, 15, "main", "4.0", 2000), RecordingAudioConfiguration()
    )


def test_authority_audio_toggle_preserves_selected_aac_without_granting_output_audio():
    selected = configuration()
    state = RecordingAuthority(True, False, selected, True, True)
    assert state.configuration.audio is not None and state.effective_configuration.audio is None
    assert (
        state.capture_signature
        == replace(
            state, configuration=replace(selected, video=replace(selected.video, max_bit_rate=1000))
        ).capture_signature
    )


@pytest.mark.asyncio
async def test_seven_enabled_cameras_for_ten_idle_hours_with_restart_have_no_source_demand():
    controller, _, boot, scopes, now, source, captures = await setup(7)
    restored = RecordingAuthority(True, True, configuration(), True, True)
    state = [restored]
    try:
        for _ in range(2):
            owner = RecordingPolicyOwner(controller, lambda scope: state[0], clock=lambda: now[0])
            before = set(asyncio.all_tasks())
            await owner.ready(boot)
            for tick in range(18000):
                now[0] += 1
                # Lost authority followed by restored preferences, repeated
                # renewals and inventory churn must never create demand.
                state[0] = None if tick % 900 == 0 else restored
                await owner.refresh(boot)
                if tick % 570 == 0:
                    assert all(
                        owner.status(scope).state
                        == ("unavailable" if state[0] is None else "waiting_for_event")
                        for scope in scopes
                    )
            await asyncio.sleep(0)
            assert not (set(asyncio.all_tasks()) - before)
            assert owner.warm_budget == {"capacity": 0, "reserved": 0}
            assert not owner._pending and not source.admissions and not captures.pending_resources
            await owner.retired(boot)
            await owner.close()
    finally:
        await captures.close()
        await controller.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "cause",
    [
        "expired",
        "owner",
        "capability",
        "active",
        "audio",
        "format",
        "boot",
        "privacy",
        "other_camera",
        "new_event",
        "late",
        "spent",
        "restart",
        "disconnected",
    ],
)
async def test_fresh_permission_cannot_be_reused_or_transferred(cause):
    controller, _, boot, (scope, other), now, source, captures = await setup(2)
    state = [RecordingAuthority(True, True, configuration(), True, True)]
    owner = RecordingPolicyOwner(controller, lambda scope: state[0], clock=lambda: now[0])
    event = RecordingEvent(1, now[0], now[0] + 30)
    try:
        await owner.ready(boot)
        owner.offer(boot, scope, event, expires=now[0] + (2 if cause == "expired" else 30))
        assert owner._pending and not source.admissions
        if cause == "expired":
            now[0] += 2
        elif cause == "late":
            now[0] += 12
        elif cause == "boot":
            boot = str(uuid4())
        elif cause == "restart":
            await owner.retired(boot)
            await owner.ready(boot)
        elif cause == "privacy":
            controller.fence_camera(boot, scope)
        elif cause == "other_camera":
            scope = other
        elif cause == "new_event":
            event = replace(event, generation=2)
        elif cause == "spent":
            owner.authorize_open(boot, scope, configuration(), event)
            owner.offer(boot, scope, event, expires=now[0] + 12)
        elif cause == "disconnected":
            state[0] = None
        else:
            field = {
                "owner": "owner_opt_in",
                "capability": "recording_supported",
                "active": "active",
                "audio": "audio_active",
                "format": "configuration",
            }[cause]
            state[0] = replace(state[0], **{field: None if cause == "format" else False})
        await owner.refresh(boot)
        with pytest.raises(HomeKitOperationError):
            owner.authorize_open(boot, scope, configuration(), event)
        assert not source.admissions and not captures.pending_resources
    finally:
        await owner.close()
        await captures.close()
        await controller.close()


@pytest.mark.asyncio
async def test_turning_permission_on_cannot_adopt_an_existing_incident():
    controller, _, boot, (scope,), now, source, captures = await setup()
    state = [RecordingAuthority(True, True, configuration(), False, True)]
    owner = RecordingPolicyOwner(controller, lambda scope: state[0], clock=lambda: now[0])
    try:
        await owner.ready(boot)
        event = RecordingEvent(1, now[0], now[0] + 30)
        owner.offer(boot, scope, event, expires=now[0] + 12)
        assert owner.status(scope).state == "disabled"
        state[0] = replace(state[0], owner_opt_in=True)
        await owner.refresh(boot)
        with pytest.raises(HomeKitOperationError):
            owner.authorize_open(boot, scope, configuration(), event)
        assert not source.admissions
    finally:
        await owner.close()
        await captures.close()
        await controller.close()


@pytest.mark.asyncio
async def test_distinct_edges_at_13_and_31_seconds_keep_one_incident_and_separate_windows():
    from halo_server.incidents.coordinator import IncidentCoordinator

    controller, _, boot, (scope,), now, source, captures = await setup()
    owner = RecordingPolicyOwner(
        controller,
        lambda _: RecordingAuthority(True, True, configuration(), True, True),
        clock=lambda: now[0],
    )
    coordinator = IncidentCoordinator(capture=False)
    start = now[0]
    try:
        await owner.ready(boot)
        for index, offset in enumerate((0, 13, 31), start=1):
            now[0] = start + offset
            coordinator.on_motion(index, now=now[0])
            snapshot = coordinator.snapshot()
            assert snapshot.generation == 1 and snapshot.trigger_number == index
            assert snapshot.started_at == start and snapshot.trigger_at == now[0]
            event = RecordingEvent(1, snapshot.trigger_at, snapshot.quiet_deadline, index)
            owner.offer(boot, scope, event, expires=now[0] + 12)
            now[0] += 5
            coordinator.on_motion(index, now=now[0])
            coordinator.on_motion(f"update-{index}", is_update=True, now=now[0])
            assert coordinator.snapshot().trigger_number == index
            assert coordinator.snapshot().trigger_at == event.event_at
            owner.authorize_open(boot, scope, configuration(), event)
            owner.offer(boot, scope, event, expires=now[0] + 12)
            with pytest.raises(HomeKitOperationError):
                owner.authorize_open(boot, scope, configuration(), event)
        assert not source.admissions
    finally:
        await owner.close()
        await captures.close()
        await controller.close()
