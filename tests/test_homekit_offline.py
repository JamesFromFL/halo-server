"""An offline hint alone must not deny or interrupt a HomeKit live view."""

import asyncio
import logging
import threading
from dataclasses import replace

import pytest
from test_homekit_live import CONFIG, encoded_picture
from test_homekit_live_join import start_sender
from test_homekit_selection import selected_bridge
from test_homekit_video_recovery import controlled
from test_media_buffer import P_FRAME
from test_media_session import FakeClock, _receiver_kwargs
from test_media_source_budget import LIVE, camera
from test_native_service import Capture
from test_ring_media import FakeDevice, install_media_fakes

from halo_server.media import homekit_live
from halo_server.media.ring_media import RingStreamReceiver
from halo_server.media.source_budget import SourceBudget


async def test_ring_connection_notification_waits_for_connected(monkeypatch):
    stop = threading.Event()
    peer = install_media_fakes(monkeypatch)
    changes = []

    async def generate(_session_id, _notify):
        for state in ("connecting", "connected", "disconnected", "connected"):
            peer.connectionState = state
            peer.handlers["connectionstatechange"]()
        stop.set()

    receiver = RingStreamReceiver(
        FakeDevice(generate),
        None,
        on_source_connection=lambda connected: changes.append(connected),
    )
    await asyncio.wait_for(receiver.receive(stop), 1)
    assert changes == [False, True, False, True]
    assert peer.closed


def test_silence_only_measured_on_current_connected_attempt_until_any_video():
    clock = FakeClock()
    session, client = camera(clock, SourceBudget(clock=clock))
    try:
        session.acquire(LIVE)
        events = _receiver_kwargs(client.futures[0])
        assert events["on_attempt"](1)
        clock.value = 2
        assert session.video_startup_silence() is None
        events["on_source_connection"](True)
        clock.value = 10
        assert session.video_startup_silence() == 8
        events["on_source_connection"](False)
        assert session.video_startup_silence() is None
        events["on_source_connection"](True)
        clock.value = 11
        assert session.video_startup_silence() == 1
        # A delta without SPS/PPS/IDR is video, even when undecodable.
        assert not events["on_encoded_video"](P_FRAME, 1)
        assert session.video_startup_silence() is None
        assert events["on_attempt"](2)
        assert session.video_startup_silence() is None
        events["on_source_connection"](True)
        assert session.video_startup_silence() == 0
    finally:
        session.stop_all()


async def test_offline_indication_rechecks_inventory_and_console_is_scoped(tmp_path, monkeypatch):
    monkeypatch.setattr(Capture, "video_startup_silence", lambda _self: 9, raising=False)
    bridge, boot, scope, service, client, _ = await selected_bridge(tmp_path, count=2)
    try:
        device = client.all_devices[0]
        device.connection_status = "offline"
        handle = await service.homekit.open_live(boot, scope)
        assert handle.offline_video_silence() == 9
        for changed in (None, "online", "unknown"):
            device.connection_status = changed
            assert handle.offline_video_silence() is None
        await handle.close()
        assert not client.submissions
        bridge._live._offline_views[scope] = bridge._live._clock()
        rows = (await service.handle_admin("owner_state", {}))["devices"]
        assert [row["homekit"]["live_failure"] for row in rows] == [
            "camera_offline_no_video",
            None,
        ]
    finally:
        await bridge._broker.retired(boot)


@pytest.mark.parametrize("connected_at, expected", [(None, 25), (1, 10), (7, 15)])
async def test_offline_start_needs_both_a_connection_and_sustained_silence(
    monkeypatch, caplog, connected_at, expected
):
    caplog.set_level(logging.INFO, homekit_live.__name__)
    async with controlled(monkeypatch) as (manager, _, session, clock, sink):
        poll = start_sender(session, clock)

        async def read(*, timeout):
            return poll(timeout)

        def silent():
            if connected_at is None:
                return None
            return clock() - session.active_started_at - connected_at

        session.handle.read = read
        session.handle.offline_video_silence = silent
        await manager._send_video(session)
        elapsed = session.terminal_at - session.active_started_at
        reason = session.terminal["error_code"]
        print(f"connected_at={connected_at} stopped_at={elapsed} reason={reason}")
        assert elapsed == expected
        offline = "camera_offline_no_video" if connected_at is not None else None
        assert session.terminal["error_code"] == (offline or "source_timeout")
        assert f"error_code={offline or 'source_timeout'}" in caplog.text
        assert manager.live_failure(session.scope) == offline
        assert manager.live_failure(replace(session.scope, device_generation=2)) is None
        assert manager.live_failure(replace(session.scope, privacy_generation=2)) is None
        clock.now += 301
        assert manager.live_failure(session.scope) is None
        await asyncio.gather(*manager._ending)
        assert session.handle.closed and not sink.sent and manager.pending_resources == 0


async def test_stale_offline_flag_still_plays_video_at_short_deadline(monkeypatch):
    async with controlled(monkeypatch) as (manager, _, session, clock, sink):
        poll = start_sender(session, clock)

        async def read(*, timeout):
            if session.handle.cursor is not None:
                raise asyncio.CancelledError
            if clock() + timeout >= session.active_started_at + 10:
                session.handle.buffer.append_video(
                    encoded_picture(), 0, received_at=clock() + timeout
                )
            return poll(timeout)

        session.handle.read = read
        session.handle.offline_video_silence = lambda: None if session.handle.buffer.ready else 9
        with pytest.raises(asyncio.CancelledError):
            await manager._send_video(session)
        assert session.trace_first_frame and sink.sent and not session.retired


async def test_next_start_clears_previous_offline_outcome(monkeypatch):
    async with controlled(monkeypatch) as (manager, _, session, clock, _sink):
        manager._offline_views[session.scope] = clock()
        await manager.start(session.boot, session.scope, session.identity, CONFIG)
        assert manager.live_failure(session.scope) is None


@pytest.mark.parametrize("probe", ["failure", "unavailable", "nonfinite"])
async def test_missing_silence_evidence_does_not_shorten_normal_budget(monkeypatch, probe):
    async with controlled(monkeypatch) as (manager, _, session, clock, _sink):
        poll = start_sender(session, clock)

        def unavailable():
            if probe == "failure":
                raise RuntimeError("fixture")
            if probe == "nonfinite":
                return float("inf")
            return None

        async def read(*, timeout):
            return poll(timeout)

        session.handle.read = read
        session.handle.offline_video_silence = unavailable
        await manager._send_video(session)
        assert session.terminal["error_code"] == "source_timeout"
        assert session.terminal_at - session.active_started_at == 25


async def test_established_view_still_uses_normal_stall_timeout(monkeypatch):
    async with controlled(monkeypatch) as (manager, _, session, clock, _sink):
        start_sender(session, clock)
        session.handle.offline_video_silence = lambda: 20
        session.trace_first_frame = True
        clock.now += 20
        assert manager._source_time_remaining(session) == 5
