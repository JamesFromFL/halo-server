"""Synthetic physical-receiver admission and retirement, with no camera I/O."""

import concurrent.futures
import time
from functools import partial
from types import SimpleNamespace

import pytest
from test_media_session import SPS_PPS_IDR, FakeClient, FakeClock, _receiver_kwargs, fake_supervisor
from test_ring_media import FakeDevice, install_media_fakes

from halo_server.media.leases import LeasePurpose
from halo_server.media.ring_media import RingMediaCleanupError, RingStreamReceiver
from halo_server.media.session import CameraMediaSession
from halo_server.media.source_budget import SourceBudget, SourceBudgetExceeded
from halo_server.media.supervisor import supervise_receiver

LIVE = LeasePurpose.HOMEKIT_LIVE


def camera(clock, budget, *, camera_id="1", client=None, supervisor=fake_supervisor):
    client = client or FakeClient()
    return CameraMediaSession(
        client,
        SimpleNamespace(id=camera_id),
        receiver_supervisor=supervisor,
        legacy_audio_enabled=False,
        source_budget=budget,
        clock=clock,
    ), client


@pytest.mark.parametrize(
    "invalid",
    [
        {"attempts": 0},
        {"attempts": 4},
        {"lifetime": 601},
        {"total_starts_per_minute": True},
        {"camera_seconds_per_hour": float("inf")},
        {"total_seconds_per_hour": float("nan")},
    ],
)
def test_limits_must_be_finite_and_cannot_raise_the_safety_ceiling(invalid):
    with pytest.raises(ValueError):
        SourceBudget(**invalid)


def test_close_reopen_and_camera_replacement_share_rolling_limits():
    clock = FakeClock()
    budget = SourceBudget(clock=clock, camera_starts_per_minute=2, total_starts_per_minute=3)
    session, client = camera(clock, budget)
    for _ in range(2):
        lease = session.acquire(LIVE)
        session.release(lease.id)
        assert session.receiver_retired
    assert len(client.futures) == 2
    replacement, next_client = camera(clock, budget)
    with pytest.raises(SourceBudgetExceeded, match="source_camera_start_limit"):
        replacement.acquire(LIVE)
    assert replacement.snapshot().lease_count == 0
    assert replacement.snapshot().failure == "source_camera_start_limit"
    assert not next_client.futures
    other, _ = camera(clock, budget, camera_id="2")
    other.acquire(LIVE)
    other.stop_all()
    with pytest.raises(SourceBudgetExceeded, match="source_total_start_limit"):
        other.acquire(LIVE)
    clock.value = 60
    replacement.expire()
    assert not next_client.futures  # Cooldown ending cannot create demand.
    replacement.acquire(LIVE)
    assert len(next_client.futures) == 1
    replacement.stop_all()


def test_time_windows_charge_active_reservations_then_only_actual_duration():
    clock = FakeClock()
    budget = SourceBudget(
        clock=clock, lifetime=10, camera_seconds_per_hour=12, total_seconds_per_hour=20
    )
    one = budget.reserve("1")
    two = budget.reserve("2")
    with pytest.raises(SourceBudgetExceeded, match="source_total_time_limit"):
        budget.reserve("3")
    clock.value = 4
    budget.release(one)
    three = budget.reserve("3")
    assert three.deadline == 10  # 20 minus 4 used and 10 still reserved.
    budget.release(three)
    budget.release(two)
    one = budget.reserve("1")
    assert one.deadline == 12
    clock.value = 12
    budget.release(one)
    with pytest.raises(SourceBudgetExceeded, match="source_camera_time_limit"):
        budget.reserve("1")
    clock.value = 3602
    assert budget.reserve("1").deadline == 3604  # Exactly two seconds have aged out.


def test_delayed_first_attempt_cannot_bypass_current_minute_limit():
    clock = FakeClock()
    budget = SourceBudget(clock=clock, total_starts_per_minute=1)
    delayed = budget.reserve("1")
    clock.value = 61
    budget.reserve("2")
    with pytest.raises(SourceBudgetExceeded, match="source_total_start_limit"):
        budget.admit(delayed, retry=False)


@pytest.mark.asyncio
@pytest.mark.parametrize("reason", ["stopped", "source_demand_expired", "source_total_start_limit"])
async def test_local_offer_cannot_outlive_authority_to_open_ring(monkeypatch, reason):
    clock = FakeClock()
    budget = SourceBudget(clock=clock, total_starts_per_minute=1)
    session, client = camera(clock, budget)
    session.acquire(LIVE, ttl=2 if reason == "source_demand_expired" else 120)
    callbacks = _receiver_kwargs(client.futures[0])
    stop = client.futures[0].coroutine.cr_frame.f_locals["_stop"]
    assert callbacks["on_attempt"](1)
    peer, device = install_media_fakes(monkeypatch), FakeDevice()

    async def prepare_offer(offer):
        peer.localDescription = offer
        if reason == "stopped":
            stop.set()
        elif reason == "source_demand_expired":
            clock.value = 2
        else:
            clock.value = 61
            budget.reserve("2")

    peer.setLocalDescription = prepare_offer
    try:
        receiver = RingStreamReceiver(device, None, on_source_open=callbacks["on_source_open"])
        await receiver.receive(stop)
        assert peer.closed
        assert not device.generated and not device.closed_sessions
        if reason != "stopped":
            assert session.snapshot().failure == reason
    finally:
        session.stop_all()


def test_retiming_physical_start_keeps_all_prior_attempts_charged():
    clock = FakeClock()
    budget = SourceBudget(clock=clock, camera_starts_per_minute=2)
    grant = budget.reserve("1")
    clock.value = 1
    budget.admit(grant, retry=False)
    clock.value = 3
    budget.admit(grant, retry=False)
    clock.value = 5
    budget.admit(grant, retry=True)
    clock.value = 7
    budget.admit(grant, retry=False)
    clock.value = 62
    with pytest.raises(SourceBudgetExceeded, match="source_camera_start_limit"):
        budget.admit(grant, retry=True)
    clock.value = 63
    budget.admit(grant, retry=True)


def test_retries_share_deadline_and_new_leases_cannot_extend_a_running_source():
    clock = FakeClock()
    session, client = camera(clock, SourceBudget(clock=clock, lifetime=10))
    session.acquire(LIVE)
    clock.value = 5
    client.futures[0].complete_unexpectedly()
    clock.value = 6
    session.expire()
    session.acquire(LeasePurpose.INTERCOM)
    stop = client.futures[1].coroutine.cr_frame.f_locals["_stop"]
    assert not stop.is_set()
    clock.value = 10
    session.expire()
    assert stop.is_set()
    client.futures[1].complete_unexpectedly()
    clock.value = 14
    session.expire()
    assert session.snapshot().failure == "source_lifetime_limit"
    assert len(client.futures) == 2
    session.stop_all()


def test_watchdog_signals_even_if_expiry_tick_stalls():
    clock = FakeClock()
    session, client = camera(clock, SourceBudget(clock=clock, lifetime=0.05))
    session.acquire(LIVE)
    try:
        assert client.futures[0].coroutine.cr_frame.f_locals["_stop"].wait(2)
    finally:
        session.stop_all()
    assert session.receiver_retired


def test_watchdog_tracks_renewed_demand_and_stops_when_last_lease_expires_without_ticks():
    session, client = camera(time.monotonic, SourceBudget())
    lease = session.acquire(LIVE, ttl=0.1)
    stop = client.futures[0].coroutine.cr_frame.f_locals["_stop"]
    try:
        assert session.renew(lease.id, ttl=5)
        assert not stop.wait(0.2)
        second = session.acquire(LeasePurpose.INTERCOM, ttl=0.05)
        session.release(lease.id)
        assert stop.wait(2)
        assert not session.is_lease_active(second.id)
        assert session.snapshot().failure == "source_demand_expired"
    finally:
        session.stop_all()


def test_hard_stop_revokes_delivery_renewal_and_join_before_worker_completion():
    clock = FakeClock()
    session, client = camera(clock, SourceBudget(clock=clock, lifetime=10))
    lease = session.acquire(LIVE)
    callbacks = _receiver_kwargs(client.futures[0])
    assert callbacks["on_encoded_video"](SPS_PPS_IDR, 100)
    assert callbacks["on_encoded_audio"](b"\xf8\xff\xfe", 12345)
    assert session.snapshot().buffer_ready
    clock.value = 10
    assert not session.is_lease_active(lease.id)
    assert session.renew(lease.id) is None
    with pytest.raises(SourceBudgetExceeded, match="source_lifetime_limit"):
        session.acquire(LeasePurpose.INTERCOM)
    session.expire()
    callbacks["on_attempt_end"](1, None)
    assert session.snapshot().failure == "source_lifetime_limit"
    assert not session.snapshot().buffer_ready
    assert not session.original_audio_buffer.snapshot().packets
    assert not session.video_configuration_snapshot()
    assert session.renew(lease.id) is None
    session.release(lease.id)
    session.acquire(LIVE)
    assert len(client.futures) == 2
    session.stop_all()


def test_lease_expiry_and_privacy_fence_block_delayed_admission():
    clock = FakeClock()
    session, client = camera(clock, SourceBudget(clock=clock))
    session.acquire(LIVE, ttl=2)
    start = _receiver_kwargs(client.futures[0])["on_attempt"]
    clock.value = 2
    assert start(1) is False
    assert session.snapshot().failure == "source_demand_expired"
    session.stop_all()
    session.acquire(LIVE)
    start = _receiver_kwargs(client.futures[1])["on_attempt"]
    requests = session.fence()
    assert start(2) is False
    session.finish_fence(requests)
    assert session.receiver_retired


def test_failed_receiver_drops_history_and_rejects_join_on_denied_outer_retry():
    clock = FakeClock()
    session, client = camera(clock, SourceBudget(clock=clock, camera_starts_per_minute=1))
    lease = session.acquire(LIVE)
    callbacks = _receiver_kwargs(client.futures[0])
    assert callbacks["on_encoded_video"](SPS_PPS_IDR, 100)
    assert callbacks["on_encoded_audio"](b"\xf8\xff\xfe", 12345)
    client.futures[0].complete_unexpectedly()
    assert not session.snapshot().buffer_ready
    assert not session.original_audio_buffer.snapshot().packets
    clock.value = 1
    with pytest.raises(SourceBudgetExceeded, match="source_camera_start_limit"):
        session.acquire(LeasePurpose.INTERCOM)
    assert not session.is_lease_active(lease.id)
    assert session.renew(lease.id) is None
    assert session.snapshot().lease_count == 1
    assert len(client.futures) == 1
    session.stop_all()


class SubmittedClient:
    """Expose the same completion channel as run_coroutine_threadsafe."""

    def __init__(self):
        self.submissions = []

    def submit(self, coroutine):
        future = concurrent.futures.Future()
        self.submissions.append((coroutine, future))
        return future


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("outcome", "attempts", "reason"),
    [
        ("clean", 1, "receiver_stopped"),
        ("transient", 3, "source_attempt_limit"),
        ("timeout", 1, "source_cleanup_pending"),
        ("cancel", 0, "source_cleanup_pending"),
    ],
)
async def test_supervisor_exit_never_restarts_via_outer_ticks(outcome, attempts, reason):
    clock, client = FakeClock(), SubmittedClient()
    budget = SourceBudget(clock=clock)
    opens = []

    class Receiver:
        def __init__(self, *_args, **_kwargs):
            opens.append(clock.value)

        async def receive(self, _stop):
            if outcome == "transient":
                raise RuntimeError("synthetic failure")
            if outcome == "timeout":
                raise RingMediaCleanupError("source_cleanup_pending")

    supervisor = partial(supervise_receiver, receiver_factory=Receiver, retry_min=0, retry_max=0)
    session, _ = camera(clock, budget, client=client, supervisor=supervisor)
    lease = session.acquire(LIVE)
    coroutine, future = client.submissions[0]
    if outcome == "cancel":
        coroutine.close()
        future.cancel()
    else:
        try:
            future.set_result(await coroutine)
        except RingMediaCleanupError as exc:
            future.set_exception(exc)
    for clock.value in (2, 5, 10, 25):
        session.expire()
        assert session.renew(lease.id) is None
        assert not session.is_lease_active(lease.id)
        with pytest.raises(SourceBudgetExceeded, match=reason):
            session.acquire(LIVE)
    assert len(client.submissions) == 1
    assert len(opens) == attempts
    assert session.snapshot().failure == reason
    session.stop_all()
    if reason == "source_cleanup_pending":
        assert not session.receiver_retired
        clock.value = 29.999
        replacement, other = camera(clock, budget)
        for blocked in (session, replacement):
            with pytest.raises(SourceBudgetExceeded, match="source_cleanup_pending"):
                blocked.acquire(LIVE)
        assert not other.futures
        unrelated, _ = camera(clock, budget, camera_id="2")
        unrelated.acquire(LIVE)
        unrelated.stop_all()
        # Advancing the clock must free the source budget even if the
        # original wrapper never receives another expiration tick.
        clock.value = 30
        replacement.acquire(LIVE)
        assert session.receiver_retired
        assert len(other.futures) == 1
        # Delayed disposal of the original must not retire the new source.
        with pytest.raises(SourceBudgetExceeded, match="source_cleanup_pending"):
            session.acquire(LIVE)
        replacement.stop_all()
        session.acquire(LIVE)
        coroutine, future = client.submissions[1]
        coroutine.close()
        future.set_result(None)
        session.stop_all()
    else:
        assert session.receiver_retired


def test_inner_retries_spend_outer_attempts_and_rolling_start_budget():
    clock = FakeClock()
    budget = SourceBudget(clock=clock, camera_starts_per_minute=3)
    session, client = camera(clock, budget)
    session.acquire(LIVE)
    callbacks = _receiver_kwargs(client.futures[0])
    assert callbacks["on_attempt"](1)
    callbacks["on_attempt_end"](1, RuntimeError())
    assert callbacks["on_attempt"](2)
    client.futures[0].complete_unexpectedly()
    clock.value = 1
    session.expire()
    callbacks = _receiver_kwargs(client.futures[1])
    assert callbacks["on_attempt"](1)
    callbacks["on_attempt_end"](1, RuntimeError())
    assert not callbacks["on_attempt"](2)
    client.futures[1].complete_unexpectedly()
    assert session.snapshot().failure == "source_attempt_limit"
    session.stop_all()
    with pytest.raises(SourceBudgetExceeded, match="source_camera_start_limit"):
        session.acquire(LIVE)


def test_service_reuses_one_budget_across_camera_replacement_and_other_cameras(tmp_path):
    from test_native_service import Camera, service_fixture

    service, _, _ = service_fixture(tmp_path, cameras=[Camera(), Camera(43)])
    service._media_session_factory = CameraMediaSession
    first = service._create_media_session("42")
    second = service._create_media_session("43")
    service._media_sessions.pop("42")
    replacement = service._create_media_session("42")
    assert first is not replacement
    assert first._source_budget is replacement._source_budget is second._source_budget
    assert first._source_budget is service._source_budget
    assert all(session.receiver_retired for session in (first, second, replacement))
