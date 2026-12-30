"""Alarm command qualification with synthetic inventory and sockets only."""

import asyncio
from contextlib import contextmanager
from types import SimpleNamespace

import pytest

from halo_server.devices.provider import NoncameraProvider
from halo_server.ring.hub.models import AlarmConnectionStatus, AlarmMode
from halo_server.ring.hub.protocol import (
    AssetSessionInfo,
    DeviceDocument,
    DeviceInfoDocList,
    DeviceInfoDocUpdate,
    SessionInfo,
    encode_mode_command,
)
from halo_server.ring.hub.provider import AlarmCommandSupersededError, AlarmLocationSeed
from halo_server.ring.hub.rest import DEVICES_ENDPOINT, LOCATIONS_ENDPOINT, AlarmRestError
from halo_server.ring.hub.transport import AlarmTicketAsset, AlarmTransportError, RingAlarmTransport

PROFILE = "11111111-1111-4111-8111-111111111111"
RAW = {AlarmMode.DISARMED: "none", AlarmMode.HOME: "some", AlarmMode.AWAY: "all"}


def panel(mode="none", **patch):
    return DeviceDocument(
        "panel",
        {
            "zid": "panel",
            "deviceType": "security-panel",
            "mode": mode,
            "alarmInfo": {"state": "none", "faultedDevices": []},
            "commStatus": "ok",
            **patch,
        },
    )


class Gateway:
    def __init__(self, owned=True, locations=("home",)):
        self.locations = locations
        self.devices = {
            "base_stations": [
                {"id": index + 1, "location_id": name, "owned": owned}
                for index, name in enumerate(locations)
            ]
        }

    async def request_json(self, url):
        return (
            self.devices
            if url == DEVICES_ENDPOINT
            else {
                "user_locations": [{"location_id": name, "name": name} for name in self.locations]
            }
        )

    async def close(self):
        pass


class Transport:
    def __init__(self, gateway, seed):
        self.seed = seed
        self.connected = False
        self.ready = asyncio.Event()
        self.sent_event = asyncio.Event()
        self.release = asyncio.Event()
        self.behavior = "confirm"
        self.sent = []
        self.requests = []
        self.before_send = None
        self.after_confirm = None
        self.readback = None

    async def connect_once(self, *, epoch, stop_event, on_open, on_message):
        self.epoch = epoch
        self.message = on_message
        self.connected = True
        await on_open((AlarmTicketAsset("asset", "base_station_v1", "online"),))
        await self.message(DeviceInfoDocList("asset", (panel(),)))
        self.ready.set()
        await stop_event.wait()

    async def send_mode(self, asset_id, panel_id, mode, *, epoch, admission):
        if self.before_send:
            await self.before_send()
        with admission():
            self.sent.append((asset_id, panel_id, mode, epoch))
            self.sent_event.set()
            if self.behavior == "confirm":
                await self.message(DeviceInfoDocUpdate("asset", (panel(RAW[mode]),)))
                if self.after_confirm:
                    await self.after_confirm()
            elif self.behavior == "error":
                raise AlarmTransportError("permission-denied")
            elif self.behavior == "blocked":
                await self.release.wait()

    async def request_inventory(self, asset, *, epoch):
        self.requests.append((asset, epoch))
        if self.readback:
            await self.message(self.readback)

    async def close(self):
        self.connected = False


async def setup(*, owned=True, locations=("home",), **kwargs):
    batches = []
    instance = NoncameraProvider(
        None,
        profile_id=PROFILE,
        account_generation=2,
        provider_generation=3,
        gateway=Gateway(owned, locations),
        transport_factory=Transport,
        command_timeout=0.03,
        on_snapshot=lambda **snapshot: batches.append(snapshot),
        **kwargs,
    )
    await instance.refresh()
    await asyncio.gather(
        *(runtime.transport.ready.wait() for runtime in instance._runtimes.values())
    )
    instance.batches = batches
    return instance


def snapshot(instance, location="home"):
    key = instance._alarm_commands._identity(
        instance._store.snapshot.find_location(location).security_panel
    ).key
    return next(item for item in instance._alarm_commands.snapshots() if item["device_id"] == key)


async def command(instance, target="away", *, location="home", before=None, admission=lambda: True):
    current = before or snapshot(instance, location)
    return await instance.set_alarm_mode(
        current["device_id"],
        target,
        expected_revision=current["revision"],
        expected_epoch=current["epoch"],
        admission=admission,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("failed", [DEVICES_ENDPOINT, LOCATIONS_ENDPOINT, "both"])
async def test_transient_discovery_keeps_disarm_only_until_original_expiry(failed):
    now = [0.0]
    instance = await setup(monotonic_clock=lambda: now[0])
    read = instance._gateway.request_json

    async def outage(url):
        if failed in (url, "both"):
            raise AlarmRestError("request-failed", status=503)
        return await read(url)

    try:
        transport = instance._runtimes["home"].transport
        instance._gateway.request_json = outage
        now[0] = 300
        await transport.message(DeviceInfoDocList("asset", (panel("all"),)))
        await instance.refresh()
        assert (await command(instance, "disarmed"))["status"] == "confirmed"
        now[0] = 599.99
        await transport.message(DeviceInfoDocList("asset", (panel(),)))
        await instance.refresh()
        assert snapshot(instance)["can_set_mode"]
        now[0] = 600
        assert not snapshot(instance)["can_set_mode"]
        await instance.refresh()
        assert not instance.batches[-1]["complete"]
        assert len(transport.sent) == 1
        instance._gateway.request_json = read
        await instance.refresh()
        assert snapshot(instance)["can_set_mode"]
    finally:
        await instance.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("loss", ["ownership", "location", "auth", "short", "short-owner"])
async def test_partial_discovery_cannot_mask_authority_loss(loss):
    instance = await setup()
    read = instance._gateway.request_json

    async def partial(url):
        if loss == "short" or (loss == "auth" and url == LOCATIONS_ENDPOINT):
            raise AlarmRestError("authentication-required", status=401)
        if loss in ("ownership", "short-owner") and url == DEVICES_ENDPOINT:
            instance._gateway.devices["base_stations"][0]["owned"] = False
            instance._gateway.devices["chimes"] = []
            return await read(url)
        if loss == "location" and url == LOCATIONS_ENDPOINT:
            return {"user_locations": []}
        raise TimeoutError

    try:
        instance._gateway.request_json = partial
        if loss.startswith("short"):
            await instance._refresh_chimes()
        else:
            await instance.refresh()
        assert not snapshot(instance)["can_set_mode"]
        assert not instance._runtimes["home"].transport.sent
    finally:
        await instance.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("failures", [1, 5])
async def test_boot_discovery_retries_then_returns_to_normal_polling(monkeypatch, failures):
    clock, waits = [0.0], []
    gateway = Gateway(locations=())
    read = gateway.request_json

    async def flaky(url):
        if len(waits) < failures:
            raise TimeoutError
        return await read(url)

    async def advance(wait, timeout):
        wait.close()
        waits.append(timeout)
        clock[0] += timeout

    gateway.request_json = flaky
    instance = NoncameraProvider(
        None,
        profile_id=PROFILE,
        account_generation=2,
        gateway=gateway,
        monotonic_clock=lambda: clock[0],
        admission=lambda: len(waits) <= failures,
    )
    try:
        with monkeypatch.context() as patch:
            patch.setattr("halo_server.devices.provider.asyncio.wait_for", advance)
            patch.setattr("halo_server.devices.provider.random.uniform", lambda low, high: high)
            await instance._discovery_loop()
        assert waits == [5, 15, 30, 60, 60][:failures] + [300]
        assert instance._rest_valid
    finally:
        await instance.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("removed", [True, False])
async def test_expired_station_authority_never_reappears_during_other_hub_cleanup(removed):
    now = [100.0]
    instance = await setup(locations=("home", "other"), monotonic_clock=lambda: now[0])
    stop = instance._stop_runtime
    during_cleanup = []

    async def observe_retirement(runtime):
        during_cleanup.extend(instance._alarm_commands.snapshots())
        await stop(runtime)

    try:
        now[0] += 600
        for runtime in instance._runtimes.values():
            await runtime.transport.message(DeviceInfoDocList("asset", (panel(),)))
        assert not snapshot(instance)["allowed_targets"]
        instance._gateway.devices["base_stations"] = (
            [] if removed else [{"id": 2, "location_id": "other", "owned": False}]
        )
        instance._stop_runtime = observe_retirement
        await instance.refresh()
        assert not any(row["allowed_targets"] for row in during_cleanup)
        assert set(instance._runtimes) == (set() if removed else {"other"})
        assert not any(row["allowed_targets"] for row in instance._alarm_commands.snapshots())
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_owner_observation_and_explicit_admission_confirm_normal_mode():
    instance = await setup()
    try:
        initial = snapshot(instance)
        assert initial["authorization"] == "allowed"
        assert initial["authorization_evidence"] == "ring-base-station-owner"
        assert initial["allowed_targets"] == ["disarmed", "home", "away"]
        denied = await command(instance, admission=None)
        assert denied == {
            "status": "rejected",
            "code": "policy-denied",
            "possibly_sent": False,
            "mode": None,
        }
        result = await command(instance)
        assert result == {
            "status": "confirmed",
            "code": "observed",
            "possibly_sent": True,
            "mode": "away",
        }
        pending = [
            s["alarms"][0] for s in instance.batches if s["alarms"] and s["alarms"][0]["pending"]
        ]
        assert pending and pending[0]["mode"] == "disarmed"
        assert snapshot(instance)["mode"] == "away"
        assert not snapshot(instance)["pending"]
    finally:
        await instance.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("owned", [False, None, 1, "true"])
async def test_access_and_truthy_ownership_do_not_authorize(owned):
    instance = await setup(owned=owned)
    try:
        assert snapshot(instance)["authorization"] == "unknown"
        assert (await command(instance))["code"] == "authorization-unknown"
        assert not instance._runtimes["home"].transport.sent
    finally:
        await instance.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("target", ["panic", "fire", "night", "all", {}, True])
async def test_unsupported_controls_never_send(target):
    instance = await setup()
    try:
        assert (await command(instance, target))["code"] == "invalid-request"
        current = snapshot(instance)
        with pytest.raises(TypeError):
            await instance.set_alarm_mode(
                current["device_id"],
                "away",
                expected_revision=current["revision"],
                expected_epoch=current["epoch"],
                admission=lambda: True,
                bypass_ids=["sensor"],
            )
        assert not instance._runtimes["home"].transport.sent
    finally:
        await instance.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["admission", "panel", "epoch", "ownership", "account"])
async def test_changed_state_is_fenced_after_transport_queue(change):
    active = [True]
    permit = [True]
    instance = await setup(admission=lambda: active[0])
    transport = instance._runtimes["home"].transport

    async def before_send():
        if change == "admission":
            permit[0] = False
        elif change == "panel":
            await transport.message(DeviceInfoDocUpdate("asset", (panel("some"),)))
        elif change == "epoch":
            instance._runtimes["home"].epoch = instance._store.begin_epoch("home")
        elif change == "ownership":
            instance._gateway.devices["base_stations"][0]["owned"] = False
            await instance.refresh()
        else:
            active[0] = False

    transport.before_send = before_send
    try:
        result = await command(instance, admission=lambda: permit[0])
        assert result["status"] == "rejected" and result["possibly_sent"] is False
        assert not transport.sent
    finally:
        await instance.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["silent", "unrelated", "foreign", "pre-send", "wrong-mode"])
async def test_only_explicit_post_send_matching_panel_mode_confirms(kind):
    instance = await setup()
    transport = instance._runtimes["home"].transport
    transport.behavior = "silent"

    async def before_send():
        if kind == "pre-send":
            await transport.message(DeviceInfoDocUpdate("asset", (panel("all"),)))

    transport.before_send = before_send
    try:
        task = asyncio.create_task(command(instance))
        if kind != "pre-send":
            await transport.sent_event.wait()
            if kind == "unrelated":
                await transport.message(
                    DeviceInfoDocUpdate(
                        "asset", (DeviceDocument("panel", {"zid": "panel", "batteryLevel": 50}),)
                    )
                )
            elif kind == "foreign":
                await transport.message(DeviceInfoDocUpdate("other-asset", (panel("all"),)))
            elif kind == "wrong-mode":
                await transport.message(DeviceInfoDocUpdate("asset", (panel("some"),)))
        result = await task
        assert result["status"] == ("rejected" if kind == "pre-send" else "uncertain")
        if kind != "pre-send":
            assert snapshot(instance)["outcome_unknown"]
            assert (await command(instance))["code"] == "outcome-unknown"
            await transport.message(DeviceInfoDocUpdate("asset", (panel("all"),)))
            assert snapshot(instance)["outcome_unknown"]
            await transport.message(DeviceInfoDocList("asset", (panel("all"),)))
            assert not snapshot(instance)["outcome_unknown"]
    finally:
        await instance.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "initial,target,readback",
    [
        (AlarmMode.DISARMED, AlarmMode.AWAY, None),
        (AlarmMode.AWAY, AlarmMode.DISARMED, None),
        (AlarmMode.DISARMED, AlarmMode.AWAY, AlarmMode.HOME),
        (AlarmMode.DISARMED, AlarmMode.AWAY, AlarmMode.AWAY),
    ],
)
async def test_reversal_during_send_reports_latest_mode_without_replay(initial, target, readback):
    instance = await setup()
    transport = instance._runtimes["home"].transport

    async def reverse():
        await transport.message(DeviceInfoDocUpdate("asset", (panel(RAW[initial]),)))

    transport.after_confirm = reverse
    if readback is not None:
        transport.readback = DeviceInfoDocList("asset", (panel(RAW[readback]),))
    try:
        await reverse()
        latest = str(readback or initial)
        result = await command(instance, str(target))
        assert result == {
            "status": "uncertain",
            "code": "outcome-unknown",
            "possibly_sent": True,
            "mode": latest,
        }
        assert snapshot(instance)["mode"] == latest
        assert snapshot(instance)["outcome_unknown"] is (readback is None)
        if readback is None:
            assert (await command(instance, str(target)))["code"] == "outcome-unknown"
        assert transport.requests == [("asset", transport.epoch)]
        assert transport.sent == [("asset", "panel", target, transport.epoch)]
    finally:
        await instance.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change",
    [
        "admission",
        "account",
        "ownership",
        "epoch",
        "panel-reappears",
        "offline",
        "unknown-mode",
        "stale",
    ],
)
async def test_unavailable_after_first_match_cannot_confirm(change):
    active = [True]
    permit = [True]
    clock = [100.0]
    instance = await setup(admission=lambda: active[0], monotonic_clock=lambda: clock[0])
    runtime = instance._runtimes["home"]
    transport = runtime.transport

    async def supersede():
        if change == "admission":
            permit[0] = False
        elif change == "account":
            active[0] = False
        elif change == "ownership":
            instance._gateway.devices["base_stations"][0]["owned"] = False
            await instance.refresh()
        elif change == "epoch":
            runtime.epoch = instance._store.begin_epoch("home")
            await instance._opened(
                runtime, runtime.epoch, (AlarmTicketAsset("asset", "base_station_v1", "online"),)
            )
            await instance._message(
                runtime, runtime.epoch, DeviceInfoDocList("asset", (panel("all"),))
            )
        elif change == "panel-reappears":
            await transport.message(DeviceInfoDocList("asset", ()))
            await transport.message(DeviceInfoDocList("asset", (panel("all"),)))
        elif change == "offline":
            await transport.message(
                DeviceInfoDocUpdate("asset", (panel("all", commStatus="down"),))
            )
        elif change == "unknown-mode":
            await transport.message(DeviceInfoDocUpdate("asset", (panel("future-mode"),)))
        else:
            clock[0] += 121

    transport.after_confirm = supersede
    try:
        result = await command(instance, admission=lambda: permit[0])
        assert result == {
            "status": "uncertain",
            "code": "outcome-unknown",
            "possibly_sent": True,
            "mode": None,
        }
        assert transport.sent == [("asset", "panel", AlarmMode.AWAY, transport.epoch)]
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_newer_exit_delay_and_battery_update_preserve_mode_confirmation():
    instance = await setup()
    transport = instance._runtimes["home"].transport

    async def update():
        await transport.message(
            DeviceInfoDocUpdate("asset", (panel("all", transitionDelayEndTimestamp=1000),))
        )
        await transport.message(
            DeviceInfoDocUpdate(
                "asset", (DeviceDocument("panel", {"zid": "panel", "batteryLevel": 50}),)
            )
        )

    transport.after_confirm = update
    try:
        assert (await command(instance))["status"] == "confirmed"
        assert snapshot(instance)["phase"] == "exit-delay"
        assert len(transport.sent) == 1 and not transport.requests
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_readback_clears_uncertainty_but_does_not_claim_failed_write_success():
    instance = await setup()
    transport = instance._runtimes["home"].transport
    transport.behavior = "error"
    transport.readback = DeviceInfoDocList("asset", (panel("some"),))
    try:
        result = await command(instance)
        assert result["status"] == "uncertain"
        assert result["code"] == "outcome-unknown"  # Do not infer authorization from error text.
        assert not snapshot(instance)["outcome_unknown"]
        assert snapshot(instance)["mode"] == "home"
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_per_location_busy_does_not_block_another_location():
    instance = await setup(locations=("home", "garden"))
    home = instance._runtimes["home"].transport
    home.behavior = "blocked"
    try:
        first = asyncio.create_task(command(instance))
        await home.sent_event.wait()
        assert (await command(instance))["status"] == "busy"
        assert (await command(instance, location="garden"))["status"] == "confirmed"
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        assert not snapshot(instance)["pending"]
        assert snapshot(instance)["outcome_unknown"]
    finally:
        await instance.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "alarm_info,expected",
    [
        ({"state": "none", "faultedDevices": ["open-door"]}, "sensors-require-bypass"),
        ({"state": "none"}, "faulted-device-list-unknown"),
        ({"state": "entry-delay", "faultedDevices": []}, "transition-active"),
        ({"state": "fire-alarm", "faultedDevices": []}, "alarm-active"),
        ({"state": "future-state", "faultedDevices": []}, "panel-state-unknown"),
    ],
)
async def test_fault_transition_and_emergency_guards(alarm_info, expected):
    instance = await setup()
    transport = instance._runtimes["home"].transport
    try:
        await transport.message(DeviceInfoDocUpdate("asset", (panel(alarmInfo=alarm_info),)))
        assert (await command(instance))["code"] == expected
        assert not transport.sent
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_stale_inventory_and_reused_panel_revision_are_rejected():
    clock = [100.0]
    instance = await setup(monotonic_clock=lambda: clock[0])
    transport = instance._runtimes["home"].transport
    try:
        old = snapshot(instance)
        await transport.message(DeviceInfoDocList("asset", ()))
        await transport.message(DeviceInfoDocList("asset", (panel(),)))
        assert snapshot(instance)["revision"] != old["revision"]
        assert (await command(instance, before=old))["code"] == "state-changed"
        clock[0] += 121
        assert (await command(instance))["code"] == "panel-stale"
        assert not transport.sent
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_disconnect_marks_inflight_unknown_and_never_retries_write():
    instance = await setup()
    transport = instance._runtimes["home"].transport
    transport.behavior = "silent"
    try:
        task = asyncio.create_task(command(instance))
        await transport.sent_event.wait()
        await transport.message(
            SessionInfo(
                (AssetSessionInfo("asset", AlarmConnectionStatus.OFFLINE, "base_station_v1"),)
            )
        )
        assert (await task)["status"] == "uncertain"
        assert len(transport.sent) == 1
        assert snapshot(instance)["outcome_unknown"]
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_transport_only_typed_mode_schema_and_socket_boundary_guard():
    sent = []

    async def send(frame):
        sent.append(frame)

    transport = RingAlarmTransport(None, AlarmLocationSeed("home"))
    transport._websocket = SimpleNamespace(closed=False, send_str=send)
    transport._connection_epoch = 1
    transport._assets = (AlarmTicketAsset("asset", "base_station_v1", "online"),)

    @contextmanager
    def allow():
        yield

    @contextmanager
    def deny():
        raise AlarmCommandSupersededError("denied")
        yield

    for target in (AlarmMode.DISARMED, AlarmMode.HOME, AlarmMode.AWAY):
        await transport.send_mode("asset", "panel", target, epoch=1, admission=allow)
    assert len(sent) == 3 and all("bypass" not in frame for frame in sent)
    with pytest.raises(AlarmCommandSupersededError):
        await transport.send_mode("asset", "panel", AlarmMode.HOME, epoch=1, admission=deny)
    with pytest.raises(AlarmTransportError):
        await transport.send_mode("asset", "panel", AlarmMode.HOME, epoch=1, admission=None)
    with pytest.raises(AlarmTransportError):
        await transport._send_encoded(
            lambda sequence: encode_mode_command("asset", "panel", AlarmMode.HOME, sequence),
            epoch=1,
            admission=allow,
        )
    assert len(sent) == 3


@pytest.mark.parametrize("mode", ["home", "panic", AlarmMode.UNKNOWN, True])
def test_mode_encoder_rejects_non_normal_enum(mode):
    with pytest.raises(ValueError):
        encode_mode_command("asset", "panel", mode, 1)


@pytest.mark.asyncio
async def test_lighting_bridge_ownership_cannot_authorize_alarm():
    instance = await setup(owned=False)
    try:
        instance._gateway.devices["beams_bridges"] = [
            {"id": 123, "location_id": "home", "owned": True}
        ]
        await instance.refresh()
        assert snapshot(instance)["authorization"] == "unknown"
        assert (await command(instance))["code"] == "authorization-unknown"
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_confirmation_before_socket_return_is_retained_without_optimistic_state():
    instance = await setup()
    transport = instance._runtimes["home"].transport
    try:
        assert (await command(instance, "home"))["status"] == "confirmed"
        assert transport.sent == [("asset", "panel", AlarmMode.HOME, transport.epoch)]
        before = len(transport.sent)
        assert (await command(instance, "home"))["code"] == "already-set"
        assert len(transport.sent) == before
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_cancellation_before_admission_is_safe_and_releases_location():
    instance = await setup()
    transport = instance._runtimes["home"].transport
    queued = asyncio.Event()

    async def stall():
        queued.set()
        await asyncio.Event().wait()

    transport.before_send = stall
    try:
        task = asyncio.create_task(command(instance))
        await queued.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert not snapshot(instance)["pending"]
        assert not snapshot(instance)["outcome_unknown"]
        assert not transport.sent
        transport.before_send = None
        assert (await command(instance))["status"] == "confirmed"
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_inflight_close_finishes_uncertain_without_waiting_full_timeout():
    instance = await setup()
    instance._alarm_commands.timeout = 10
    transport = instance._runtimes["home"].transport
    transport.behavior = "silent"
    task = asyncio.create_task(command(instance))
    await transport.sent_event.wait()
    await instance.close()
    result = await asyncio.wait_for(task, 0.2)
    assert result["status"] == "uncertain" and result["possibly_sent"]
    assert not instance._alarm_commands._pending


@pytest.mark.asyncio
async def test_uncertainty_requires_explicit_mode_in_full_inventory():
    instance = await setup()
    transport = instance._runtimes["home"].transport
    transport.behavior = "silent"
    try:
        assert (await command(instance))["status"] == "uncertain"
        await transport.message(
            DeviceInfoDocList(
                "asset",
                (
                    DeviceDocument(
                        "panel",
                        {"zid": "panel", "deviceType": "security-panel", "commStatus": "ok"},
                    ),
                ),
            )
        )
        assert snapshot(instance)["outcome_unknown"]
        await transport.message(DeviceInfoDocList("asset", (panel(),)))
        assert not snapshot(instance)["outcome_unknown"]
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_command_budget_is_total_across_send_and_observation():
    instance = await setup()
    instance._alarm_commands.timeout = 0.1
    transport = instance._runtimes["home"].transport
    transport.behavior = "silent"

    async def slow_queue():
        await asyncio.sleep(0.055)

    transport.before_send = slow_queue
    try:
        loop = asyncio.get_running_loop()
        start = loop.time()
        assert (await command(instance))["status"] == "uncertain"
        assert loop.time() - start < 0.145  # Separate restarted waits would exceed 0.15.
        assert len(transport.sent) == 1
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_panel_revision_token_does_not_change_for_unrelated_sensor_patch():
    instance = await setup()
    transport = instance._runtimes["home"].transport
    try:
        before = snapshot(instance)
        await transport.message(
            DeviceInfoDocUpdate(
                "asset",
                (
                    DeviceDocument(
                        "contact",
                        {"zid": "contact", "deviceType": "sensor.contact", "faulted": False},
                    ),
                ),
            )
        )
        assert snapshot(instance)["revision"] == before["revision"]
        assert (await command(instance, before=before))["status"] == "confirmed"
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_duplicate_security_panels_fail_closed():
    instance = await setup()
    transport = instance._runtimes["home"].transport
    try:
        original = snapshot(instance)
        await transport.message(
            DeviceInfoDocUpdate(
                "asset",
                (
                    DeviceDocument(
                        "panel-two",
                        {"zid": "panel-two", "deviceType": "security-panel", "mode": "none"},
                    ),
                ),
            )
        )
        alarms = instance._alarm_commands.snapshots()
        assert len(alarms) == 2 and all(item["reason"] == "multiple-panels" for item in alarms)
        assert (await command(instance, before=original))["status"] == "rejected"
        assert not transport.sent
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_mixed_base_station_role_evidence_stays_unknown():
    instance = await setup()
    try:
        instance._gateway.devices["base_stations"].append(
            {"id": 2, "location_id": "home", "owned": False}
        )
        await instance.refresh()
        assert snapshot(instance)["authorization"] == "unknown"
        assert (await command(instance))["code"] == "authorization-unknown"
    finally:
        await instance.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["timeout", "cancel"])
async def test_real_transport_retires_socket_after_ambiguous_mode_send(action):
    started = asyncio.Event()
    closed = asyncio.Event()

    async def send(_frame):
        started.set()
        await asyncio.Event().wait()

    async def close():
        closed.set()

    @contextmanager
    def allow():
        yield

    transport = RingAlarmTransport(None, AlarmLocationSeed("home"), send_timeout=0.01)
    transport._websocket = SimpleNamespace(closed=False, send_str=send, close=close)
    transport._connection_epoch = 1
    transport._assets = (AlarmTicketAsset("asset", "base_station_v1", "online"),)
    task = asyncio.create_task(
        transport.send_mode("asset", "panel", AlarmMode.HOME, epoch=1, admission=allow)
    )
    await started.wait()
    if action == "cancel":
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    else:
        with pytest.raises(AlarmTransportError, match="websocket-send-timeout"):
            await task
    assert closed.is_set() and transport._websocket is None and transport._connection_epoch is None


@pytest.mark.asyncio
async def test_real_transport_revalidates_admission_after_lock_and_rejects_lighting_target():
    sent = []
    permitted = [True]

    async def send(frame):
        sent.append(frame)

    @contextmanager
    def guard():
        if not permitted[0]:
            raise AlarmCommandSupersededError("revoked")
        yield

    transport = RingAlarmTransport(None, AlarmLocationSeed("home"))
    transport._websocket = SimpleNamespace(closed=False, send_str=send)
    transport._connection_epoch = 1
    transport._assets = (AlarmTicketAsset("asset", "base_station_v1", "online"),)
    await transport._send_lock.acquire()
    task = asyncio.create_task(
        transport.send_mode("asset", "panel", AlarmMode.HOME, epoch=1, admission=guard)
    )
    await asyncio.sleep(0)
    permitted[0] = False
    transport._send_lock.release()
    with pytest.raises(AlarmCommandSupersededError):
        await task
    assert not sent and transport._websocket is not None
    permitted[0] = True
    transport._assets = (AlarmTicketAsset("asset", "beams_bridge_v1", "online"),)
    with pytest.raises(AlarmTransportError, match="operation-not-allowed"):
        await transport.send_mode("asset", "panel", AlarmMode.HOME, epoch=1, admission=guard)
    assert not sent


@pytest.mark.asyncio
async def test_readback_marker_requires_full_known_current_panel_inventory():
    instance = await setup()
    runtime = instance._runtimes["home"]
    transport = runtime.transport
    try:
        original = snapshot(instance)["readback_revision"]
        assert original > 0
        await transport.message(
            DeviceInfoDocUpdate(
                "asset", (DeviceDocument("panel", {"zid": "panel", "batteryLevel": 70}),)
            )
        )
        assert snapshot(instance)["readback_revision"] == original
        await transport.message(DeviceInfoDocUpdate("asset", (panel("some"),)))
        assert snapshot(instance)["readback_revision"] == original
        await transport.message(DeviceInfoDocList("other-asset", (panel("some"),)))
        assert snapshot(instance)["readback_revision"] == original
        await transport.message(DeviceInfoDocList("asset", (panel("some"),)))
        fresh = snapshot(instance)["readback_revision"]
        assert fresh > original
        await transport.message(DeviceInfoDocList("asset", (panel("not-known"),)))
        assert snapshot(instance)["readback_revision"] == fresh
        await transport.message(DeviceInfoDocList("asset", (panel(commStatus="down"),)))
        assert snapshot(instance)["readback_revision"] == fresh
        runtime.epoch = instance._store.begin_epoch("home")
        await instance._publish()
        assert snapshot(instance)["readback_revision"] == 0
        await instance._opened(
            runtime, runtime.epoch, (AlarmTicketAsset("asset", "base_station_v1", "online"),)
        )
        await instance._message(runtime, runtime.epoch, DeviceInfoDocList("asset", (panel(),)))
        assert snapshot(instance)["readback_revision"] > fresh
    finally:
        await instance.close()


def sensor(zid="contact", *, faulted=False, comm="ok", kind="sensor.contact"):
    values = {"zid": zid, "deviceType": kind, "commStatus": comm}
    if faulted is not None:
        values["faulted"] = faulted
    return DeviceDocument(zid, values)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "sensors,expected",
    [
        ((sensor(),), "confirmed"),
        ((sensor(), sensor("motion", kind="sensor.motion")), "confirmed"),
        ((sensor(faulted=True),), "sensors-require-bypass"),
        ((sensor(faulted=None),), "faulted-device-list-unknown"),
        ((sensor(comm="down"),), "faulted-device-list-unknown"),
        ((sensor(comm="unrecognized"),), "faulted-device-list-unknown"),
        ((sensor(), sensor("unknown", kind="future-sensor")), "faulted-device-list-unknown"),
        ((), "faulted-device-list-unknown"),
    ],
)
async def test_optional_fault_list_uses_only_complete_fresh_sensor_evidence(sensors, expected):
    instance = await setup()
    transport = instance._runtimes["home"].transport
    try:
        await transport.message(
            DeviceInfoDocList(
                "asset",
                (
                    panel(alarmInfo={"state": "none"}),
                    *sensors,
                ),
            )
        )
        result = await command(instance)
        assert (result["status"] if result["status"] == "confirmed" else result["code"]) == expected
        assert len(transport.sent) == (1 if expected == "confirmed" else 0)
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_optional_fault_list_rechecks_sensor_fault_at_send_boundary():
    instance = await setup()
    transport = instance._runtimes["home"].transport
    try:
        await transport.message(
            DeviceInfoDocList(
                "asset",
                (
                    panel(alarmInfo={"state": "none"}),
                    sensor(),
                ),
            )
        )

        async def open_door():
            await transport.message(DeviceInfoDocUpdate("asset", (sensor(faulted=True),)))

        transport.before_send = open_door
        assert (await command(instance))["status"] == "rejected"
        assert not transport.sent
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_optional_fault_list_requires_fresh_fault_receipt_not_battery_refresh():
    now = [100.0]
    instance = await setup(clock=lambda: now[0])
    transport = instance._runtimes["home"].transport
    try:
        await transport.message(
            DeviceInfoDocList(
                "asset",
                (
                    panel(alarmInfo={"state": "none"}),
                    sensor(),
                ),
            )
        )
        now[0] += 121
        await transport.message(
            DeviceInfoDocUpdate(
                "asset", (DeviceDocument("contact", {"zid": "contact", "batteryLevel": 50}),)
            )
        )
        assert (await command(instance))["code"] == "faulted-device-list-unknown"
        assert not transport.sent
    finally:
        await instance.close()


def administrative_record(raw_type="access-code", **fields):
    return DeviceDocument(
        "administrative", {"zid": "administrative", "deviceType": raw_type, **fields}
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("raw_type", ["access-code", "access-code.vault"])
@pytest.mark.parametrize(
    "fields", [{}, {"batteryLevel": 100, "acStatus": "ok", "tamperStatus": "ok"}]
)
async def test_administrative_inventory_records_do_not_block_clear_sensor_evidence(
    raw_type, fields
):
    instance = await setup()
    transport = instance._runtimes["home"].transport
    try:
        await transport.message(
            DeviceInfoDocList(
                "asset",
                (panel(alarmInfo=None), sensor(), administrative_record(raw_type, **fields)),
            )
        )
        state = snapshot(instance)
        assert state["allowed_targets"] == ["disarmed", "home", "away"]
        assert state["target_reasons"] == {}
        assert state["can_set_mode"] is True
        assert not transport.sent  # Observation/eligibility only; no command, even to the mock.
    finally:
        await instance.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("raw_type", ["access-code", "access-code.vault"])
@pytest.mark.parametrize(
    "fields",
    [
        {"faulted": False},
        {"bypassed": False},
        {"bypassStatus": "none"},
        {"motionStatus": "clear"},
        {"smoke": {"alarmStatus": "inactive"}},
        {"co": {"alarmStatus": "inactive"}},
        {"flood": {"faulted": False}},
        {"freeze": {"faulted": False}},
        {"locked": "locked"},
        {"mode": "none"},
        {"siren": {"state": "off"}},
        {"on": False},
        {"valveState": "closed"},
        {"celsius": 20},
        {"categoryId": 10},
    ],
)
async def test_administrative_type_cannot_hide_sensor_or_actuator_schema(raw_type, fields):
    instance = await setup()
    transport = instance._runtimes["home"].transport
    try:
        await transport.message(
            DeviceInfoDocList(
                "asset",
                (panel(alarmInfo=None), sensor(), administrative_record(raw_type, **fields)),
            )
        )
        state = snapshot(instance)
        assert state["allowed_targets"] == ["disarmed"]
        assert state["target_reasons"] == {
            "home": "faulted-device-list-unknown",
            "away": "faulted-device-list-unknown",
        }
        assert not transport.sent
    finally:
        await instance.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("raw_type", ["future-sensor", "access-code.future", "vendor.access-code"])
async def test_administrative_exemption_does_not_expand_to_unrecognized_types(raw_type):
    instance = await setup()
    transport = instance._runtimes["home"].transport
    try:
        await transport.message(
            DeviceInfoDocList(
                "asset", (panel(alarmInfo=None), sensor(), administrative_record(raw_type))
            )
        )
        assert snapshot(instance)["allowed_targets"] == ["disarmed"]
        assert snapshot(instance)["target_reasons"]["away"] == "faulted-device-list-unknown"
        assert not transport.sent
    finally:
        await instance.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "sensors,expected",
    [
        ((), "faulted-device-list-unknown"),
        ((sensor(faulted=True),), "sensors-require-bypass"),
        ((sensor(faulted=None),), "faulted-device-list-unknown"),
        ((sensor(comm="down"),), "faulted-device-list-unknown"),
    ],
)
async def test_administrative_records_do_not_relax_real_sensor_guards(sensors, expected):
    instance = await setup()
    transport = instance._runtimes["home"].transport
    try:
        await transport.message(
            DeviceInfoDocList("asset", (panel(alarmInfo=None), *sensors, administrative_record()))
        )
        state = snapshot(instance)
        assert state["can_set_mode"] is True  # Disarming remains possible.
        assert state["reason"] is None
        assert state["allowed_targets"] == ["disarmed"]
        assert state["target_reasons"] == {"home": expected, "away": expected}
        assert not transport.sent
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_administrative_records_cannot_refresh_stale_sensor_fault_receipts():
    now = [100.0]
    instance = await setup(clock=lambda: now[0])
    transport = instance._runtimes["home"].transport
    try:
        await transport.message(
            DeviceInfoDocList("asset", (panel(alarmInfo=None), sensor(), administrative_record()))
        )
        assert snapshot(instance)["allowed_targets"] == ["disarmed", "home", "away"]
        now[0] += 121
        await transport.message(
            DeviceInfoDocUpdate("asset", (administrative_record(tamperStatus="ok"),))
        )
        state = snapshot(instance)
        assert state["allowed_targets"] == ["disarmed"]
        assert state["target_reasons"]["home"] == "faulted-device-list-unknown"
        assert not transport.sent
    finally:
        await instance.close()


def detector(**fields):
    return DeviceDocument("detector", {"zid": "detector", **fields})


def combo_detector(**components):
    return detector(
        deviceType="comp.bluejay.sensor_bluejay_wsc",
        commStatus="ok",
        components={f"alarm.{key}": {"alarmStatus": value} for key, value in components.items()},
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("active,other", [("smoke", "co"), ("co", "smoke")])
async def test_sparse_detector_updates_keep_mode_blocked_until_explicit_clear(active, other):
    instance = await setup()
    transport = instance._runtimes["home"].transport
    try:
        initial = combo_detector(**{active: "active", other: "inactive"})
        await transport.message(DeviceInfoDocList("asset", (panel(), initial)))
        assert snapshot(instance)["reason"] == "life-safety-active"

        for components in (
            {f"alarm.{other}": {"alarmStatus": "inactive"}},
            {f"alarm.{active}": {"batteryLevel": 75}},
            {"unrelated": {"alarmStatus": "clear"}},
            {},
        ):
            await transport.message(
                DeviceInfoDocUpdate("asset", (detector(components=components),))
            )
            state = snapshot(instance)
            assert state["allowed_targets"] == []
            assert state["reason"] == "life-safety-active"
            for mode in ("disarmed", "home", "away"):
                result = await command(instance, mode)
                assert result["code"] == "life-safety-active"
                assert result["possibly_sent"] is False
            assert not transport.sent

        clear = detector(components={f"alarm.{active}": {"alarmStatus": "clear"}})
        await transport.message(DeviceInfoDocUpdate("asset", (clear,)))
        assert snapshot(instance)["allowed_targets"] == ["disarmed", "home", "away"]
        assert (await command(instance))["status"] == "confirmed"
        assert len(transport.sent) == 1
    finally:
        await instance.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("invalid", [None, {"alarmStatus": None}, {"alarmStatus": "future"}])
async def test_unconfirmed_detector_clear_cannot_lift_active_restriction(invalid):
    instance = await setup()
    transport = instance._runtimes["home"].transport
    try:
        initial = combo_detector(smoke="active", co="inactive")
        await transport.message(DeviceInfoDocList("asset", (panel(), initial)))
        patch = detector(components={"alarm.smoke": invalid})
        await transport.message(DeviceInfoDocUpdate("asset", (patch,)))
        assert snapshot(instance)["allowed_targets"] == []
        assert (await command(instance))["status"] == "rejected"
        assert not transport.sent
        recovered = combo_detector(smoke="inactive", co="clear")
        await transport.message(DeviceInfoDocList("asset", (panel(), recovered)))
        assert snapshot(instance)["allowed_targets"] == ["disarmed", "home", "away"]
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_pending_mode_write_rechecks_detector_after_active_and_sibling_patches():
    instance = await setup()
    transport = instance._runtimes["home"].transport
    try:
        clear = combo_detector(smoke="inactive", co="inactive")
        await transport.message(DeviceInfoDocList("asset", (panel(), clear)))

        async def activate_smoke():
            for component, status in (("alarm.smoke", "active"), ("alarm.co", "inactive")):
                patch = detector(components={component: {"alarmStatus": status}})
                await transport.message(DeviceInfoDocUpdate("asset", (patch,)))

        transport.before_send = activate_smoke
        result = await command(instance)
        assert result["status"] == "rejected"
        assert result["possibly_sent"] is False
        assert not transport.sent
        assert snapshot(instance)["reason"] == "life-safety-active"
    finally:
        await instance.close()
