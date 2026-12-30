"""No-account monitoring qualification: no actuator, pairing, or real network."""

import asyncio
import json
from types import SimpleNamespace

import pytest

from halo_server.devices.provider import NoncameraProvider, ReadOnlyDeviceError
from halo_server.ring.hub.models import AlarmWriteAuthorization
from halo_server.ring.hub.protocol import DeviceDocument, DeviceInfoDocList, DeviceInfoDocUpdate
from halo_server.ring.hub.provider import AlarmLocationSeed
from halo_server.ring.hub.rest import DEVICES_ENDPOINT, AlarmRestError, RingAlarmRestGateway
from halo_server.ring.hub.transport import AlarmTicketAsset, AlarmTransportError, RingAlarmTransport
from halo_server.ring.json_transport import RingJsonError, RingJsonTransport

PROFILE = "11111111-1111-4111-8111-111111111111"


class Gateway:
    def __init__(self, devices=None, locations=("home",)):
        self.devices = devices or {}
        self.locations = {
            "user_locations": [{"location_id": item, "name": item} for item in locations]
        }
        self.error = None
        self.closed = False
        self.calls = []

    async def request_json(self, url, **_kwargs):
        self.calls.append(url)
        if self.error:
            raise self.error
        return self.devices if url == DEVICES_ENDPOINT else self.locations

    async def close(self):
        self.closed = True


class Transport:
    instances = []

    def __init__(self, gateway, seed):
        self.seed = seed
        self.connected = False
        self.closed = False
        self.requests = []
        self.ready = asyncio.Event()
        self.message = None
        self.assets = (AlarmTicketAsset("asset-" + seed.location_id, "base_station_v1", "online"),)
        self.instances.append(self)

    async def connect_once(self, *, epoch, stop_event, on_open, on_message):
        self.connected = True
        self.epoch = epoch
        self.message = on_message
        await on_open(self.assets)
        await on_message(
            DeviceInfoDocList(
                self.assets[0].asset_id,
                (
                    DeviceDocument(
                        "sensor",
                        {
                            "zid": "sensor",
                            "deviceType": "sensor.contact",
                            "name": "Door",
                            "faulted": False,
                            "commStatus": "ok",
                            "batteryLevel": 75,
                        },
                    ),
                ),
            )
        )
        self.ready.set()
        await stop_event.wait()

    async def request_inventory(self, asset, **kwargs):
        self.requests.append((asset, kwargs))

    async def close(self):
        self.closed = True
        self.connected = False


def provider(gateway, **kwargs):
    return NoncameraProvider(
        None,
        profile_id=PROFILE,
        account_generation=1,
        gateway=gateway,
        transport_factory=Transport,
        **kwargs,
    )


def records_by_kind(instance):
    return {record.kind: record for record in instance.snapshot()}


def observation(record, name):
    return next(value for value in record.observations if value.name == name)


@pytest.mark.asyncio
async def test_sparse_patch_only_normalizes_one_sensor_and_keeps_receipt_times_independent(
    monkeypatch,
):
    now = [100]
    instance = provider(
        Gateway({"base_stations": [{"id": 1, "location_id": "home"}]}),
        clock=lambda: now[0],
    )
    try:
        await instance.refresh()
        runtime = instance._runtimes["home"]
        await runtime.transport.ready.wait()
        emit = runtime.transport.message
        await emit(
            DeviceInfoDocList(
                "asset-home",
                tuple(
                    DeviceDocument(
                        str(i),
                        {
                            "zid": str(i),
                            "deviceType": "sensor.contact",
                            "commStatus": "ok",
                            "faulted": False,
                        },
                    )
                    for i in range(149)
                ),
            )
        )
        old = {row.identity.device_id: row for row in instance.snapshot() if row.family == "hub"}
        calls = []
        original = instance._device_record

        def count(device, *args):
            calls.append(device.zid)
            return original(device, *args)

        monkeypatch.setattr(instance, "_device_record", count)
        for fault in (True, True, False):
            now[0] += 1
            await emit(
                DeviceInfoDocUpdate(
                    "asset-home", (DeviceDocument("0", {"zid": "0", "faulted": fault}),)
                )
            )
            current = {
                row.identity.device_id: row for row in instance.snapshot() if row.family == "hub"
            }
            assert all(current[key] is old[key] for key in old if key != "0")
            changed = observation(current["0"], "contact_open")
            assert changed.value is fault and changed.observed_at == now[0]
            assert observation(current["1"], "contact_open").observed_at == 100
        assert calls == ["0", "0", "0"]
        instance._store.mark_location_stale("home", runtime.epoch)
        await instance._publish()
        assert all(
            row.source_health == "stale" for row in instance.snapshot() if row.family == "hub"
        )
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_discovery_unions_alarm_and_lighting_locations_and_excludes_cameras():
    batches = []
    gateway = Gateway(
        {
            "base_stations": [{"id": 1, "location_id": "home", "owned": True}],
            "beams_bridges": [{"id": 2, "location_id": "garden"}],
            "chimes": [{"id": 3, "location_id": "home", "description": "Hall"}],
            "doorbots": [{"id": 4, "location_id": "home"}],
            "future_devices": [{"id": 5, "location_id": "home", "kind": "new-model"}],
        },
        ("home", "garden"),
    )
    instance = provider(gateway, on_snapshot=lambda **batch: batches.append(batch))
    try:
        await instance.refresh()
        await asyncio.gather(
            *(runtime.transport.ready.wait() for runtime in instance._runtimes.values())
        )
        assert set(instance._runtimes) == {"home", "garden"}
        assert (
            instance._runtimes["home"].seed.write_authorization is AlarmWriteAuthorization.ALLOWED
        )
        assert (
            instance._runtimes["garden"].seed.write_authorization is AlarmWriteAuthorization.UNKNOWN
        )
        kinds = records_by_kind(instance)
        assert {"base-station", "lighting-bridge", "chime", "contact-sensor", "unknown"} <= set(
            kinds
        )
        assert all(record.family != "doorbots" for record in instance.snapshot())
        assert kinds["unknown"].supported is False
        assert observation(kinds["contact-sensor"], "contact_open").value is False
        assert batches[-1]["complete"] is True
        assert all(batch["revision"] == index + 1 for index, batch in enumerate(batches))
    finally:
        await instance.close()
    assert gateway.closed
    assert all(runtime.closed for runtime in Transport.instances)


@pytest.mark.asyncio
@pytest.mark.parametrize("bad", [None, True, "", "a" * 129, "bad\nvalue", "unknown-location"])
async def test_invalid_discovery_never_removes_known_devices(bad):
    gateway = Gateway(
        {"chimes": [{"id": 1, "location_id": "home", "alerts": {"connection": "online"}}]}
    )
    instance = provider(gateway)
    try:
        await instance.refresh()
        old_key = instance.snapshot()[0].key
        gateway.devices = {"chimes": [{"id": 2, "location_id": bad}]}
        await instance.refresh()
        assert instance.snapshot()[0].key == old_key
        assert instance.snapshot()[0].source_health == "stale"
        assert instance.status()["discovery_complete"] is False
        assert observation(instance.snapshot()[0], "connected").status == "stale"
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_permission_failure_is_sanitized_and_commands_never_reach_network():
    gateway = Gateway({"chimes": [{"id": 1, "location_id": "home"}]})
    instance = provider(gateway)
    try:
        await instance.refresh()
        gateway.error = AlarmRestError("permission-denied", status=403)
        await instance.refresh()
        assert instance.status()["error"] == "permission-denied"
        assert len(instance.snapshot()) == 1
        calls = len(gateway.calls)
        for action in ("arm", "disarm", "panic", "fire", "siren", "unlock", "bypass", "switch"):
            with pytest.raises(ReadOnlyDeviceError):
                await instance.execute(action=action)
        assert len(gateway.calls) == calls
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_late_account_result_is_fenced_and_shutdown_is_idempotent():
    gate = asyncio.Event()
    entered = asyncio.Event()
    active = True
    gateway = Gateway()
    original = gateway.request_json

    async def delayed(*args, **kwargs):
        entered.set()
        await gate.wait()
        return await original(*args, **kwargs)

    gateway.request_json = delayed
    batches = []
    instance = provider(
        gateway, admission=lambda: active, on_snapshot=lambda **batch: batches.append(batch)
    )
    task = asyncio.create_task(instance.refresh())
    await entered.wait()
    active = False
    gate.set()
    await task
    assert batches == []
    assert instance.snapshot() == ()
    await instance.close()
    await instance.close()


@pytest.mark.asyncio
async def test_bad_location_cannot_stop_good_location_and_unlisted_assets_ignored():
    gateway = Gateway(
        {"base_stations": [{"id": 1, "location_id": "home"}, {"id": 2, "location_id": "other"}]},
        ("home", "other"),
    )

    class Isolated(Transport):
        async def connect_once(self, **kwargs):
            if self.seed.location_id == "other":
                self.ready.set()
                raise AlarmTransportError("authentication-required")
            return await super().connect_once(**kwargs)

    instance = NoncameraProvider(
        None, profile_id=PROFILE, account_generation=1, gateway=gateway, transport_factory=Isolated
    )
    try:
        await instance.refresh()
        await asyncio.gather(
            *(runtime.transport.ready.wait() for runtime in instance._runtimes.values())
        )
        home = instance._runtimes["home"].transport
        assert (
            observation(records_by_kind(instance)["contact-sensor"], "contact_open").value is False
        )
        await home.message(
            DeviceInfoDocList(
                "unauthorized-asset",
                (DeviceDocument("other", {"zid": "other", "deviceType": "sensor.contact"}),),
            )
        )
        assert all(
            record.identity.asset_id != "unauthorized-asset" for record in instance.snapshot()
        )
        assert instance._runtimes["other"].error == "authentication-required"
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_per_value_receipts_not_refreshed_by_unrelated_patch_and_disconnect_stales():
    clock = [100.0]
    gateway = Gateway({"base_stations": [{"id": 1, "location_id": "home"}]})
    instance = provider(gateway, clock=lambda: clock[0])
    try:
        await instance.refresh()
        runtime = instance._runtimes["home"]
        await runtime.transport.ready.wait()
        clock[0] = 200.0
        await runtime.transport.message(
            DeviceInfoDocUpdate(
                "asset-home", (DeviceDocument("sensor", {"zid": "sensor", "faulted": True}),)
            )
        )
        sensor = records_by_kind(instance)["contact-sensor"]
        assert observation(sensor, "contact_open").observed_at == 200.0
        assert observation(sensor, "battery_percent").observed_at == 100.0
        assert observation(sensor, "smoke_detected").value is None
        instance._store.mark_location_stale("home", runtime.epoch)
        await instance._publish()
        sensor = records_by_kind(instance)["contact-sensor"]
        assert observation(sensor, "contact_open").status == "stale"
        assert observation(sensor, "contact_open").value is True
    finally:
        await instance.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "initial,patch,expected",
    [
        ({"motionStatus": "clear"}, {"faulted": True}, True),
        ({"faulted": True}, {"motionStatus": "clear"}, False),
        ({"faulted": True}, {"motionStatus": "unknown"}, None),
        ({"motionStatus": "motion"}, {"motionStatus": "clear", "faulted": True}, None),
        ({"motionStatus": "clear"}, {"motionStatus": "motion", "faulted": True}, True),
    ],
)
async def test_motion_aliases_follow_the_same_document_as_the_receipt(initial, patch, expected):
    clock = [100]
    instance = provider(
        Gateway({"base_stations": [{"id": 1, "location_id": "home"}]}), clock=lambda: clock[0]
    )
    try:
        await instance.refresh()
        hub = instance._runtimes["home"].transport
        await hub.ready.wait()

        def motion():
            return observation(records_by_kind(instance)["motion-sensor"], "motion_detected")

        def document(**fields):
            return DeviceDocument("ms", {"zid": "ms", **fields})

        await hub.message(
            DeviceInfoDocList(
                "asset-home", (document(deviceType="sensor.motion", commStatus="ok", **initial),)
            )
        )
        clock[0] = 500
        await hub.message(DeviceInfoDocUpdate("asset-home", (document(**patch),)))
        assert motion().value is expected
        assert motion().observed_at == (500 if expected is not None else None)
        clock[0] = 900
        await hub.message(DeviceInfoDocUpdate("asset-home", (document(batteryLevel=50),)))
        assert motion().as_dict(now=900, max_age=360)["value"] is None
        # A repeated alias may differ from the last effective state even when
        # this field's raw value was already present in the merged document.
        await hub.message(DeviceInfoDocUpdate("asset-home", (document(motionStatus="clear"),)))
        assert motion().value is False and motion().observed_at == 900
        await hub.message(
            DeviceInfoDocList(
                "asset-home", (document(deviceType="sensor.motion", commStatus="ok"),)
            )
        )
        assert motion().value is None
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_start_returns_without_waiting_on_discovery_and_close_retires_work():
    gateway = Gateway()
    entered = asyncio.Event()

    async def stalled(*_args, **_kwargs):
        entered.set()
        await asyncio.Event().wait()

    gateway.request_json = stalled
    instance = provider(gateway)
    await asyncio.wait_for(instance.start(), timeout=0.2)
    await entered.wait()
    await asyncio.wait_for(instance.close(), timeout=0.2)
    assert instance._task.done()


@pytest.mark.asyncio
async def test_clap_low_level_sender_allows_only_inventory_even_if_called_directly():
    transport = RingAlarmTransport(None, AlarmLocationSeed("home"))
    sent = []

    async def send(frame):
        sent.append(json.loads(frame))

    transport._websocket = SimpleNamespace(closed=False, send_str=send)
    transport._connection_epoch = 1
    transport._assets = (AlarmTicketAsset("asset", "base_station_v1", "online"),)
    # Generic encoded operations remain read-only; normal modes require the
    # separate typed method and an explicit send-boundary admission guard.
    await transport.request_inventory("asset", epoch=1)
    for kind in ("DeviceInfoSet", "HubDisconnectionEvent", "security-panel.switch-mode"):
        with pytest.raises(AlarmTransportError, match="operation-not-allowed"):
            await transport._send_encoded(
                lambda seq, kind=kind: {
                    "channel": "message",
                    "msg": {"msg": kind, "dst": "asset", "seq": seq},
                },
                epoch=1,
            )
    with pytest.raises(AlarmTransportError, match="operation-not-allowed"):
        await transport.request_inventory("not-in-ticket", epoch=1)
    assert len(sent) == 1


@pytest.mark.asyncio
async def test_http_core_and_gateway_deny_writes_and_noninventory_routes():
    auth = SimpleNamespace()
    core = RingJsonTransport(auth)
    gateway = RingAlarmRestGateway(auth, transport=core)
    with pytest.raises(RingJsonError, match="operation-not-allowed"):
        await core.request_write(DEVICES_ENDPOINT, method="POST", json={})
    for method in ("POST", "PUT", "PATCH", "DELETE"):
        with pytest.raises(AlarmRestError, match="operation-not-allowed"):
            await gateway.request_json(DEVICES_ENDPOINT, method=method)
    for url in (
        "https://api.ring.com/clients_api/doorbots/1/siren_on",
        "https://api.ring.com/devices/v1/locations?redirect=other",
        "https://evil.test/clients_api/ring_devices",
    ):
        with pytest.raises(RingJsonError, match="endpoint-not-allowed"):
            await core.request_json(url)
    await gateway.close()
    await core.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "connected,health", [(False, "offline"), (None, "unknown"), (True, "online")]
)
async def test_rest_device_connectivity_is_not_inferred_from_successful_http(connected, health):
    from halo_server.devices.catalog import DeviceCatalog

    gateway = Gateway(
        {"chimes": [{"id": 1, "location_id": "home", "alerts": {"connection": health}}]}
    )
    instance = provider(gateway, clock=lambda: 100.0)
    try:
        await instance.refresh()
        record = instance.snapshot()[0]
        assert record.source_health == health
        catalog = DeviceCatalog(PROFILE, 1, 1)
        catalog.apply(instance.snapshot(), complete=True, revision=1, observed_at=100.0)
        row = catalog.snapshot(now=100.0)["devices"][0]
        assert row["available"] is connected
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_complete_empty_inventory_requires_valid_envelope_and_retires_locations():
    gateway = Gateway({"base_stations": [{"id": 1, "location_id": "home"}]})
    batches = []
    instance = provider(gateway, on_snapshot=lambda **batch: batches.append(batch))
    try:
        await instance.refresh()
        runtime = instance._runtimes["home"]
        await runtime.transport.ready.wait()
        gateway.devices = {}
        await instance.refresh()
        assert instance._runtimes["home"] is runtime
        assert batches[-1]["complete"] is False
        gateway.devices = {"doorbots": [], "stickup_cams": [], "chimes": []}
        await instance.refresh()
        assert not instance._runtimes
        assert runtime.transport.closed
        assert instance.snapshot() == ()
        assert batches[-1]["complete"] is True
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_old_connection_callback_cannot_overwrite_new_epoch():
    gateway = Gateway({"base_stations": [{"id": 1, "location_id": "home"}]})
    instance = provider(gateway)
    try:
        await instance.refresh()
        runtime = instance._runtimes["home"]
        await runtime.transport.ready.wait()
        old_callback = runtime.transport.message
        runtime.epoch = instance._store.begin_epoch("home")
        await old_callback(
            DeviceInfoDocUpdate(
                "asset-home", (DeviceDocument("sensor", {"zid": "sensor", "faulted": True}),)
            )
        )
        assert (
            observation(records_by_kind(instance)["contact-sensor"], "contact_open").value is False
        )
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_concurrent_close_waiters_both_wait_until_owned_resources_retire():
    gateway = Gateway()
    entered = asyncio.Event()
    released = asyncio.Event()

    async def delayed_close():
        entered.set()
        await released.wait()

    gateway.close = delayed_close
    instance = provider(gateway)
    first = asyncio.create_task(instance.close())
    await entered.wait()
    second = asyncio.create_task(instance.close())
    await asyncio.sleep(0)
    assert not first.done() and not second.done()
    released.set()
    await asyncio.gather(first, second)


@pytest.mark.asyncio
async def test_hub_inventory_limit_is_rejected_before_retaining_or_truncating_state():
    gateway = Gateway({"base_stations": [{"id": 1, "location_id": "home"}]})
    instance = provider(gateway)
    try:
        await instance.refresh()
        runtime = instance._runtimes["home"]
        await runtime.transport.ready.wait()
        before = instance.snapshot()
        oversized = DeviceInfoDocList(
            "asset-home",
            tuple(
                DeviceDocument(
                    f"sensor-{index}", {"zid": f"sensor-{index}", "deviceType": "sensor.contact"}
                )
                for index in range(1024)
            ),
        )
        with pytest.raises(AlarmTransportError, match="device-limit-exceeded"):
            await runtime.transport.message(oversized)
        assert instance.snapshot() == before
        assert len(instance._observation_times) == 1
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_complete_hub_inventory_withdraws_only_its_missing_devices_during_partial_discovery():
    from halo_server.devices.catalog import DeviceCatalog

    catalog = DeviceCatalog(PROFILE, 1, 1)
    instance = provider(
        Gateway(
            {
                "base_stations": [
                    {"id": 1, "location_id": "home"},
                    {"id": 2, "location_id": "other"},
                ]
            },
            ("home", "other"),
        ),
        clock=lambda: 100,
        on_snapshot=lambda alarms, lights, chimes, keypads, **snapshot: catalog.apply(**snapshot),
    )

    def rows():
        return {row["id"]: row for row in catalog.snapshot(now=100)["devices"]}

    try:
        await instance.refresh()
        home, other = (instance._runtimes[name] for name in ("home", "other"))
        await asyncio.gather(home.transport.ready.wait(), other.transport.ready.wait())
        sensor = next(
            record for record in instance.snapshot() if record.identity.asset_id == "asset-home"
        )
        instance._store.mark_location_stale("other", other.epoch)
        await home.transport.message(DeviceInfoDocUpdate("asset-home", ()))
        assert rows()[sensor.key]["available"] is True and not catalog.complete
        await home.transport.message(DeviceInfoDocList("asset-home", ()))
        assert not catalog.complete
        assert rows()[sensor.key]["available"] is False
        assert rows()[sensor.key]["observed"]["contact_open"] is None
        assert rows()[sensor.key]["unavailable_reason"] == "device-removed"
        await instance._publish()
        assert rows()[sensor.key]["source_health"] == "unavailable"
        restored = DeviceDocument(
            "sensor",
            {"zid": "sensor", "deviceType": "sensor.contact", "commStatus": "ok", "faulted": True},
        )
        await home.transport.message(DeviceInfoDocList("asset-home", (restored,)))
        assert rows()[sensor.key]["observed"]["contact_open"] is True
        assert rows()[sensor.key]["available"] is True
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_confirmed_source_removal_is_unavailable_while_other_location_is_offline():
    from halo_server.devices.catalog import DeviceCatalog

    gateway = Gateway(
        {
            "base_stations": [{"id": 1, "location_id": "home"}, {"id": 2, "location_id": "other"}],
            "chimes": [{"id": 3, "location_id": "home", "alerts": {"connection": "online"}}],
        },
        ("home", "other"),
    )

    class Isolated(Transport):
        async def connect_once(self, **kwargs):
            if self.seed.location_id == "other":
                self.ready.set()
                raise AlarmTransportError("authentication-required")
            return await super().connect_once(**kwargs)

    catalog = DeviceCatalog(PROFILE, 1, 1)
    instance = NoncameraProvider(
        None,
        profile_id=PROFILE,
        account_generation=1,
        gateway=gateway,
        transport_factory=Isolated,
        clock=lambda: 100.0,
        on_snapshot=lambda alarms, lights, chimes, keypads, **snapshot: catalog.apply(**snapshot),
    )
    try:
        await instance.refresh()
        await asyncio.gather(
            *(runtime.transport.ready.wait() for runtime in instance._runtimes.values())
        )
        sensor = records_by_kind(instance)["contact-sensor"]
        chime = records_by_kind(instance)["chime"]
        before = {row["id"]: row for row in catalog.snapshot(now=100.0)["devices"]}
        assert before[sensor.key]["available"] is True
        assert before[chime.key]["available"] is True
        assert catalog.complete is False

        # Exercise another location publishing while removal awaits socket close.
        old_close = instance._runtimes["home"].transport.close

        async def publish_during_close():
            await instance._publish()
            await old_close()

        instance._runtimes["home"].transport.close = publish_during_close

        # This REST result is authoritative for the removed source even though
        # the surviving location's failed ticket keeps the overall batch partial.
        gateway.devices = {"base_stations": [{"id": 2, "location_id": "other"}], "chimes": []}
        await instance.refresh()
        rows = {row["id"]: row for row in catalog.snapshot(now=100.0)["devices"]}
        assert catalog.complete is False
        assert rows[sensor.key]["available"] is False
        assert rows[chime.key]["available"] is False
        removed_sensor = next(record for record in instance.snapshot() if record.key == sensor.key)
        assert removed_sensor.unavailable_reason == "source-removed"
        assert observation(removed_sensor, "contact_open").status == "stale"
        assert observation(removed_sensor, "contact_open").value is False

        # A restored source supersedes the tombstone without changing identity.
        gateway.devices = {
            "base_stations": [{"id": 1, "location_id": "home"}, {"id": 2, "location_id": "other"}]
        }
        await instance.refresh()
        await instance._runtimes["home"].transport.ready.wait()
        restored = {row["id"]: row for row in catalog.snapshot(now=100.0)["devices"]}
        assert restored[sensor.key]["available"] is True

        # Once every location is authoritatively absent, ordinary complete
        # reconciliation removes tombstones from the published provider batch.
        gateway.devices = {"doorbots": [], "chimes": []}
        await instance.refresh()
        assert catalog.complete is True
        assert instance.snapshot() == ()
        assert not instance._retired_records
    finally:
        await instance.close()


def alarm_panel(**fields):
    return DeviceDocument(
        "panel",
        {
            "zid": "panel",
            "deviceType": "security-panel",
            "mode": "none",
            "commStatus": "ok",
            **fields,
        },
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["none", "some", "all"])
async def test_complete_panel_inventory_observes_omitted_optional_alarm_fields(mode):
    clock = [100.0]
    instance = provider(
        Gateway({"base_stations": [{"id": 1, "location_id": "home"}]}), clock=lambda: clock[0]
    )
    try:
        await instance.refresh()
        transport = instance._runtimes["home"].transport
        await transport.ready.wait()
        message = DeviceInfoDocList("asset-home", (alarm_panel(mode=mode),))
        await transport.message(message)
        panel = records_by_kind(instance)["security-panel"]
        for name, value in (("alarm_state", "idle"), ("alarm_signal", "none")):
            state = observation(panel, name)
            assert state.value == value
            assert state.status == "current"
            assert state.observed_at == 100.0
        # An unchanged complete inventory is still a new observation.
        clock[0] = 200.0
        await transport.message(message)
        panel = records_by_kind(instance)["security-panel"]
        assert observation(panel, "alarm_state").observed_at == 200.0
        assert observation(panel, "alarm_signal").observed_at == 200.0
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_panel_patch_cannot_invent_or_refresh_an_absent_alarm_baseline():
    clock = [100.0]
    instance = provider(
        Gateway({"base_stations": [{"id": 1, "location_id": "home"}]}), clock=lambda: clock[0]
    )
    try:
        await instance.refresh()
        transport = instance._runtimes["home"].transport
        await transport.ready.wait()
        await transport.message(DeviceInfoDocUpdate("asset-home", (alarm_panel(),)))
        panel = records_by_kind(instance)["security-panel"]
        for name in ("alarm_state", "alarm_signal"):
            assert observation(panel, name).observed_at is None
            assert observation(panel, name).status == "stale"
        await transport.message(DeviceInfoDocList("asset-home", (alarm_panel(),)))
        clock[0] = 200.0
        await transport.message(
            DeviceInfoDocUpdate(
                "asset-home",
                (
                    DeviceDocument(
                        "panel",
                        {
                            "zid": "panel",
                            "mode": "all",
                            "siren": {"state": "off"},
                            "tamperStatus": "ok",
                        },
                    ),
                ),
            )
        )
        panel = records_by_kind(instance)["security-panel"]
        assert observation(panel, "alarm_mode").observed_at == 200.0
        assert observation(panel, "siren_active").observed_at == 200.0
        assert observation(panel, "alarm_state").observed_at == 100.0
        assert observation(panel, "alarm_signal").observed_at == 100.0
    finally:
        await instance.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fields",
    [
        {"alarmInfo": False},
        {"alarmInfo": []},
        {"alarmInfo": "clear"},
        {"alarmInfo": {}},
        {"alarmInfo": {"state": "future"}},
        {"alarmStatus": None},
        {"alarmStatus": "future"},
        {"mode": "future"},
        {"transitionDelayEndTimestamp": {}},
        {"transitionDelayEndTimestamp": True},
        {"transitionDelayEndTimestamp": -1},
    ],
)
async def test_complete_panel_does_not_grant_baseline_receipts_to_invalid_state(fields):
    instance = provider(Gateway({"base_stations": [{"id": 1, "location_id": "home"}]}))
    try:
        await instance.refresh()
        transport = instance._runtimes["home"].transport
        await transport.ready.wait()
        await transport.message(DeviceInfoDocList("asset-home", (alarm_panel(**fields),)))
        panel = records_by_kind(instance)["security-panel"]
        assert not all(
            observation(panel, name).status == "current"
            for name in ("alarm_mode", "alarm_state", "alarm_signal")
        )
        assert instance._store.snapshot.find_location("home").can_set_mode is False
    finally:
        await instance.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("alarm_state", ["entry-delay", "burglar-alarm", "future-state"])
async def test_transition_patch_does_not_refresh_or_clear_retained_alarm_evidence(alarm_state):
    clock = [100.0]
    instance = provider(
        Gateway({"base_stations": [{"id": 1, "location_id": "home"}]}), clock=lambda: clock[0]
    )
    try:
        await instance.refresh()
        transport = instance._runtimes["home"].transport
        await transport.ready.wait()
        await transport.message(
            DeviceInfoDocList("asset-home", (alarm_panel(alarmInfo={"state": alarm_state}),))
        )
        before = records_by_kind(instance)["security-panel"]
        clock[0] = 200.0
        await transport.message(
            DeviceInfoDocUpdate(
                "asset-home",
                (
                    DeviceDocument(
                        "panel",
                        {"zid": "panel", "mode": "none", "transitionDelayEndTimestamp": None},
                    ),
                ),
            )
        )
        after = records_by_kind(instance)["security-panel"]
        for name in ("alarm_state", "alarm_signal"):
            assert observation(after, name) == observation(before, name)
        # Replacement inventory, not a sparse omission, can establish clear.
        await transport.message(DeviceInfoDocList("asset-home", (alarm_panel(),)))
        panel = records_by_kind(instance)["security-panel"]
        assert observation(panel, "alarm_state").value == "idle"
        assert observation(panel, "alarm_signal").value == "none"
        assert observation(panel, "alarm_state").observed_at == 200.0
        assert observation(panel, "alarm_signal").observed_at == 200.0
    finally:
        await instance.close()


@pytest.mark.asyncio
async def test_transition_only_patch_observes_phase_without_refreshing_alarm_signal():
    clock = [100.0]
    instance = provider(
        Gateway({"base_stations": [{"id": 1, "location_id": "home"}]}), clock=lambda: clock[0]
    )
    try:
        await instance.refresh()
        transport = instance._runtimes["home"].transport
        await transport.ready.wait()
        await transport.message(DeviceInfoDocList("asset-home", (alarm_panel(mode="all"),)))
        for tick, deadline, phase in (
            (200.0, 1_800_000_000_000, "exit-delay"),
            (210.0, None, "idle"),
            (220.0, 0, "idle"),
        ):
            clock[0] = tick
            await transport.message(
                DeviceInfoDocUpdate(
                    "asset-home",
                    (
                        DeviceDocument(
                            "panel", {"zid": "panel", "transitionDelayEndTimestamp": deadline}
                        ),
                    ),
                )
            )
            panel = records_by_kind(instance)["security-panel"]
            assert observation(panel, "alarm_state").value == phase
            assert observation(panel, "alarm_state").observed_at == tick
            assert observation(panel, "alarm_signal").observed_at == 100.0
    finally:
        await instance.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("prior", ["burglar-alarm", "entry-delay", "future-state"])
@pytest.mark.parametrize("message_type", [DeviceInfoDocList, DeviceInfoDocUpdate])
async def test_exact_null_panel_alarm_info_is_an_observed_clear(prior, message_type):
    clock = [100.0]
    instance = provider(
        Gateway({"base_stations": [{"id": 1, "location_id": "home"}]}), clock=lambda: clock[0]
    )
    try:
        await instance.refresh()
        transport = instance._runtimes["home"].transport
        await transport.ready.wait()
        await transport.message(
            DeviceInfoDocList("asset-home", (alarm_panel(alarmInfo={"state": prior}),))
        )
        clock[0] = 200.0
        document = (
            alarm_panel(alarmInfo=None)
            if message_type is DeviceInfoDocList
            else DeviceDocument("panel", {"zid": "panel", "alarmInfo": None})
        )
        await transport.message(message_type("asset-home", (document,)))
        panel = records_by_kind(instance)["security-panel"]
        for name, value in (("alarm_state", "idle"), ("alarm_signal", "none")):
            state = observation(panel, name)
            assert state.value == value
            assert state.status == "current"
            assert state.observed_at == 200.0
        normalized = instance._store.snapshot.find_location("home").security_panel
        assert normalized.faulted_devices_valid is True
        assert normalized.faulted_device_ids is None  # Clear does not invent bypass safety.
    finally:
        await instance.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "raw_type,initial,patch",
    [
        (
            "comp.bluejay.sensor_bluejay_wsc",
            {
                "components": {
                    "alarm.smoke": {"alarmStatus": "active"},
                    "alarm.co": {"alarmStatus": "inactive"},
                }
            },
            {"components": {"alarm.co": {"alarmStatus": "inactive"}}},
        ),
        (
            "listener.smoke-co",
            {"smoke": {"alarmStatus": "active"}, "co": {"alarmStatus": "inactive"}},
            {"co": {"alarmStatus": "inactive"}},
        ),
        (
            "alarm.co",
            {"smoke": {"alarmStatus": "active"}, "alarmStatus": "inactive"},
            {"alarmStatus": "inactive"},
        ),
    ],
)
async def test_detector_receipts_and_signal_keep_original_component_ages(raw_type, initial, patch):
    now = [100.0]
    gateway = Gateway({"base_stations": [{"id": 1, "location_id": "home"}]})
    instance = provider(gateway, clock=lambda: now[0])
    try:
        await instance.refresh()
        transport = instance._runtimes["home"].transport
        await transport.ready.wait()
        first = DeviceDocument(
            "sensor", {"zid": "sensor", "deviceType": raw_type, "commStatus": "ok", **initial}
        )
        await transport.message(DeviceInfoDocList("asset-home", (first,)))
        now[0] = 200.0
        update = DeviceDocument("sensor", {"zid": "sensor", **patch})
        await transport.message(DeviceInfoDocUpdate("asset-home", (update,)))
        now[0] = 300.0
        unrelated = DeviceDocument(
            "sensor", {"zid": "sensor", "components": {"alarm.smoke": {"batteryLevel": 80}}}
        )
        await transport.message(DeviceInfoDocUpdate("asset-home", (unrelated,)))
        sensor = next(row for row in instance.snapshot() if row.identity.device_id == "sensor")
        assert observation(sensor, "smoke_detected").value is True
        assert observation(sensor, "smoke_detected").observed_at == 100
        assert observation(sensor, "co_detected").value is False
        assert observation(sensor, "co_detected").observed_at == 200
        assert observation(sensor, "alarm_signal").value == "fire"
        assert observation(sensor, "alarm_signal").observed_at == 100
        for name in ("alarm_signal", "smoke_detected", "co_detected"):
            detail = observation(sensor, name).as_dict(now=now[0], max_age=150)
            assert detail["status"] == ("current" if name == "co_detected" else "stale")
    finally:
        await instance.close()
