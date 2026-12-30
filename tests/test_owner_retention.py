"""Owner-confirmed identity reclamation with real stores and synthetic inventories."""

import json
from dataclasses import replace
from types import SimpleNamespace
from uuid import uuid4

import pytest
from test_device_bridge_registry import record
from test_homekit_registry import inventory
from test_native_service import service_fixture

from halo_server.api.admin import AdminProtocolError
from halo_server.cli import main
from halo_server.devices.bridge_registry import MAX_PROFILES, BridgeRegistryError
from halo_server.devices.catalog import CatalogError, DeviceCatalog
from halo_server.devices.models import MAX_DEVICES
from halo_server.devices.monitor import _Binding
from halo_server.homekit.recording_settings import RecordingSettingsError
from halo_server.homekit.registry import RegistryError
from halo_server.homekit.settings import AudioPreferences
from halo_server.homekit.storage_owner import PairingDirectoryOwner
from halo_server.media.formats import MAX_NATIVE_CAMERAS
from halo_server.owner_client import AdminClient


def setup(tmp_path):
    service, client, sessions = service_fixture(tmp_path)
    service.paths.prepare_homekit()
    monitor = service._device_monitor
    monitor.policy = replace(monitor.policy, enabled=True)
    scope = sessions.active_scope
    monitor._binding = _Binding(client, scope, 1)
    monitor._binding.active.set()
    monitor._catalog = DeviceCatalog(scope.profile_id, scope.generation, 1)
    return service, scope.profile_id, monitor._catalog


async def review(service, area):
    return await service.handle_admin("identity_review", {"area": area})


async def reclaim(service, area, prior, **changes):
    return await service.handle_admin(
        "identity_reclaim", {"area": area, "review": prior["review"], "confirm": True} | changes
    )


def enroll(bridge, source):
    saved = bridge._store.reconcile(source)
    bridge._audio_store.reconcile(saved, source)
    bridge._recording_store.reconcile(saved, source)
    return saved


def camera(registry, profile, camera_id):
    return next(row for row in registry.entries if row.key == (profile, camera_id))


def pairing(directory, identity):
    path = directory / f"AccessoryInfo.{identity.username.replace(':', '')}.json"
    path.write_bytes(b"pairing record")
    return path


@pytest.mark.asyncio
async def test_full_camera_registry_reclaims_only_reviewed_unpublished_defaults(tmp_path):
    service, profile, _ = setup(tmp_path)
    bridge = service._homekit_bridge
    old = inventory(tuple(map(str, range(MAX_NATIVE_CAMERAS))))
    saved = enroll(bridge, old)
    # Same API ID as the current Ring camera, different profile.
    paired = camera(saved, old.profile_id, "42")
    path = pairing(service.paths.homekit_pairing_directory, paired)
    selected = bridge._store.set_selected(old.profile_id, ["7"], expected_revision=saved.revision)
    muted = bridge._audio_store.load().camera(old.profile_id, "8")
    bridge._audio_store.set_preferences(
        *muted.key,
        muted.accessory_id,
        AudioPreferences(microphone_muted=True),
        expected_revision=muted.preferences_revision,
    )
    with pytest.raises(RegistryError, match="capacity"):
        await bridge._load_registry()
    result = await review(service, "cameras")
    assert result["cameras"] == {"capacity": 256, "retained": 256, "active": 0, "eligible": 253}
    assert paired.username not in json.dumps(result) and old.profile_id not in json.dumps(result)
    assert bridge._store.load() == selected
    with pytest.raises(AdminProtocolError):
        await reclaim(service, "cameras", result, confirm=False)
    done = await reclaim(service, "cameras", result)
    assert done["reclaimed"] == {"cameras": 253}
    with pytest.raises(AdminProtocolError) as error:
        await reclaim(service, "cameras", result)
    assert error.value.code == "configuration_conflict"
    await bridge._load_registry()
    current = bridge._store.load()
    assert current.installation_id == saved.installation_id
    assert camera(current, old.profile_id, "42") == paired
    assert camera(current, profile, "42").accessory_uuid != paired.accessory_uuid
    assert camera(current, old.profile_id, "7").selected
    assert bridge._audio_store.load().camera(*muted.key).preferences.microphone_muted
    for store in (bridge._audio_store, bridge._recording_store):
        assert {row.key for row in store.load().entries} == {row.key for row in current.entries}
    assert path.read_bytes() == b"pairing record"
    assert (await review(service, "cameras"))["cameras"]["active"] == 1


@pytest.mark.asyncio
async def test_camera_review_rechecks_storage_and_durable_eligibility(tmp_path):
    service, profile, _ = setup(tmp_path)
    bridge = service._homekit_bridge
    saved = enroll(bridge, inventory(("42", "absent"), profile=profile))
    directory = service.paths.homekit_pairing_directory
    prior = await review(service, "cameras")
    assert prior["cameras"]["eligible"] == 1
    owner = PairingDirectoryOwner.acquire(directory)
    try:
        assert (await review(service, "cameras"))["review"] is None
        with pytest.raises(AdminProtocolError):
            await reclaim(service, "cameras", prior)
        # The daemon can pin the acknowledged adapter's descriptors while
        # reviewing other, unpublished identities. It must leave them open.
        bridge._runtime = SimpleNamespace(_pairing_owner=owner)
        bridge._registry = saved
        bridge._config_signature = (None, saved.revision, [], False)
        assert await review(service, "cameras") == prior
        assert await review(service, "cameras") == prior
    finally:
        bridge._runtime = None
        owner.close()
    intent = directory / ".pending"
    intent.write_bytes(b"unresolved")
    assert not (await review(service, "cameras"))["pairing_storage_known"]
    intent.unlink()
    pairing(directory, camera(saved, profile, "absent"))
    with pytest.raises(AdminProtocolError):
        await reclaim(service, "cameras", prior)
    assert bridge._store.load() == saved


@pytest.mark.asyncio
async def test_camera_reclaim_empty_stores_distinct_from_loss(tmp_path):
    service, _, _ = setup(tmp_path)
    bridge = service._homekit_bridge
    enroll(bridge, inventory())
    await reclaim(service, "cameras", await review(service, "cameras"))
    for store in (bridge._store, bridge._recording_store, bridge._audio_store):
        assert not store.load().entries and store.load().revision
    await bridge._load_registry()
    assert len(bridge._recording_store.load().entries) == 1


@pytest.mark.asyncio
async def test_enrollment_markers_still_detect_lost_empty_stores(tmp_path):
    service, _, _ = setup(tmp_path)
    cameras = service._homekit_bridge
    devices = service._device_monitor.bridge
    enroll(cameras, inventory())
    configure(devices, str(uuid4()))
    for area, store, error in (
        ("cameras", cameras._recording_store, RecordingSettingsError),
        ("bridge", devices.store, BridgeRegistryError),
    ):
        await reclaim(service, area, await review(service, area))
        assert store.load().revision > 0
        store.path.unlink()
        with pytest.raises(error, match="missing"):
            store.load()


def configure(bridge, profile, *devices):
    return bridge.store.configure(
        profile,
        enabled=False,
        auto_import=False,
        records=devices,
        expected_revision=bridge.store.load().revision,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("paired", [False, True])
async def test_bridge_profile_churn_preserves_paired_and_reopens_capacity(tmp_path, paired):
    service, profile, _ = setup(tmp_path)
    bridge = service._device_monitor.bridge
    for _ in range(MAX_PROFILES):
        old = str(uuid4())
        saved = configure(bridge, old, record(profile=old))
    with pytest.raises(BridgeRegistryError, match="capacity"):
        configure(bridge, profile)
    if paired:
        service.paths.prepare_homekit_devices()
        identity = saved.profiles[0]
        path = pairing(service.paths.homekit_device_pairing_directory, identity)
    prior = await review(service, "bridge")
    assert prior["profiles"]["active"] == 0
    assert prior["profiles"]["eligible"] == prior["devices"]["eligible"] == MAX_PROFILES - paired
    await reclaim(service, "bridge", prior)
    assert len(bridge.store.load().profiles) == paired
    assert len(bridge.store.load().entries) == paired
    after = configure(bridge, profile)
    assert len(after.profiles) == 1 + paired
    if paired:
        assert after.profile(identity.profile_id) == identity
        assert path.read_bytes() == b"pairing record"


@pytest.mark.asyncio
async def test_catalog_requires_explicit_absence_and_fresh_review_before_replacement(tmp_path):
    service, profile, catalog = setup(tmp_path)
    rows = tuple(record(i, profile=profile) for i in range(MAX_DEVICES))
    catalog.apply(rows, complete=True, revision=1, observed_at=10)
    catalog.apply((), complete=False, revision=2, observed_at=11)
    assert not (await review(service, "catalog"))["review"]
    catalog.apply((), complete=True, revision=3, observed_at=12)
    replacement = record(MAX_DEVICES, profile=profile)
    with pytest.raises(CatalogError):
        catalog.apply((replacement,), complete=False, revision=4, observed_at=13)
    prior = await review(service, "catalog")
    assert prior["catalog"] == {"active": 0, "retained": 1024, "capacity": 1024, "eligible": 1024}
    catalog.apply(rows[:1], complete=True, revision=4, observed_at=14)
    with pytest.raises(AdminProtocolError):
        await reclaim(service, "catalog", prior)
    assert catalog.size == MAX_DEVICES
    reviewed = await review(service, "catalog")
    assert reviewed["catalog"]["active"] == 1
    await reclaim(service, "catalog", reviewed)
    assert catalog.records() == rows[:1]
    catalog.apply((rows[0], replacement), complete=True, revision=5, observed_at=15)
    assert len(catalog.snapshot(now=15)["devices"]) == 2
    catalog.apply(rows[:1], complete=True, revision=6, observed_at=16)
    reviewed = await review(service, "catalog")
    # Even exactly the same keys becoming absent again need a new review.
    catalog.apply((rows[0], replacement), complete=True, revision=7, observed_at=17)
    catalog.apply(rows[:1], complete=True, revision=8, observed_at=18)
    with pytest.raises(AdminProtocolError):
        await reclaim(service, "catalog", reviewed)


@pytest.mark.asyncio
async def test_full_catalog_records_absence_then_admits_replacement_after_review(tmp_path):
    service, profile, catalog = setup(tmp_path)
    monitor = service._device_monitor
    monitor.bridge.observe = lambda *_: None
    rows = tuple(record(i, profile=profile, source_health="online") for i in range(MAX_DEVICES))
    updated = replace(rows[1], observations=())
    new = record(MAX_DEVICES, profile=profile)
    inventory = (new, updated, *rows[2:])

    def send(records, revision):
        monitor._receive(
            monitor._binding,
            dict(records=records, complete=True, revision=revision, observed_at=10 + revision),
        )
        assert catalog.size == MAX_DEVICES and catalog.revision == revision

    send(rows, 1)
    send(inventory, 2)
    assert catalog.absent_ids() == {rows[0].key}
    assert not catalog.bridge_row(rows[0].key, now=12, max_age=360, fields={"contact_open"})
    assert updated in catalog.records() and not catalog.contains(new.key)
    assert monitor._state == "partial" and not catalog.complete
    prior = await review(service, "catalog")
    assert prior["catalog"]["eligible"] == 1
    send(inventory, 3)
    await reclaim(service, "catalog", prior)
    assert catalog.size == MAX_DEVICES - 1
    send(inventory, 4)
    assert not catalog.contains(rows[0].key) and catalog.contains(new.key)
    assert monitor._state == "ready" and catalog.complete


@pytest.mark.asyncio
@pytest.mark.parametrize("paired", [False, True])
async def test_catalog_replacement_preserves_enrolled_children(tmp_path, monkeypatch, paired):
    monkeypatch.setattr("halo_server.devices.catalog.MAX_DEVICES", 1)
    service, profile, catalog = setup(tmp_path)
    bridge = service._device_monitor.bridge
    child = record(1, profile=profile)
    catalog.apply((child,), complete=True, revision=1, observed_at=10)
    saved = configure(bridge, profile, child)
    if paired:
        service.paths.prepare_homekit_devices()
        path = pairing(service.paths.homekit_device_pairing_directory, saved.profile(profile))
    catalog.apply((record(2, profile=profile),), complete=True, revision=2, observed_at=11)
    assert catalog.absent_ids() == {child.key}
    assert not (await review(service, "catalog"))["review"]
    assert (await review(service, "bridge"))["devices"]["eligible"] == int(not paired)
    assert bridge.store.load() == saved
    if paired:
        assert path.read_bytes() == b"pairing record"


@pytest.mark.asyncio
async def test_bridge_reclaim_must_precede_removal_of_enrolled_catalog_device(tmp_path):
    service, profile, catalog = setup(tmp_path)
    bridge = service._device_monitor.bridge
    devices = (record(1, profile=profile), record(2, profile=profile))
    catalog.apply(devices, complete=True, revision=1, observed_at=10)
    saved = configure(bridge, profile, *devices)
    catalog.apply(devices[:1], complete=True, revision=2, observed_at=11)
    assert not (await review(service, "catalog"))["review"]
    prior = await review(service, "bridge")
    assert prior["profiles"]["active"] == prior["devices"]["active"] == 1
    assert prior["profiles"]["eligible"] == 0
    assert prior["devices"]["eligible"] == 1
    await reclaim(service, "bridge", prior)
    assert bridge.store.load().profiles == saved.profiles
    await reclaim(service, "catalog", await review(service, "catalog"))
    assert catalog.records() == devices[:1]


def test_cli_requires_review_and_explicit_confirmation(monkeypatch):
    calls = []

    async def request(self, method, **params):
        calls.append((method, params))
        return {}

    monkeypatch.setattr(AdminClient, "request", request)
    command = ["homekit", "retention", "cameras"]
    token = "f" * 64
    assert main(command) == 0
    with pytest.raises(SystemExit):
        main([*command, "--reclaim", token])
    with pytest.raises(SystemExit):
        main([*command, "--yes"])
    assert main([*command, "--reclaim", token, "--yes"]) == 0
    assert calls == [
        ("identity_review", {"area": "cameras"}),
        ("identity_reclaim", {"area": "cameras", "review": token, "confirm": True}),
    ]
