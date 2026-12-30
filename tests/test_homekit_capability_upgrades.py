"""A trusted inventory can add services without replacing paired accessories."""

import asyncio
import socket
from dataclasses import replace
from uuid import uuid4

import pytest
from test_homekit_audio_settings import save, source
from test_homekit_live_recovery import prepare
from test_homekit_registry import OTHER_PROFILE, PROFILE, inventory
from test_native_service import Camera, service_fixture

from halo_server.homekit.models import CameraPolicy
from halo_server.homekit.registry import RegistryStore
from halo_server.homekit.settings import AudioPreferences, AudioSettingsError, AudioSettingsStore


@pytest.mark.parametrize("muted", [False, True])
def test_complete_inventory_adds_audio_and_talkback_once_without_resetting_preferences(
    tmp_path, muted
):
    unsupported = source(microphone=False, speaker=False)
    registry = RegistryStore(tmp_path / "registry.json").reconcile(unsupported)
    store = AudioSettingsStore(tmp_path / "audio.json")
    first = store.reconcile(registry, unsupported)
    original = save(store, first, AudioPreferences(muted, muted, 27, 35))
    row = original.entries[0]
    assert not row.microphone and not row.speaker
    with pytest.raises(AudioSettingsError):
        store.save(replace(original, entries=(replace(row, microphone=True),)))
    for ignored in (source(complete=False), source(profile=OTHER_PROFILE), inventory(())):
        assert store.reconcile(registry, ignored) == original
    mic = store.reconcile(registry, source(speaker=False))
    assert mic.entries == (replace(row, microphone=True),)
    assert mic.revision == original.revision + 1
    both = store.reconcile(registry, source())
    assert both.entries == (replace(row, microphone=True, speaker=True),)
    assert both.revision == mic.revision + 1
    before = store.path.read_bytes()
    for observed in (source(), unsupported, source(complete=False), inventory(())):
        assert AudioSettingsStore(store.path).reconcile(registry, observed) == both
        assert store.path.read_bytes() == before


def test_doorbell_upgrade_keeps_selected_identity_and_never_downgrades(tmp_path):
    store = RegistryStore(tmp_path / "registry.json")
    initial = store.reconcile(inventory())
    selected = store.set_selected(
        PROFILE, [initial.entries[0].camera_id], expected_revision=initial.revision
    )
    assert store.reconcile(inventory(complete=False, doorbell=True)) == selected
    promoted = store.reconcile(inventory(doorbell=True), expected_revision=selected.revision)
    assert promoted == replace(
        selected,
        revision=selected.revision + 1,
        entries=(replace(selected.entries[0], doorbell=True),),
    )
    assert RegistryStore(store.path).reconcile(inventory()) == promoted
    assert store.reconcile(inventory(doorbell=True)) == promoted


@pytest.mark.asyncio
@pytest.mark.parametrize("prepared", [True, False])
async def test_only_busy_camera_waits_for_close_before_publishing_new_services(tmp_path, prepared):
    devices = [Camera(str(i), capabilities=()) for i in range(2)]
    service, _, _ = service_fixture(tmp_path, cameras=devices)
    service._main_loop = asyncio.get_running_loop()
    bridge = service._homekit_bridge
    await bridge._load_registry()
    observed = service._homekit_backend.inventory()
    bridge._registry = bridge._store.set_selected(
        observed.profile_id,
        [camera.scope.camera_id for camera in observed.cameras],
        expected_revision=bridge._registry.revision,
    )
    for device in devices:
        device.capabilities.add("video")
    boot, session = str(uuid4()), str(uuid4())
    await bridge._broker.ready(boot)
    scope = await service.homekit.update_policy(
        boot,
        service.homekit.inventory().cameras[0].scope,
        CameraPolicy(synchronized=True, streaming=True),
    )
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as receiver:
        receiver.bind(("127.0.0.1", 0))
        try:
            if prepared:
                await prepare(bridge._live, boot, scope, receiver, session)
            viewer = await service.homekit.open_live(boot, scope)
            for device in devices:
                device.capabilities.add("ding")
            await bridge._load_registry()
            await bridge._broker.refresh()
            assert viewer.is_current()
            assert [row.microphone for row in bridge._audio_settings.entries] == [False, True]
            assert [row.doorbell for row in bridge._registry.entries] == [False, True]
            bridge._updates.clear()
            await viewer.close()
            if prepared:
                await bridge._live.stop(boot, scope, session)
            await asyncio.wait_for(bridge._updates.wait(), 1)
            await bridge._load_registry()
            assert all(row.microphone and row.speaker for row in bridge._audio_settings.entries)
            assert all(row.doorbell and row.selected for row in bridge._registry.entries)
        finally:
            await bridge._broker.retired(boot)
