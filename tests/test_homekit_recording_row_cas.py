"""Recording HAP CAS is per camera; owner opt-in stays whole-store CAS."""

import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Barrier

import pytest
from test_homekit_recording_settings import configuration
from test_homekit_registry import PROFILE, inventory

from halo_server.homekit.recording_settings import (
    RecordingPreferences,
    RecordingSettingsConflict,
    RecordingSettingsError,
    RecordingSettingsStore,
)
from halo_server.homekit.registry import RegistryStore


def enroll(tmp_path):
    observed = inventory(("one", "two"))
    registry = RegistryStore(tmp_path / "registry.json").reconcile(observed)
    store = RecordingSettingsStore(tmp_path / "recording.json")
    return store, store.reconcile(registry, observed)


def put(store, row, preferences, revision=None):
    return store.set_hap_preferences(
        row.profile_id,
        row.camera_id,
        row.accessory_id,
        preferences,
        expected_preferences_revision=row.preferences_revision if revision is None else revision,
    )


def encoded_settings(snapshot, version):
    owner_field = "owner_event" if version == 3 else "owner_warm"
    entries = []
    for row in snapshot.entries:
        entry = {
            "profile_id": row.profile_id,
            "camera_id": row.camera_id,
            "accessory_id": row.accessory_id,
            owner_field: row.owner_warm,
            "preferences": row.preferences.wire(),
        }
        if version >= 2:
            entry["preferences_revision"] = row.preferences_revision
        entries.append(entry)
    return {"version": version, "revision": 17, "entries": entries}


def test_different_camera_concurrent_changes_preserve_both_rows(tmp_path):
    store, first = enroll(tmp_path)
    barrier = Barrier(2)
    preferences = RecordingPreferences(True, True, configuration())

    def change(row):
        barrier.wait(2)
        return put(RecordingSettingsStore(store.path), row, preferences)

    with ThreadPoolExecutor(2) as pool:
        list(pool.map(change, first.entries))
    saved = store.load()
    assert saved.revision == first.revision + 2
    assert all(
        row.preferences == preferences and row.preferences_revision == 1 for row in saved.entries
    )
    assert all(not row.owner_warm for row in saved.entries)


def test_same_camera_aba_rejects_old_intent_and_noop_does_not_advance(tmp_path):
    store, first = enroll(tmp_path)
    row = first.entries[0]
    enabled = RecordingPreferences(True, False, configuration())
    second = put(store, row, enabled)
    assert put(store, second.entries[0], enabled) == second
    third = put(store, second.entries[0], row.preferences)
    assert third.entries[0].preferences == row.preferences
    assert third.entries[0].preferences_revision == 2
    with pytest.raises(RecordingSettingsConflict):
        put(store, row, enabled)
    assert store.load() == third
    owner = store.set_owner_warm(
        PROFILE, row.camera_id, row.accessory_id, True, expected_revision=third.revision
    )
    assert owner.entries[0].preferences_revision == 2
    with pytest.raises(RecordingSettingsConflict):
        store.set_owner_warm(
            PROFILE, row.camera_id, row.accessory_id, False, expected_revision=third.revision
        )


@pytest.mark.parametrize("version", [1, 2])
def test_event_migration_preserves_tokens_privacy_and_identity_atomically(tmp_path, version):
    store, first = enroll(tmp_path)
    selected = RecordingPreferences(True, True, configuration())
    first = put(store, first.entries[0], selected)
    first = store.set_owner_warm(
        *first.entries[0].key, first.entries[0].accessory_id, True, expected_revision=first.revision
    )
    store.path.write_text(json.dumps(encoded_settings(first, version)))
    migrated = RecordingSettingsStore(store.path).load()
    assert migrated.version == 3 and migrated.revision == 18
    assert migrated.entries == tuple(
        replace(row, preferences_revision=17) if version == 1 else row for row in first.entries
    )
    saved = json.loads(store.path.read_text())
    assert saved["version"] == 3
    assert [row["owner_event"] for row in saved["entries"]] == [True, False]
    assert all("owner_warm" not in row for row in saved["entries"])
    assert store.load() == migrated
    with pytest.raises(RecordingSettingsConflict):
        store.set_owner_warm(
            *first.entries[0].key, first.entries[0].accessory_id, False, expected_revision=17
        )
    updated = put(store, migrated.entries[1], selected)
    assert updated.entries[0] == migrated.entries[0]
    assert updated.entries[1].preferences_revision == migrated.entries[1].preferences_revision + 1
    with pytest.raises(RecordingSettingsConflict):
        put(store, migrated.entries[1], RecordingPreferences())
    store.path.unlink()
    with pytest.raises(RecordingSettingsError, match="missing"):
        store.load()


@pytest.mark.parametrize("version", [1, 2, 3])
@pytest.mark.parametrize("owner", [0, "false", None, "both", "wrong_key"])
def test_malformed_opt_in_is_never_rewritten_or_accepted(tmp_path, version, owner):
    store, first = enroll(tmp_path)
    value = encoded_settings(first, version)
    key, other = ("owner_event", "owner_warm") if version == 3 else ("owner_warm", "owner_event")
    row = value["entries"][1]
    if owner == "both":
        row[other] = True
    elif owner == "wrong_key":
        row[other] = row.pop(key)
    else:
        row[key] = owner
    encoded = json.dumps(value)
    store.path.write_text(encoded)
    with pytest.raises(RecordingSettingsError):
        store.load()
    assert store.path.read_text() == encoded


@pytest.mark.parametrize("legacy", [1, 2])
def test_store_rejects_downgrade_even_with_current_revision(tmp_path, legacy):
    store, current = enroll(tmp_path)
    with pytest.raises(RecordingSettingsError):
        store.save(replace(current, version=legacy))
    with pytest.raises(RecordingSettingsError):
        store.update(lambda snapshot: replace(snapshot, version=legacy))
    assert store.load() == current


def test_empty_legacy_store_cannot_create_or_erase_enrollment(tmp_path):
    observed = inventory()
    registry = RegistryStore(tmp_path / "registry.json").reconcile(observed)
    store = RecordingSettingsStore(tmp_path / "recording.json")
    empty = json.dumps({"version": 2, "revision": 0, "entries": []})
    store.path.write_text(empty)
    store.path.chmod(0o600)
    migrated = store.reconcile(registry, inventory(complete=False))
    assert migrated.version == 3 and not migrated.entries
    assert store.load() == migrated
    assert store.reconcile(registry, observed).entries
    store.path.write_text(empty)
    with pytest.raises(RecordingSettingsError, match="missing"):
        store.reconcile(registry, observed)
    assert store.path.read_text() == empty


def test_whole_store_save_cannot_rewind_or_skip_camera_revision(tmp_path):
    store, first = enroll(tmp_path)
    row = first.entries[0]
    with pytest.raises(RecordingSettingsError, match="exactly once"):
        store.save(
            replace(
                first,
                entries=(replace(row, preferences=RecordingPreferences(True)), first.entries[1]),
            ),
            expected_revision=first.revision,
        )
    assert store.load() == first
