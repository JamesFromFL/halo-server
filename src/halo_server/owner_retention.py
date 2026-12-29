"""Owner-reviewed reclamation of absent, unpublished identities only.

Pairing records are never parsed, changed or deleted here. Any HAP artifact,
unresolved storage intent or publication history protects the corresponding
identity. An empty pairing directory is evidence only while pinned and owned.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
from contextlib import ExitStack, contextmanager, suppress
from dataclasses import replace

from halo_server.account_scope import AccountScope
from halo_server.api.admin import AdminProtocolError
from halo_server.devices.bridge_registry import MAX_PROFILES, MAX_RETAINED_DEVICES
from halo_server.devices.models import MAX_DEVICES
from halo_server.homekit.pairing_maintenance import MaintenanceOwner
from halo_server.homekit.recording_settings import RecordingPreferences
from halo_server.homekit.settings import AudioPreferences
from halo_server.homekit.storage_owner import PairingDirectoryOwner, PairingStorageError
from halo_server.media.formats import MAX_NATIVE_CAMERAS
from halo_server.media.manager import owned_thread, settle_owned
from halo_server.paths import open_private_directory
from halo_server.private_json import PrivateJsonError, PrivateJsonStore

_HAP_FILE = re.compile(r"(?:AccessoryInfo|IdentifierCache|ControllerStorage)\.([A-F0-9]{12})\.json")
_AREAS = {"cameras", "bridge", "catalog"}


def _counts(capacity, retained, active, eligible):
    return {"capacity": capacity, "retained": retained, "active": active, "eligible": eligible}


def _review(area, scope, revisions, candidates, expected):
    # A confirmation only applies to the exact reviewed identities and scope.
    # No device identifiers, setup information or profile names leave the owner.
    token = None
    if candidates:
        body = [area, scope, revisions, sorted(candidates)]
        token = hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()
    if expected is not None and expected != token:
        raise AdminProtocolError("configuration_conflict", "Retention changed. Review again.")
    return token


@contextmanager
def _pinned_owner(runtime):
    """Duplicate the live descriptors before yielding control to the worker."""
    if getattr(runtime, "_pairing_owner", None) is None:
        yield None
        return
    owner = MaintenanceOwner.capture(runtime, None)
    try:
        yield owner
    finally:
        owner.close()


@contextmanager
def _pairing_files(directory, owner):
    """Use the daemon's pinned directory, or obtain exclusive offline ownership."""
    with ExitStack() as stack:
        if owner is None:
            try:
                owner = PairingDirectoryOwner.acquire(directory)
            except PairingStorageError:
                yield None
                return
            stack.callback(owner.close)
        used = set()
        # Separate the scan position from the adapter's inherited handle.
        directory_fd = os.open(".", os.O_RDONLY | os.O_DIRECTORY, dir_fd=owner.directory_fd)
        stack.callback(os.close, directory_fd)
        with os.scandir(directory_fd) as entries:
            for index, entry in enumerate(entries):
                match = _HAP_FILE.fullmatch(entry.name)
                if index >= 1024 or not match:
                    # Includes write-ahead intent or an unfinished rename.
                    yield None
                    return
                used.add(match[1])
        yield used


def _unpublished(row, used):
    return used is not None and row.username.replace(":", "") not in used


class _Locked:
    """Hold all affected file locks through review and any confirmed removal."""

    def __init__(self, stack, store):
        self.store = store
        self.directory = stack.enter_context(store._transaction())
        self.snapshot = store._read_locked(self.directory)

    def discard(self, **collections):
        current = self.snapshot
        for name, removed in collections.items():
            if name not in {"entries", "profiles"} or not removed <= set(getattr(current, name)):
                raise ValueError("Invalid retention subset")
        candidate = replace(
            current,
            **{
                name: tuple(row for row in getattr(current, name) if row not in removed)
                for name, removed in collections.items()
            },
        )
        if current != candidate:
            # The ordinary save methods intentionally reject *all* removals.
            # This path permits only strict subtraction of the reviewed rows.
            self.snapshot = PrivateJsonStore._save_locked(
                self.store, self.directory, current, self.store._validated(candidate)
            )


def _camera_rows(bridge, scope, present, owner, expected):
    with ExitStack() as stack:
        registry = _Locked(stack, bridge._store)
        audio = _Locked(stack, bridge._audio_store)
        recording = _Locked(stack, bridge._recording_store)
        journal = _Locked(stack, bridge._pairing_admin.store)
        used = stack.enter_context(_pairing_files(bridge._paths.homekit_pairing_directory, owner))
        if owner is not None and registry.snapshot != bridge._registry:
            # Only the daemon's acknowledged camera set can exclude live writes.
            used = None
        protected = {
            row.key for row in journal.snapshot.entries
        } | bridge._pairing_admin.local_denied
        active = 0
        removable = set()
        for row in registry.snapshot.entries:
            if row.profile_id == scope[0] and (present is None or row.camera_id in present):
                active += 1
                continue
            if row.selected or row.key in protected or not _unpublished(row, used):
                continue
            sound = audio.snapshot.camera(*row.key)
            clip = recording.snapshot.camera(*row.key)
            if sound and (
                sound.accessory_id != row.accessory_uuid or sound.preferences != AudioPreferences()
            ):
                continue
            if clip and (
                clip.accessory_id != row.accessory_uuid
                or clip.owner_warm
                or clip.preferences != RecordingPreferences()
            ):
                continue
            removable.add(row)
        revisions = [store.snapshot.revision for store in (registry, audio, recording, journal)]
        ids = {row.accessory_uuid for row in removable}
        token = _review("cameras", scope, revisions, ids, expected)
        counts = _counts(
            MAX_NATIVE_CAMERAS,
            len(registry.snapshot.entries),
            None if present is None else active,
            len(removable),
        )
        if expected:
            # Only default, unpublished companion rows qualify. If a write
            # fails the durable registry still owns every remaining identity.
            # Reconciliation can recreate those exact defaults on a retry.
            keys = {row.key for row in removable}
            for store in (audio, recording):
                store.discard(
                    entries={
                        row
                        for row in store.snapshot.entries
                        if row.key in keys and row.accessory_id in ids
                    }
                )
            registry.discard(entries=removable)
        return (
            {"cameras": counts, "review": token, "pairing_storage_known": used is not None},
            registry.snapshot,
            audio.snapshot,
            recording.snapshot,
        )


def _bridge_rows(bridge, scope, present, absent, owner, expected):
    with ExitStack() as stack:
        registry = _Locked(stack, bridge.store)
        policy = _Locked(stack, bridge.publisher.store)
        directory = bridge.service.paths.homekit_device_pairing_directory
        if not policy.snapshot.revision and owner is None:
            # This directory is normally initialized on first publication.
            os.close(open_private_directory(directory, create=True))
        used = stack.enter_context(_pairing_files(directory, owner))
        profiles, devices = set(), set()
        current = registry.snapshot.profile(scope[0])
        for profile in registry.snapshot.profiles:
            # Keep all publication policy, reset history and user import rules.
            if policy.snapshot.profile(profile.profile_id) or not _unpublished(profile, used):
                continue
            if (
                profile.included_devices
                or profile.excluded_devices
                or profile.excluded_kinds
                or profile.excluded_locations
                or profile.excluded_mappings
            ):
                continue
            entries = [r for r in registry.snapshot.entries if r.profile_id == profile.profile_id]
            if profile == current:
                devices.update(r for r in entries if not r.selected and r.device_id in absent)
            elif not profile.enabled and not any(r.selected for r in entries):
                profiles.add(profile)
                devices.update(entries)
        token = _review(
            "bridge",
            scope,
            (registry.snapshot.revision, policy.snapshot.revision),
            {r.accessory_uuid for r in profiles | devices},
            expected,
        )
        result = {
            "profiles": _counts(
                MAX_PROFILES,
                len(registry.snapshot.profiles),
                int(current is not None),
                len(profiles),
            ),
            "devices": _counts(
                MAX_RETAINED_DEVICES,
                len(registry.snapshot.entries),
                None
                if present is None
                else sum(
                    r.profile_id == scope[0] and r.device_id in present
                    for r in registry.snapshot.entries
                ),
                len(devices),
            ),
            "review": token,
            "pairing_storage_known": used is not None,
        }
        if expected:
            registry.discard(profiles=profiles, entries=devices)
        return result, registry.snapshot


def _catalog(monitor):
    binding = monitor._binding
    if binding is None or not monitor._current(binding):
        return None
    return monitor._catalog


async def _cameras(admin, scope, expected):
    bridge = admin.service._homekit_bridge
    if bridge is None or bridge._store is None:
        raise AdminProtocolError("unavailable", "Direct HomeKit camera registry is unavailable")
    async with (
        bridge._pairing_admin.lock,
        bridge._inventory_apply_lock,
        bridge._registry_lock,
        bridge._audio_lock,
        bridge._recording_lock,
    ):
        inventory = bridge._backend.inventory()
        present = None
        if inventory.complete and (inventory.profile_id, inventory.account_generation) == scope:
            present = {row.scope.camera_id for row in inventory.cameras}
        # A restarting child may still own the previous publication.
        runtime = bridge._runtime
        if (
            bridge._config_signature is None
            or bridge._config_signature[1] != bridge._registry.revision
        ):
            runtime = None
        try:
            with _pinned_owner(runtime) as owner:
                result, registry, audio, recording = await owned_thread(
                    _camera_rows, bridge, scope, present, owner, expected
                )
            if expected:
                bridge._registry = registry
                bridge._audio_settings = audio
                bridge._recording_settings = recording
            return result
        finally:
            if expected:
                bridge.notify_inventory()


async def _devices(service, area, scope, expected):
    monitor = service._device_monitor
    bridge = monitor.bridge
    async with monitor._lock, bridge._lock, bridge.publisher._lock:
        if area == "catalog":
            registry = await owned_thread(bridge.store.load)
            catalog = _catalog(monitor)
            if catalog is None:
                raise AdminProtocolError("unavailable", "Device monitoring is unavailable")
            # Enrolled children need a separate bridge review first.
            absent = catalog.absent_ids()
            candidates = absent.difference(r.device_id for r in registry.entries)
            token = _review(
                area,
                scope,
                (
                    service._owner_boot_id,
                    catalog.provider_generation,
                    catalog.mapping_revision,
                    registry.revision,
                ),
                candidates,
                expected,
            )
            result = {
                "catalog": _counts(
                    MAX_DEVICES, catalog.size, catalog.size - len(absent), len(candidates)
                ),
                "review": token,
            }
            if expected:
                catalog.reclaim_absent(candidates)
                bridge.publisher.notify()
            return result
        catalog = _catalog(monitor)
        present = None if catalog is None else {r.key for r in catalog.records(present_only=True)}
        absent = frozenset() if catalog is None else catalog.absent_ids()
        try:
            with _pinned_owner(bridge.publisher.runtime) as owner:
                result, registry = await owned_thread(
                    _bridge_rows, bridge, scope, present, absent, owner, expected
                )
        except PrivateJsonError:
            bridge._failed()
            raise
        if expected:
            bridge.registry = registry
            bridge._loaded = True
            bridge._signature = None
            bridge.publisher.notify()
        return result


async def _handle(admin, area, expected):
    service = admin.service
    async with service._session_change_lock:
        account = service._current_account_scope()
        if (
            not isinstance(account, AccountScope)
            or not service._account_authority_current()
            or not getattr(service._sessions.active_client, "is_authenticated", False)
        ):
            raise AdminProtocolError("account_changed", "Sign in to review retained identities")
        scope = account.profile_id, account.generation
        try:
            if area == "cameras":
                result = await _cameras(admin, scope, expected)
            else:
                result = await _devices(service, area, scope, expected)
        except (OSError, PrivateJsonError) as error:
            raise AdminProtocolError(
                "configuration_unavailable", "Review durable identity state"
            ) from error
        if expected:
            return {
                "status": "completed",
                "reclaimed": {
                    name: row["eligible"] for name, row in result.items() if isinstance(row, dict)
                },
            }
        return result


async def retention(admin, method, params):
    area = params.get("area")
    reclaim = method == "identity_reclaim"
    expected = params.get("review")
    if (
        not isinstance(area, str)
        or area not in _AREAS
        or set(params) != ({"area", "review", "confirm"} if reclaim else {"area"})
        or reclaim
        and (
            params["confirm"] is not True
            or not isinstance(expected, str)
            or re.fullmatch(r"[a-f0-9]{64}", expected) is None
        )
    ):
        raise AdminProtocolError("bad_params", "Review identities before confirming reclamation")
    task = asyncio.create_task(_handle(admin, area, expected))
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        with suppress(Exception):
            await settle_owned(task)
        raise
