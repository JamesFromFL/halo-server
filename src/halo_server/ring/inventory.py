"""Ring 0.9.14 device inventory adapter.

Validate raw families before the SDK collapses them, preserve surviving wrappers
and publish the new collection and its unique API-ID index in a single handoff.
"""

from __future__ import annotations

import copy

from halo_server.sdk_contracts import RING_VERSION


def _unique(devices, identifier):
    """Unindexed integration clients must also reject ambiguous owners."""
    match = None
    for device in devices:
        value = getattr(device, "id", None)
        if type(value) in {int, str} and str(value).strip() == identifier:
            if match is not None:
                return None
            match = device
    return match


def unique_device(client, identifier: str):
    lookup = getattr(client, "unique_device", None)
    if callable(lookup):
        return lookup(identifier)
    return _unique(client.all_devices, identifier)


def indexed_device(ring, identifier: str):
    """Use the index published with this exact RingDevices generation."""
    from ring_doorbell.exceptions import RingError
    from ring_doorbell.ring import RingDevices

    publication = ring.devices()
    if not isinstance(publication, RingDevices):
        return _unique(publication.all_devices, identifier)
    try:
        device = publication.get_device(int(identifier))
    except (RingError, ValueError):
        return None
    if str(device.id) != identifier or ring.devices() is not publication:
        return None
    return device


def _same_device_identity(previous: dict | None, current: dict) -> bool:
    """Preserve wrappers only with unchanged family-local replacement evidence."""
    return previous is not None and all(
        previous.get(key) == current.get(key) for key in ("kind", "location_id", "device_id")
    )


_CAMERA_FAMILIES = frozenset({"stickup_cams", "doorbots", "authorized_doorbots"})
_SDK_FAMILIES = _CAMERA_FAMILIES | {"chimes", "other"}


def _index_device_inventory(rows: object, previous: dict) -> dict:
    """Validate raw lists before the SDK can silently collapse duplicate IDs."""
    if (
        not isinstance(rows, dict)
        or not rows.keys() & (_SDK_FAMILIES | {"base_stations", "beams_bridges"})
        or any(previous.get(family) and family not in rows for family in _CAMERA_FAMILIES)
    ):
        raise ValueError("Invalid Ring device inventory")
    seen: set[int] = set()
    inventory = {}
    for family, entries in rows.items():
        if not isinstance(family, str) or not isinstance(entries, list):
            raise ValueError("Invalid Ring device inventory")
        indexed = {}
        for row in entries:
            device_id = row.get("id") if isinstance(row, dict) else None
            if type(device_id) not in (int, str) or not device_id or device_id in indexed:
                raise ValueError("Invalid or ambiguous Ring device inventory")
            if family in _SDK_FAMILIES:
                if (
                    type(device_id) is not int
                    or device_id <= 0
                    or device_id in seen
                    or not isinstance(row.get("description"), str)
                    or not isinstance(row.get("kind"), str)
                    or not row["kind"]
                ):
                    raise ValueError("Invalid or ambiguous Ring device inventory")
                seen.add(device_id)
            indexed[device_id] = row
        inventory[family] = indexed
    return inventory


async def update_inventory(ring, *, check_current, clock) -> float:
    """Stage only the device GET. Push and group discovery have separate owners.

    SDK 0.9.14 indexes before validation and never rebuilds RingDevices.
    Its aggregate updater also waits on unrelated dings and group queries.
    """
    from importlib.metadata import version

    from ring_doorbell.const import DEVICES_ENDPOINT
    from ring_doorbell.ring import Ring

    from halo_server.ring.devices import inventory_model

    if not isinstance(ring, Ring):
        # Test/custom clients implementing the public update interface.
        await ring.async_update_data()
        return clock()
    if version("ring-doorbell") != RING_VERSION:
        raise RuntimeError("Ring inventory adapter requires ring-doorbell 0.9.14")
    previous_session = ring.session
    previous_refresh = ring.session_refresh_time
    staged = copy.copy(ring)
    staged._devices = None
    if staged.session is None:
        await staged.async_create_session()
        check_current()
    response = await staged._async_query(DEVICES_ENDPOINT)
    received_at = clock()
    check_current()
    staged.devices_data = _index_device_inventory(response.json(), ring.devices_data)
    refreshed = staged.devices()
    # Surviving wrappers retain their identity. Cache only the model on this
    # publication, before replacing wrappers or rebinding their SDK owner.
    refreshed._halo_models = {
        (device.family, str(device.id), device.kind): inventory_model(device)
        for device in refreshed.all_devices
        if device.family in _CAMERA_FAMILIES
    }
    previous = ring.devices()
    old_rows = ring.devices_data
    for family in refreshed:
        old_devices = {device.id: device for device in previous[family]}
        for index, device in enumerate(refreshed[family]):
            old = old_devices.get(device.id)
            old_row = old_rows.get(family, {}).get(device.id)
            row = staged.devices_data[family][device.id]
            if old is not None and _same_device_identity(old_row, row):
                refreshed[family][index] = old
            else:
                device._ring = ring
    # SDK lookup and family lists must agree, including shared doorbells.
    indexed = {}
    for family in refreshed:
        for device in refreshed[family]:
            if device.id in indexed:
                raise ValueError("Invalid or ambiguous Ring device inventory")
            indexed[device.id] = device
    refreshed._all_devices = indexed
    # No awaits after this point: publish only the fully successful refresh.
    check_current()
    ring.devices_data = staged.devices_data
    # A push renewal can complete during any of the inventory awaits.
    # Publishing a detached pre-renewal session would undo that refresh.
    if ring.session is previous_session and ring.session_refresh_time == previous_refresh:
        ring.session = staged.session
        ring.session_refresh_time = staged.session_refresh_time
    ring._devices = refreshed
    return received_at
