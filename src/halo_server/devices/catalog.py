"""Account-fenced reconciliation and bounded public projections for device state.

The catalog never actuates a device. Incomplete inventory is not removal evidence;
complete inventory marks absent devices unavailable but retains their identity.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Any

from halo_server.account_scope import valid_profile_id
from halo_server.devices.models import (
    MAX_DEVICES,
    DeviceIdentity,
    DeviceObservation,
    DeviceRecord,
    valid_generation,
    valid_timestamp,
)


class CatalogError(ValueError):
    """A discovery batch was rejected without changing the catalog."""


class _ObservationView:
    """Reuse a record's normalized fields until a freshness boundary is crossed."""

    def __init__(self, record):
        self.location_key = record.identity.location_key
        self._window = None

    def fields(self, record, now, max_age, stale):
        if self._window is not None:
            start, until, age, forced, fields = self._window
            if start <= now <= until and age == max_age and forced == stale:
                return fields
        until = now + max_age
        details = {}
        for item in record.observations:
            detail = item.as_dict(now=now, max_age=max_age, stale=stale)
            details[item.name] = detail
            if detail["status"] == "current":
                until = min(until, item.observed_at + max_age)
            elif item.observed_at is not None and item.observed_at > now:
                # A clock correction can make future observations valid.
                until = now
        fields = (
            details,
            {name: value["value"] for name, value in details.items()},
            any(value["status"] == "stale" for value in details.values()),
        )
        self._window = (now, until, max_age, stale, fields)
        return fields


@dataclass(frozen=True)
class _Entry:
    record: DeviceRecord
    seen_at: float
    source: DeviceRecord
    view: _ObservationView
    present: bool = True

    def reusable(self, source):
        # Keep a separately validated copy. A forged change to an otherwise
        # frozen provider object must still pass normal validation.
        return (
            self.source is source
            and source == self.record
            and source.supported is self.record.supported
            and source.account_generation is self.record.account_generation
            and source.provider_generation is self.record.provider_generation
            and source.source_epoch is self.record.source_epoch
            and all(
                new.value is old.value and new.observed_at is old.observed_at
                for new, old in zip(source.observations, self.record.observations, strict=True)
            )
        )


def _bridge_metadata(record):
    return (
        record.identity,
        record.family,
        record.kind,
        record.model,
        record.capabilities,
        record.capability_evidence,
        record.supported,
        record.source_health == "unavailable",
    )


class DeviceCatalog:
    def __init__(self, profile_id: str, account_generation: int, provider_generation: int) -> None:
        if (
            not valid_profile_id(profile_id)
            or not valid_generation(account_generation)
            or not valid_generation(provider_generation)
        ):
            raise CatalogError("invalid device catalog scope")
        self.profile_id = profile_id
        self.account_generation = account_generation
        self.provider_generation = provider_generation
        self.revision = 0
        self.mapping_revision = 0
        self.complete = False
        self.observed_at: float | None = None
        self._entries: dict[str, _Entry] = {}

    @property
    def size(self):
        return len(self._entries)

    def apply(
        self,
        records: tuple[DeviceRecord, ...],
        *,
        complete: bool,
        revision: int,
        observed_at: float,
        source_keys: tuple[str, ...] | None = None,
    ) -> None:
        """Commit a validated cumulative inventory (or explicitly scoped inventory).

        A new catalog must be created after an account/provider generation change.
        Revision monotonicity fences queued snapshots. Optional source_keys limits
        absence reconciliation to successfully enumerated provider/location/assets.
        """
        if (
            not isinstance(records, tuple)
            or len(records) > MAX_DEVICES
            or type(complete) is not bool
            or not valid_generation(revision)
            or revision <= self.revision
            or not valid_timestamp(observed_at)
            or (self.observed_at is not None and observed_at < self.observed_at)
        ):
            raise CatalogError("invalid or obsolete device inventory")
        if source_keys is not None and (
            not isinstance(source_keys, tuple)
            or len(source_keys) > MAX_DEVICES
            or any(
                not isinstance(value, str)
                or len(value) != 64
                or any(char not in "0123456789abcdef" for char in value)
                for value in source_keys
            )
            or len(set(source_keys)) != len(source_keys)
        ):
            raise CatalogError("invalid discovery source scope")
        validated: dict[str, _Entry] = {}
        previous = {id(entry.source): (key, entry) for key, entry in self._entries.items()}
        mapping_changed = False
        for source in records:
            if not isinstance(source, DeviceRecord):
                raise CatalogError("invalid device record")
            try:
                cached = previous.get(id(source))
                if cached and cached[1].reusable(source):
                    key, old = cached
                    record, view = old.record, old.view
                    mapping_changed |= not old.present
                else:
                    identity = DeviceIdentity(**vars(source.identity))
                    observations = tuple(
                        DeviceObservation(**vars(item)) for item in source.observations
                    )
                    record = replace(source, identity=identity, observations=observations)
                    key, view = record.key, _ObservationView(record)
                    old = self._entries.get(key)
                    mapping_changed |= old is not None and (
                        not old.present or _bridge_metadata(old.record) != _bridge_metadata(record)
                    )
            except (TypeError, ValueError, AttributeError) as exc:
                raise CatalogError("invalid device record") from exc
            if (
                record.identity.profile_id != self.profile_id
                or record.account_generation != self.account_generation
                or record.provider_generation != self.provider_generation
            ):
                raise CatalogError("device inventory scope changed")
            if key in validated:
                raise CatalogError("duplicate device identity")
            if source_keys is not None and record.identity.source_key not in source_keys:
                raise CatalogError("device outside discovery source scope")
            validated[key] = _Entry(record, observed_at, source, view)
        # A complete enumeration still proves absence at capacity. Keep retained
        # identities for owner review and admit overflow on a later inventory.
        additions = validated.keys() - self._entries.keys()
        remaining = MAX_DEVICES - len(self._entries)
        deferred = len(additions) > remaining
        if deferred:
            if not complete:
                raise CatalogError("device catalog capacity reached")
            for key in sorted(additions)[remaining:]:
                del validated[key]
        mapping_changed |= bool(additions) and remaining > 0
        entries = dict(self._entries)
        if complete:
            for key, entry in entries.items():
                if key not in validated and (
                    source_keys is None or entry.record.identity.source_key in source_keys
                ):
                    mapping_changed |= entry.present
                    entries[key] = replace(entry, present=False)
        entries.update(validated)
        self._entries = entries
        if mapping_changed:
            self.mapping_revision += 1
        self.revision = revision
        self.complete = complete and source_keys is None and not deferred
        self.observed_at = observed_at

    def contains(self, device_id: str) -> bool:
        return device_id in self._entries

    def absent_ids(self) -> frozenset[str]:
        """Absence requires explicit reconciliation. Stale or offline is insufficient."""
        return frozenset(key for key, entry in self._entries.items() if not entry.present)

    def reclaim_absent(self, keys: frozenset[str]) -> None:
        if not keys <= self.absent_ids():
            raise CatalogError("device catalog changed")
        for key in keys:
            del self._entries[key]
        # Keep the upstream revision unchanged so the next batch remains admissible.

    def source_epoch(self, device_id: str) -> int | None:
        """Connection identity for pending notifications, never a freshness receipt."""
        entry = self._entries.get(device_id)
        return entry.record.source_epoch if entry and entry.present else None

    def bridge_row(self, key, *, now, max_age, fields):
        """Project one selected accessory without materializing the owner inventory."""
        if not valid_timestamp(now) or not valid_timestamp(max_age) or max_age == 0:
            raise CatalogError("invalid catalog freshness clock")
        entry = self._entries.get(key)
        if entry is None or not entry.present:
            return {}
        record = entry.record
        health = record.source_health if 0 <= now - entry.seen_at <= max_age else "stale"
        details = {}
        if health == "online":
            values, _, _ = entry.view.fields(record, now, max_age, False)
            details = {name: values[name].copy() for name in fields if name in values}
        return {
            "id": key,
            "name": record.name,
            "kind": record.kind,
            "model": record.model,
            "location_id": entry.view.location_key,
            "source_health": health,
            "observation_details": details,
        }

    def records(self, *, present_only: bool = False) -> tuple[DeviceRecord, ...]:
        """Validated identity metadata for durable enrollment, never live state.

        Retained missing records are intentional: temporary absence cannot erase
        a paired accessory. Consumers must use snapshot() for current observations.
        """
        return tuple(
            entry.record
            for _, entry in sorted(self._entries.items())
            if not present_only or entry.present
        )

    def snapshot(
        self, *, now: float, max_age: float = 300.0, offset: int = 0, limit: int | None = None
    ) -> dict[str, Any]:
        if not valid_timestamp(now) or not valid_timestamp(max_age) or max_age == 0:
            raise CatalogError("invalid catalog freshness clock")
        if not valid_generation(offset, zero=True) or (
            limit is not None and not valid_generation(limit, zero=True)
        ):
            raise CatalogError("invalid catalog page")
        rows = []
        keys = sorted(self._entries)
        for key in keys[offset : None if limit is None else offset + limit]:
            entry = self._entries[key]
            record = entry.record
            expired = now < entry.seen_at or now - entry.seen_at > max_age
            stale = (
                not entry.present
                or expired
                or record.source_health
                in {
                    "offline",
                    "stale",
                    "unavailable",
                }
            )
            details, observed, stale_field = entry.view.fields(record, now, max_age, stale)
            stale = stale or stale_field
            available = None
            if not entry.present or record.source_health in {"offline", "unavailable"}:
                available = False
            elif not stale and record.source_health == "online":
                available = True
            reason = record.unavailable_reason
            if not entry.present:
                reason = "not_in_latest_inventory"
            elif expired:
                reason = "observation_expired"
            rows.append(
                {
                    "id": key,
                    "name": record.name,
                    "provider": record.identity.provider,
                    "family": record.family,
                    "kind": record.kind,
                    "model": record.model,
                    "location_id": entry.view.location_key,
                    "location_name": record.location_name,
                    "capabilities": list(record.capabilities),
                    "capability_evidence": list(record.capability_evidence),
                    "observed": observed.copy(),
                    "observation_details": {name: value.copy() for name, value in details.items()},
                    "available": available,
                    "stale": stale,
                    "observed_at": entry.seen_at,
                    "source_health": "unavailable"
                    if not entry.present
                    else ("stale" if expired else record.source_health),
                    "unavailable_reason": reason,
                    "supported": record.supported,
                    "unsupported_reason": record.unsupported_reason,
                }
            )
        return {
            "revision": self.revision,
            "complete": self.complete,
            "observed_at": self.observed_at,
            "devices": rows,
        }
