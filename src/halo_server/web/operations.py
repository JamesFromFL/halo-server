"""Bounded, owned mutations; uncertain requests are recorded and never replayed."""

from __future__ import annotations

import asyncio
import hashlib
import json
from dataclasses import dataclass, replace
from uuid import UUID

from halo_server.api.admin import SIREN_STOP_RESERVE, is_siren_stop
from halo_server.operation_history import SeenIds, archive_ids, read_ids
from halo_server.owner_client import AdminClientError
from halo_server.private_json import PrivateJsonError, PrivateJsonStore
from halo_server.web.errors import WebError
from halo_server.web.settings import web_directory

MAX_OPERATIONS = 4096
RECENT_RECEIPTS = 64
MAX_RESULT_BYTES = 16384


def operation_id(value):
    try:
        if not isinstance(value, str) or str(UUID(value)) != value:
            raise ValueError
    except (ValueError, TypeError, AttributeError):
        raise WebError("bad_request", "Operation ID must be a canonical UUID") from None
    return value


class JournalError(PrivateJsonError):
    pass


@dataclass(frozen=True)
class Journal:
    version: int = 1
    revision: int = 0
    entries: tuple = ()
    expired_pages: int = 0

    def __post_init__(self):
        if type(self.version) is not int or self.version != 1:
            raise JournalError("Web operation journal version is invalid")
        if type(self.revision) is not int or not 0 <= self.revision < 2**53:
            raise JournalError("Web operation journal revision is invalid")
        if type(self.expired_pages) is not int or not 0 <= self.expired_pages <= self.revision + 1:
            raise JournalError("Web operation archive is invalid")
        if not isinstance(self.entries, tuple) or len(self.entries) > MAX_OPERATIONS:
            raise JournalError("Web operation journal capacity is invalid")
        seen = set()
        for row in self.entries:
            if not isinstance(row, dict) or set(row) != {
                "operation_id",
                "kind",
                "digest",
                "status",
                "result",
                "code",
                "possibly_sent",
            }:
                raise JournalError("Web operation journal entry is invalid")
            try:
                identity = operation_id(row["operation_id"])
            except WebError as error:
                raise JournalError("Web operation identity is invalid") from error
            if (
                identity in seen
                or not isinstance(row["kind"], str)
                or row["kind"]
                not in {"selection", "reset", "control", "warm", "configuration", "ring_logout"}
                or not isinstance(row["digest"], str)
                or len(row["digest"]) != 64
                or row["status"] not in {"pending", "completed", "rejected", "unknown"}
                or type(row["possibly_sent"]) is not bool
                or row["code"] is not None
                and not isinstance(row["code"], str)
                or len(json.dumps(row["result"]).encode()) > MAX_RESULT_BYTES
            ):
                raise JournalError("Web operation journal entry is invalid")
            seen.add(identity)

    def as_dict(self):
        return {
            "version": self.version,
            "revision": self.revision,
            "entries": list(self.entries),
        } | ({"expired_pages": self.expired_pages} if self.expired_pages else {})


class JournalStore(PrivateJsonStore[Journal]):
    def slots(self, journal):
        # One more pending receipt and its maximum result must fit. Normal
        # completed pages roll over well before reaching the byte ceiling.
        if len(journal.entries) < 128:
            return MAX_OPERATIONS
        used = len(
            json.dumps(journal.as_dict(), ensure_ascii=False, separators=(",", ":")).encode()
        )
        return max(0, (self._max_bytes - used - 128) // (MAX_RESULT_BYTES + 1024))

    def __init__(self, paths, *, stops=False):
        super().__init__(
            web_directory(paths) / ("siren-stops.json" if stops else "operations.json"),
            snapshot_type=Journal,
            decode=lambda value: Journal(**(value | {"entries": tuple(value["entries"])})),
            default=Journal,
            max_bytes=4 * 1024 * 1024,
            label="Web operation journal",
            noun="web operations",
            error_type=JournalError,
            conflict_type=JournalError,
        )


class RpcPool:
    def __init__(self, maximum=4):
        self.semaphore = asyncio.Semaphore(maximum - 1)
        self.state_semaphore = asyncio.Semaphore(1)
        self.waiting = 0

    async def call(self, function, *args, **kwargs):
        if self.waiting >= 8:
            raise WebError("busy", "Daemon administration is busy", status=429)
        self.waiting += 1
        try:
            try:
                await asyncio.wait_for(self.semaphore.acquire(), timeout=5)
            except TimeoutError:
                raise WebError("busy", "Daemon administration is busy", status=429) from None
        finally:
            self.waiting -= 1
        try:
            return await function(*args, **kwargs)
        finally:
            self.semaphore.release()

    async def state(self, function):
        async with self.state_semaphore:
            return await function()


class Operations:
    def __init__(self, paths):
        self.store = JournalStore(paths)
        # Even a byte-full legacy journal must leave room for durable Stop receipts.
        # Both stores share the operation ID namespace, including across restarts.
        self.stop_store = JournalStore(paths, stops=True)
        self.failed_stores = set()
        self.byte_capacity = {}
        self.stop_ids = set()
        self.stopping_sirens = set()
        self.siren_starts = {}
        self.rows = {}
        self.expired = SeenIds()
        self.tasks = {}
        self.workers = set()
        self.lock = asyncio.Lock()
        self.keypad_lock = asyncio.Lock()
        self.accepting = True

    async def start(self):
        def reconcile(current):
            return replace(
                current,
                entries=tuple(
                    row | {"status": "unknown", "code": "interrupted", "possibly_sent": True}
                    if row["status"] == "pending"
                    else row
                    for row in current.entries
                ),
            )

        journal = await self._persist(self.store, reconcile)
        stops = await self._persist(self.stop_store, reconcile)
        self.rows = {row["operation_id"]: row for row in journal.entries}
        self.stop_ids = {row["operation_id"] for row in stops.entries}
        if self.stop_ids.intersection(self.rows):
            raise JournalError("Conflicting web operation receipts")
        self.rows.update((row["operation_id"], row) for row in stops.entries)
        for store, snapshot in ((self.store, journal), (self.stop_store, stops)):
            for number in range(1, snapshot.expired_pages + 1):
                keys = await asyncio.to_thread(read_ids, store.path, number)
                self.expired.update(keys)
        if any(key in self.expired for key in self.rows):
            raise JournalError("Conflicting web operation archive")

    async def _persist(self, store, update):
        def commit():
            archived = []

            def compact(current):
                # Compact the old page before inserting, so even the final free
                # slot cannot evict its own result or fail validation on append.
                completed = [
                    row["operation_id"]
                    for row in current.entries
                    if row["status"] in {"completed", "rejected"} and not row["possibly_sent"]
                ]
                count = 0
                if len(completed) >= 2 * RECENT_RECEIPTS:
                    count = len(completed) - RECENT_RECEIPTS
                if len(current.entries) >= MAX_OPERATIONS:
                    count = max(count, 1)
                if store.slots(current) <= 1:
                    count = len(completed)
                if count and completed:
                    archived.extend(completed[:count])
                    page = current.expired_pages + 1
                    archive_ids(store.path, page, archived)
                    keys = set(archived)
                    current = replace(
                        current,
                        expired_pages=page,
                        entries=tuple(
                            row for row in current.entries if row["operation_id"] not in keys
                        ),
                    )
                return update(current)

            saved = store.update(compact)
            return saved, archived, store.slots(saved)

        task = asyncio.create_task(asyncio.to_thread(commit))
        self.workers.add(task)

        def finished(done):
            self.workers.discard(done)
            if not done.cancelled():
                done.exception()

        task.add_done_callback(finished)
        saved, archived, available = await asyncio.shield(task)
        self.byte_capacity[store] = available
        for identifier in archived:
            self.expired.add(identifier)
            self.rows.pop(identifier, None)
            self.stop_ids.discard(identifier)
        return saved

    def availability(self):
        def reason(store, stop):
            if not self.accepting:
                return "draining"
            if store in self.failed_stores:
                return "journal_unavailable"
            if self._remaining(stop) == 0:
                return "capacity"
            return None

        blocked = reason(self.store, False)
        return {
            "accepting_operations": blocked is None,
            "write_blocked_reason": blocked,
            "operation_capacity": self._remaining(False),
            "siren_stop_available": reason(self.stop_store, True) is None,
        }

    def _remaining(self, stop):
        # Only pending and uncertain receipts cannot be retired.
        return min(
            self.byte_capacity.get(self.stop_store if stop else self.store, MAX_OPERATIONS),
            max(
                0,
                MAX_OPERATIONS
                - sum(
                    (row["status"] in {"pending", "unknown"} or row["possibly_sent"])
                    and (key in self.stop_ids) == stop
                    for key, row in self.rows.items()
                ),
            ),
        )

    @property
    def pending(self):
        return sum(not task.done() for task in self.tasks.values())

    def siren_start_current(self, identifier):
        return identifier in self.siren_starts.values()

    async def _save(self, row):
        def save(current):
            rows = {item["operation_id"]: item for item in current.entries}
            rows[row["operation_id"]] = row
            return replace(current, entries=tuple(rows.values()))

        store = self.stop_store if row["operation_id"] in self.stop_ids else self.store
        await self._persist(store, save)
        self.rows[row["operation_id"]] = row

    def get(self, identifier):
        row = self.rows.get(operation_id(identifier))
        if row is None and identifier in self.expired:
            raise WebError("operation_conflict", "Operation receipt expired", status=409)
        if row is None:
            raise WebError("not_found", "Operation was not found", status=404)
        return {key: value for key, value in row.items() if key not in {"kind", "digest"}}

    async def run(self, identifier, kind, parameters, function, *, resume=False, keypad_lock=False):
        # This opt-in is internal to the local keypad-lock route. Locking must
        # not wait for a pending dimmer whose admission it is intended to revoke.
        if (
            type(keypad_lock) is not bool
            or keypad_lock
            and (
                kind != "configuration"
                or not isinstance(parameters, dict)
                or parameters.get("target") != "keypad_lock"
            )
        ):
            raise WebError("bad_request", "Invalid local keypad lock operation")
        identifier = operation_id(identifier)
        digest = hashlib.sha256(
            json.dumps(parameters, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
        if identifier in self.expired:
            raise WebError("operation_conflict", "Operation receipt expired", status=409)
        existing = self.rows.get(identifier)
        if existing is not None:
            if (existing["kind"], existing["digest"]) != (kind, digest):
                raise WebError(
                    "operation_conflict", "Operation ID was used for another request", status=409
                )
            task = self.tasks.get(identifier)
            if task is not None and not task.done():
                return await asyncio.shield(task)
            if not (resume and kind == "reset" and existing["status"] in {"pending", "unknown"}):
                return self.get(identifier)
        if not self.accepting:
            raise WebError("service_stopping", "Web mutations are draining", status=503)
        siren = kind == "control" and parameters.get("control") == "siren"
        stop = kind == "control" and is_siren_stop(parameters)
        store = self.stop_store if stop else self.store
        if store in self.failed_stores:
            raise WebError("journal_unavailable", "Operation journal is unavailable", status=503)
        start = siren and parameters.get("enabled") is True
        if siren:
            target = tuple(
                parameters.get(key)
                for key in ("profile_id", "account_generation", "camera_id", "device_generation")
            )
            if target in self.stopping_sirens:
                raise WebError("busy", "Siren Stop is pending for this camera", status=429)
        if existing is None and not self._remaining(stop):
            raise WebError("capacity", "Operation history is full; use local recovery", status=429)
        if stop:
            if len(self.stopping_sirens) >= SIREN_STOP_RESERVE:
                raise WebError("busy", "Siren Stop requests are at capacity", status=429)
            self.stop_ids.add(identifier)
            self.stopping_sirens.add(target)
            # Invalidate the same camera's On even if it is still persisting
            # its intent or waiting for an ordinary RPC slot.
            self.siren_starts.pop(target, None)
        else:
            lane = self.keypad_lock if keypad_lock else self.lock
            if lane.locked():
                raise WebError("busy", "Another owner operation is pending", status=429)
            await lane.acquire()
            if start:
                self.siren_starts[target] = identifier
        row = {
            "operation_id": identifier,
            "kind": kind,
            "digest": digest,
            "status": "pending",
            "result": None,
            "code": None,
            "possibly_sent": False,
        }
        # Publish ownership before the first await so concurrent identical requests join it.
        self.rows[identifier] = row

        async def apply():
            try:
                await self._save(row)
            except Exception:
                self.failed_stores.add(store)
                self.rows[identifier] = row | {"status": "rejected", "code": "journal_unavailable"}
                return self.get(identifier)
            try:
                if start and self.siren_starts.get(target) != identifier:
                    raise WebError("control_superseded", "Siren start superseded by Stop")
                result = await function()
                if len(json.dumps(result).encode()) > MAX_RESULT_BYTES:
                    raise WebError(
                        "response_too_large",
                        "Operation outcome requires a refresh",
                        possibly_sent=True,
                    )
                status = (
                    "unknown"
                    if isinstance(result, dict) and result.get("status") in {"unknown", "uncertain"}
                    else "completed"
                )
                if isinstance(result, dict) and result.get("status") == "pending":
                    status = "pending"
                if isinstance(result, dict) and result.get("status") in {"rejected", "busy"}:
                    status = "rejected"
                completed = row | {
                    "status": status,
                    "result": result,
                    "possibly_sent": status == "unknown",
                    "code": result.get("code") if isinstance(result, dict) else None,
                }
            except (AdminClientError, WebError) as error:
                certain = error.code in {
                    "bad_params",
                    "bad_request",
                    "configuration_conflict",
                    "account_changed",
                    "homekit_disabled",
                    "capability_unsupported",
                    "unsupported",
                    "managed_mode_unsupported",
                    "busy",
                    "capacity",
                    "operation_conflict",
                    "control_superseded",
                    "recent_auth_required",
                }
                completed = row | {
                    "status": "rejected" if certain else "unknown",
                    "code": error.code,
                    "possibly_sent": not certain,
                }
            except Exception:
                completed = row | {
                    "status": "unknown",
                    "code": "unavailable",
                    "possibly_sent": True,
                }
            try:
                await self._save(completed)
            except Exception:
                self.rows[identifier] = row | {
                    "status": "unknown",
                    "code": "journal_unavailable",
                    "possibly_sent": True,
                }
                self.failed_stores.add(store)
            return self.get(identifier)

        async def owned():
            try:
                return await apply()
            finally:
                if stop:
                    self.stopping_sirens.remove(target)
                else:
                    if start:
                        self.siren_starts.pop(target, None)
                    lane.release()

        task = asyncio.create_task(owned(), name="web-owned-mutation")
        self.tasks[identifier] = task

        def finished(done):
            if self.tasks.get(identifier) is done:
                self.tasks.pop(identifier)
            if not done.cancelled():
                done.exception()

        task.add_done_callback(finished)
        return await asyncio.shield(task)

    async def close(self):
        self.accepting = False
        pending = [task for task in self.tasks.values() if not task.done()]
        if pending:
            # A timed-out health drainer does not own cancellation of mutations.
            await asyncio.wait(pending)
        if self.workers:
            await asyncio.wait(tuple(self.workers))
