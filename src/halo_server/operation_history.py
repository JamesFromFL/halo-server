"""Keep a bounded receipt cache without ever making old commands executable again."""

from __future__ import annotations

import sqlite3
import weakref
from dataclasses import dataclass
from uuid import UUID

from halo_server.api.admin import AdminProtocolError
from halo_server.private_json import PrivateJsonError, PrivateJsonStore


class SeenIds:
    """Exact per-session membership, spilling to a private temporary SQLite index.

    Request IDs have no timestamp or ordering. Dropping an arbitrary UUID,
    even after a long delay, would authorize a duplicate physical command.
    """

    def __init__(self, limit=1024):
        self.limit = limit
        self.recent = set()
        self.index = None

    def __contains__(self, key):
        return key in self.recent or (
            self.index is not None
            and self.index.execute("SELECT 1 FROM seen WHERE id=?", (key,)).fetchone() is not None
        )

    def add(self, key):
        if len(self.recent) >= self.limit:
            if self.index is None:
                db = sqlite3.connect("", check_same_thread=False)
                self._close = weakref.finalize(self, db.close)
                db.execute("PRAGMA cache_size=-256")
                db.execute("CREATE TABLE seen(id TEXT PRIMARY KEY) WITHOUT ROWID")
                self.index = db
            with self.index:
                self.index.executemany(
                    "INSERT OR IGNORE INTO seen VALUES (?)", ((item,) for item in self.recent)
                )
            self.recent.clear()
        self.recent.add(key)

    def update(self, keys):
        for key in keys:
            self.add(key)

    def clear(self):
        self.recent.clear()
        if self.index is not None:
            self._close()
            self.index = None


def reserve_receipt(history, retired, identifier, limit=256):
    """Retire only settled tasks. Pending work and independent outcome fences stay owned."""
    if identifier in retired:
        raise AdminProtocolError("operation_conflict", "Operation receipt expired")
    if len(history) < limit:
        return
    for key, (_, task) in history.items():
        if task.done():
            retired.add(key)
            del history[key]
            return
    raise AdminProtocolError("busy", "Too many pending operations")


@dataclass(frozen=True)
class _Page:
    revision: int = 0
    ids: tuple = ()

    def __post_init__(self):
        if (
            type(self.revision) is not int
            or not 0 <= self.revision < 2**53
            or not 0 < len(self.ids) <= 4096
        ):
            raise PrivateJsonError("Expired operation index is invalid")
        if any(not isinstance(key, str) or str(UUID(key)) != key for key in self.ids):
            raise PrivateJsonError("Expired operation identity is invalid")

    def as_dict(self):
        return {"revision": self.revision, "ids": list(self.ids)}


def _page(path, number, default):
    return PrivateJsonStore(
        path.with_name(f"{path.stem}-expired-{number}.json"),
        snapshot_type=_Page,
        decode=lambda value: _Page(value["revision"], tuple(value["ids"])),
        default=default,
        max_bytes=256 * 1024,
        label="Expired operation index",
        noun="operation identifiers",
        error_type=PrivateJsonError,
        conflict_type=PrivateJsonError,
    )


def archive_ids(path, number, keys):
    """Commit the next page before its journal pointer. An orphan is safe to replace."""
    page = _Page(ids=tuple(keys))
    store = _page(path, number, lambda: page)
    current = store.load()
    store.save(_Page(current.revision, page.ids))


def read_ids(path, number):
    def missing():
        raise PrivateJsonError("Expired operation index is missing")

    return _page(path, number, missing).load().ids
