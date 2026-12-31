"""Temporary exact membership for closed primitive key domains."""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any

from fpstreams.engine.runtime.ownership.query import QueryRuntime
from fpstreams.errors import BufferLimitError


def encode_key(value: Any) -> bytes:
    """Encode supported scalar keys with Python bool/integer equality semantics."""
    if value is None:
        return b"n"
    if type(value) is bool or type(value) is int:
        return b"i" + str(int(value)).encode("ascii")
    if type(value) is str:
        return b"s" + value.encode("utf-8", "surrogatepass")
    if type(value) is bytes:
        return b"b" + value
    raise TypeError(f"unsupported exact external key type: {type(value).__name__}")


EXACT_MEMBERSHIP_CACHE_BYTES = 16 * 1024


class ExactDiskSet:
    """Query-owned SQLite membership for supported primitive equality keys."""

    __slots__ = (
        "_cache_owned",
        "_connection",
        "_count",
        "_file_lease",
        "_page_size",
        "_path",
        "_pending_bytes",
        "_quota_reserved",
        "_runtime",
    )

    def __init__(self, runtime: QueryRuntime, *, cache_reserved: bool = False) -> None:
        self._runtime = runtime
        self._count = 0
        self._pending_bytes = 0
        self._quota_reserved = False
        self._cache_owned = False
        directory = runtime.spills.create_directory()
        path = runtime.spills.register(Path(directory) / "keys.sqlite3")
        self._path = path
        self._file_lease = runtime.files.reserve_external()
        self._connection = sqlite3.connect(path)
        runtime.resources.own(self, lambda disk_set: disk_set._close())
        try:
            memory = runtime.memory
            if not cache_reserved:
                memory.refresh()
                if not memory.reserve(EXACT_MEMBERSHIP_CACHE_BYTES):
                    raise BufferLimitError(
                        "exact membership requires 16 KiB of query memory; "
                        f"available={memory.available_bytes}"
                    )
                self._cache_owned = True
                memory.account(EXACT_MEMBERSHIP_CACHE_BYTES, reclaimable=True)
            self._connection.execute("PRAGMA cache_size=-16")
            self._connection.execute("PRAGMA journal_mode=OFF")
            self._connection.execute("PRAGMA synchronous=OFF")
            page_size = self._connection.execute("PRAGMA page_size").fetchone()[0]
            spill_limit = runtime.limits.max_spill_bytes
            if spill_limit is not None:
                remaining = spill_limit - runtime.metrics.retained_spill_bytes
                self._connection.execute(f"PRAGMA max_page_count={max(1, remaining // page_size)}")
            self._page_size = page_size
            initial_growth = 2 * page_size
            runtime.spills.reserve_growth(initial_growth)
            self._pending_bytes += initial_growth
            self._connection.execute(
                "CREATE TABLE keys (key BLOB PRIMARY KEY NOT NULL) WITHOUT ROWID"
            )
            self._pending_bytes = 0
            runtime.spills.settle_growth(path, initial_growth)
            self._connection.execute("BEGIN")
        except BaseException as error:
            runtime.resources.release(self, active_error=error)
            raise

    def add(self, value: Any) -> bool:
        """Insert one key and report whether this value is its first representative."""
        return self.add_encoded(encode_key(value))

    def add_encoded(self, key: bytes) -> bool:
        """Insert a previously encoded key without repeating selector work."""
        if self._connection.execute("SELECT 1 FROM keys WHERE key = ?", (key,)).fetchone():
            return False
        if not self._quota_reserved:
            growth = len(key) + 2 * self._page_size
            spills = self._runtime.spills
            available = spills.available_growth_bytes()
            if available is not None and growth > available and self._pending_bytes:
                self._commit()
                available = spills.available_growth_bytes()
            if available is not None and growth > available:
                # The transaction owns all remaining headroom; the page cap enforces
                # it while SQLite can still insert into pages it already allocated.
                pages = self._connection.execute("PRAGMA page_count").fetchone()[0]
                self._connection.execute(
                    f"PRAGMA max_page_count={pages + available // self._page_size}"
                )
                growth = available
                self._quota_reserved = True
            spills.reserve_growth(growth)
            self._pending_bytes += growth
        try:
            cursor = self._connection.execute("INSERT OR IGNORE INTO keys(key) VALUES (?)", (key,))
        except sqlite3.OperationalError as error:
            if "full" not in str(error).lower():
                raise
            from fpstreams.errors import BufferLimitError

            raise BufferLimitError(
                f"exact membership exceeded max_spill_bytes={self._runtime.limits.max_spill_bytes}"
            ) from error
        self._count += 1
        if self._count == 256:
            self._commit()
        return cursor.rowcount == 1

    def _commit(self) -> None:
        self._connection.commit()
        pending, self._pending_bytes = self._pending_bytes, 0
        self._runtime.spills.settle_growth(self._path, pending)
        spill_limit = self._runtime.limits.max_spill_bytes
        if spill_limit is not None:
            pages = self._connection.execute("PRAGMA page_count").fetchone()[0]
            remaining = self._runtime.spills.available_growth_bytes()
            assert remaining is not None
            self._connection.execute(
                f"PRAGMA max_page_count={pages + remaining // self._page_size}"
            )
        self._connection.execute("BEGIN")
        self._count = 0
        self._quota_reserved = False

    def close(self) -> None:
        """Release this query-owned connection."""
        self._runtime.resources.release(self)

    def _close(self) -> None:
        try:
            self._connection.close()
        finally:
            self._file_lease.close()
            try:
                if self._pending_bytes or self._quota_reserved:
                    pending, self._pending_bytes = self._pending_bytes, 0
                    self._runtime.spills.settle_growth(self._path, pending)
            finally:
                if self._cache_owned:
                    self._runtime.memory.release(EXACT_MEMBERSHIP_CACHE_BYTES, reclaimable=True)
                    self._runtime.memory.return_reservation(EXACT_MEMBERSHIP_CACHE_BYTES)
                    self._cache_owned = False
