"""Describe lazily opened Arrow batches without importing optional PyArrow while planning."""

from __future__ import annotations

import os
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import Any, Literal, TypeAlias, cast

from fpstreams.engine.runtime.memory import current_query_memory
from fpstreams.engine.runtime.ownership.iterators import close_iterator
from fpstreams.errors import BufferLimitError

RangePredicate: TypeAlias = tuple[str, Literal["<", "<=", ">", ">="], int]


@dataclass(frozen=True, slots=True)
class ArrowScanRequest:
    """Carry optional source-level projection and exact comparison scan hints."""

    columns: tuple[str, ...] | None = None
    equality: tuple[str, object] | None = None
    first_only: bool = False
    range_predicate: RangePredicate | None = None
    projection_check: Callable[[], bool] | None = None


@dataclass(frozen=True, slots=True)
class ArrowBatchSource:
    """Record a batch opener, source kind, sizing/schema hints, and replay metadata."""

    opener: Callable[[], Iterator[Any]]
    kind: Literal["table", "record_batch", "reader", "csv", "parquet", "dataframe", "polars"]
    batch_size: int
    schema_hint: Any | None = None
    reiterable: bool = True
    projection_opener: Callable[[tuple[str, ...]], Iterator[Any]] | None = None
    request_opener: Callable[[ArrowScanRequest], Iterator[Any]] | None = None
    materialized_data: Any | None = None
    columnar_opener: Callable[[], Any] | None = None
    count_opener: Callable[[], int | None] | None = None
    byte_size_opener: Callable[[], int | None] | None = None
    # Set only when opening batches cannot invoke caller-defined Python callbacks.
    projection_safe: bool = False
    # Local file retained by path-backed scans, so a text export onto the
    # same file can publish atomically instead of truncating its source.
    source_path: str | os.PathLike[str] | None = None
    schema_opener: Callable[[], Any | None] | None = None

    def resolve_schema(self) -> Any | None:
        """Return retained schema facts or read source metadata without opening batches."""
        if self.schema_hint is not None:
            return self.schema_hint
        if self.schema_opener is not None:
            return self.schema_opener()
        return None

    def open_batches(
        self,
        *,
        columns: tuple[str, ...] | None = None,
        equality: tuple[str, object] | None = None,
        first_only: bool = False,
        range_predicate: RangePredicate | None = None,
        projection_check: Callable[[], bool] | None = None,
    ) -> Iterator[Any]:
        """Open batches, passing only explicitly supported source-level scan hints."""
        if self.request_opener is not None and (
            columns is not None or equality is not None or first_only or range_predicate is not None
        ):
            opened = self.request_opener(
                ArrowScanRequest(
                    columns=columns,
                    equality=equality,
                    first_only=first_only,
                    range_predicate=range_predicate,
                    projection_check=projection_check,
                )
            )
        elif columns is not None and self.projection_opener is not None:
            opened = self.projection_opener(columns)
        else:
            opened = self.opener()

        memory = current_query_memory()
        if memory is None:
            return opened

        def batches() -> Iterator[Any]:
            """Hold one reader-owned parent reservation across its zero-copy slices."""
            try:
                for batch in opened:
                    owned = self.kind not in {"table", "record_batch"}
                    nbytes = int(batch.nbytes) if owned else 0
                    if nbytes and not memory.reserve(nbytes):
                        raise BufferLimitError(
                            "Arrow parent batch exceeds the remaining query memory budget"
                        )
                    if nbytes:
                        memory.account(nbytes)
                    try:
                        if not batch.num_rows:
                            yield batch
                            continue
                        row_bytes = max(1, batch.nbytes // batch.num_rows)
                        rows_per_batch = min(
                            batch.num_rows,
                            max(
                                1,
                                memory.available_bytes // max(1, row_bytes * 2),
                            ),
                        )
                        for offset in range(0, batch.num_rows, rows_per_batch):
                            yield batch.slice(offset, rows_per_batch)
                    finally:
                        if nbytes:
                            del batch
                            memory.release(nbytes)
                            memory.return_reservation(nbytes)
            finally:
                close_iterator(opened)

        return batches()


def batch_to_rows(batch: Any) -> list[dict[str, Any]]:
    """Materialize an Arrow batch as independent Python row dictionaries."""
    return cast(list[dict[str, Any]], batch.to_pylist())
