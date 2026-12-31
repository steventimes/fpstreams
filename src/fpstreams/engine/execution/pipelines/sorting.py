"""Sort synchronous streams with adaptive query-owned spill runs."""

from __future__ import annotations

import heapq
from collections.abc import Generator, Iterable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, SupportsIndex, cast

from fpstreams.data.storage import SpillGeneration, SpillRun, SpillStore
from fpstreams.data.storage.codec import _CodecSerializationError
from fpstreams.engine.planning.model.sync import SortOp
from fpstreams.engine.runtime.memory import estimate_sort_record
from fpstreams.engine.runtime.ownership.iterators import close_iterator
from fpstreams.engine.runtime.ownership.query import QueryRuntime
from fpstreams.errors import BufferLimitError

_SORT_RESERVATION_CHUNK = 1024 * 1024
_NATIVE_SORT_MIN_ROWS = 32_768
_NATIVE_SORT_WORKSPACE_PER_ROW = 64
_NATIVE_SORT_FIXED_WORKSPACE = 4 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class SortRecord:
    """One cached key and stable encounter position for an external sort run."""

    key: object
    position: int
    value: object

    def __reduce_ex__(self, _protocol: SupportsIndex) -> tuple[object, tuple[object, ...]]:
        return type(self), (self.key, self.position, self.value)


def sort_records(records: list[SortRecord], *, reverse: bool) -> list[SortRecord]:
    """Sort one cached run in place using stable Timsort."""
    records.sort(key=lambda record: cast(Any, record.key), reverse=reverse)
    return records


def _sorted_retained(values: list[Any] | tuple[Any, ...], *, reverse: bool) -> Iterator[Any]:
    """Keep comparison failures inside the canonical generator exception boundary."""
    yield from sorted(values, reverse=reverse)


def _try_native_identity_sort(
    values: list[Any] | tuple[Any, ...], *, reverse: bool
) -> list[Any] | None:
    """Run the exact i64 kernel when the native endpoint accepts this sequence."""
    try:
        from fpstreams import _native
    except ImportError:
        return None
    result = _native.sort_i64_exact_sequence(values, reverse)
    return None if result is None else cast(list[Any], result)


def sort_retained_identity(
    values: list[Any] | tuple[Any, ...],
    *,
    reverse: bool,
    runtime: QueryRuntime,
) -> tuple[list[Any], bool] | None:
    """Sort a retained list or tuple under one conservative workspace reservation."""
    if len(values) < _NATIVE_SORT_MIN_ROWS:
        return None
    workspace = len(values) * _NATIVE_SORT_WORKSPACE_PER_ROW + _NATIVE_SORT_FIXED_WORKSPACE
    runtime.memory.refresh()
    if not runtime.memory.reserve(workspace):
        return None
    runtime.memory.account(workspace, reclaimable=True)
    try:
        native = _try_native_identity_sort(values, reverse=reverse)
        return (
            (native, True)
            if native is not None
            else (list(_sorted_retained(values, reverse=reverse)), False)
        )
    finally:
        runtime.memory.release(workspace, reclaimable=True)
        runtime.memory.return_reservation(workspace)


def _sort_identity_buffer(values: list[Any], *, reverse: bool, runtime: QueryRuntime) -> list[Any]:
    """Use the budgeted Rust integer kernel for a large exact i64 run when it fits."""
    if len(values) < _NATIVE_SORT_MIN_ROWS:
        values.sort(reverse=reverse)
        return values

    workspace = len(values) * _NATIVE_SORT_WORKSPACE_PER_ROW + _NATIVE_SORT_FIXED_WORKSPACE
    if not runtime.memory.reserve(workspace):
        values.sort(reverse=reverse)
        return values
    runtime.memory.account(workspace, reclaimable=True)
    try:
        result = _try_native_identity_sort(values, reverse=reverse)
        if result is None:
            values.sort(reverse=reverse)
            return values
        return result
    finally:
        runtime.memory.release(workspace, reclaimable=True)
        runtime.memory.return_reservation(workspace)


@dataclass(slots=True)
class _HeapEntry:
    """One merge cursor ordered with less-than and an encounter-position tie."""

    record: SortRecord
    run_index: int
    reverse: bool

    def __lt__(self, other: _HeapEntry) -> bool:
        left = cast(Any, self.record.key)
        right = cast(Any, other.record.key)
        if self.reverse:
            if bool(right < left):
                return True
            if bool(left < right):
                return False
        else:
            if bool(left < right):
                return True
            if bool(right < left):
                return False
        if self.record.position != other.record.position:
            return self.record.position < other.record.position
        return self.run_index < other.run_index


@dataclass(slots=True)
class _IdentityHeapEntry:
    """One identity-sort cursor; contiguous runs retain stable equal-value order."""

    value: object
    run_index: int
    reverse: bool

    def __lt__(self, other: _IdentityHeapEntry) -> bool:
        left = cast(Any, self.value)
        right = cast(Any, other.value)
        if self.reverse:
            if bool(right < left):
                return True
            if bool(left < right):
                return False
        else:
            if bool(left < right):
                return True
            if bool(right < left):
                return False
        return self.run_index < other.run_index


def _close_iterators(
    iterators: Iterable[Iterator[Any]], active_error: BaseException | None
) -> None:
    """Close every run reader while preserving an active comparison or codec error."""
    from fpstreams.engine.runtime.ownership.resources import _add_cleanup_failure

    errors: list[BaseException] = []
    for iterator in iterators:
        try:
            close_iterator(iterator)
        except BaseException as error:
            errors.append(error)
    effective_active = None if isinstance(active_error, GeneratorExit) else active_error
    _add_cleanup_failure(effective_active, errors)


def _merge_sort_runs(
    store: SpillStore, runs: list[SpillRun], operation: SortOp
) -> Iterator[SortRecord]:
    """Heap-merge cached-key runs, closing every reader on completion or short-circuit."""
    readers = [store.read(run) for run in runs]
    heap: list[_HeapEntry] = []
    active_error: BaseException | None = None
    try:
        for index, reader in enumerate(readers):
            try:
                record = cast(SortRecord, next(reader))
            except StopIteration:
                continue
            heapq.heappush(heap, _HeapEntry(record, index, operation.reverse))
        while heap:
            entry = heapq.heappop(heap)
            index = entry.run_index
            yield entry.record
            try:
                successor = cast(SortRecord, next(readers[index]))
            except StopIteration:
                continue
            heapq.heappush(heap, _HeapEntry(successor, index, operation.reverse))
    except BaseException as error:
        active_error = error
        raise
    finally:
        _close_iterators(readers, active_error)


def _merge_identity_runs(
    store: SpillStore, runs: list[SpillRun], *, reverse: bool
) -> Iterator[Any]:
    """Heap-merge raw values while preserving less-than-only comparison semantics."""
    readers = [store.read(run) for run in runs]
    heap: list[_IdentityHeapEntry] = []
    active_error: BaseException | None = None
    try:
        for index, reader in enumerate(readers):
            try:
                value = next(reader)
            except StopIteration:
                continue
            heapq.heappush(heap, _IdentityHeapEntry(value, index, reverse))
        while heap:
            entry = heapq.heappop(heap)
            index = entry.run_index
            yield entry.value
            try:
                successor = next(readers[index])
            except StopIteration:
                continue
            heapq.heappush(heap, _IdentityHeapEntry(successor, index, reverse))
    except BaseException as error:
        active_error = error
        raise
    finally:
        _close_iterators(readers, active_error)


def _collapse_sort_runs(
    store: SpillStore,
    runs: list[SpillRun],
    operation: SortOp,
    runtime: QueryRuntime,
) -> list[SpillRun]:
    """Merge generations, resampling and reserving at each pass boundary."""
    current = SpillGeneration(0, tuple(runs))
    store.commit_generation(current)
    generation = 0
    while len(current.runs) > 1:
        runtime.memory.refresh()
        fan_in, reservation = _reserve_sort_merge(current.runs, runtime, writing=True)
        if len(current.runs) <= fan_in:
            runtime.memory.release(reservation)
            runtime.memory.return_reservation(reservation)
            return list(current.runs)
        generation += 1
        try:
            merged = [
                store.write_run(
                    generation,
                    index,
                    _merge_sort_runs(store, list(group), operation),
                    batch_size=1,
                )
                for index, group in enumerate(
                    current.runs[offset : offset + fan_in]
                    for offset in range(0, len(current.runs), fan_in)
                )
            ]
        finally:
            runtime.memory.release(reservation)
            runtime.memory.return_reservation(reservation)
        replacement = SpillGeneration(generation, tuple(merged))
        store.replace_generation(current, replacement)
        current = replacement
    return list(current.runs)


def _collapse_identity_runs(
    store: SpillStore,
    runs: list[SpillRun],
    *,
    reverse: bool,
    runtime: QueryRuntime,
) -> list[SpillRun]:
    """Compact raw-value runs, resampling memory between merge generations."""
    current = SpillGeneration(0, tuple(runs))
    store.commit_generation(current)
    generation = 0
    while len(current.runs) > 1:
        runtime.memory.refresh()
        fan_in, reservation = _reserve_sort_merge(current.runs, runtime, writing=True)
        if len(current.runs) <= fan_in:
            runtime.memory.release(reservation)
            runtime.memory.return_reservation(reservation)
            return list(current.runs)
        generation += 1
        try:
            merged = [
                store.write_run(
                    generation,
                    index,
                    _merge_identity_runs(store, list(group), reverse=reverse),
                    batch_size=1,
                )
                for index, group in enumerate(
                    current.runs[offset : offset + fan_in]
                    for offset in range(0, len(current.runs), fan_in)
                )
            ]
        finally:
            runtime.memory.release(reservation)
            runtime.memory.return_reservation(reservation)
        replacement = SpillGeneration(generation, tuple(merged))
        store.replace_generation(current, replacement)
        current = replacement
    return list(current.runs)


def _reserve_sort_merge(
    runs: Sequence[SpillRun], runtime: QueryRuntime, *, writing: bool
) -> tuple[int, int]:
    """Reserve decoded reader frames, heap entries, and one bounded output frame."""
    maximum_files = runtime.limits.max_open_files
    minimum_files = 3 if writing else 1
    if maximum_files < minimum_files:
        raise RuntimeError("external sort requires max_open_files of at least 3")
    max_frame = max(run.max_frame_bytes for run in runs)
    reader_bytes = 64 * 1024 + max_frame * 2
    writer_bytes = 64 * 1024 + max_frame if writing else 0
    available = runtime.memory.available_bytes
    file_fan_in = min(32, maximum_files - 2 if writing else maximum_files)
    memory_fan_in = (available - writer_bytes) // reader_bytes
    fan_in = min(len(runs), file_fan_in, memory_fan_in)
    minimum_readers = 2 if writing else 1
    if fan_in < minimum_readers:
        raise BufferLimitError("external sort cannot reserve its minimum run readers")
    reservation = fan_in * reader_bytes + writer_bytes
    if not runtime.memory.reserve(reservation):
        raise BufferLimitError("external sort cannot reserve memory for run merging")
    runtime.memory.account(reservation)
    return fan_in, reservation


@contextmanager
def _sort_runtime(runtime: QueryRuntime | None) -> Generator[QueryRuntime, None, None]:
    """Use the enclosing query runtime or own it for a direct sorter call."""
    owned = runtime is None
    active = QueryRuntime() if runtime is None else runtime
    try:
        yield active
    except BaseException as error:
        if owned:
            active.close(error)
        raise
    else:
        if owned:
            active.close()


def external_sort(
    iterator: Iterator[Any],
    operation: SortOp,
    *,
    runtime: QueryRuntime | None = None,
) -> Iterator[Any]:
    """Sort incrementally within query reservations, spilling stable runs as needed.

    Keys are evaluated once per item and the source is never replayed. Inputs that
    fit stay in memory; larger or unknown inputs spill through the query-owned store.
    """
    parent = None if operation.tempdir is None else Path(operation.tempdir)
    with _sort_runtime(runtime) as active:
        active.memory.refresh()
        run_budget = active.memory.available_bytes
        buffer: list[Any] = []
        buffer_bytes = 0
        buffer_workspace = 0
        reserved = 0
        account_pending = 0
        runs: list[SpillRun] = []
        store: SpillStore | None = None
        position = 0
        merge_reserved = 0

        def release_buffer() -> None:
            nonlocal buffer_workspace, reserved, buffer_bytes
            if buffer_bytes:
                active.memory.release(buffer_bytes, reclaimable=True)
            if reserved:
                active.memory.return_reservation(reserved)
            reserved = 0
            buffer_bytes = 0
            buffer_workspace = 0

        def account_buffer() -> None:
            nonlocal account_pending
            if account_pending:
                active.memory.account(account_pending, reclaimable=True)
                account_pending = 0

        def spill_buffer() -> None:
            nonlocal buffer, buffer_workspace, store, run_budget
            if not buffer:
                return
            account_buffer()
            if store is None:
                store = SpillStore(active, parent=parent, operation="sort", durable=False)
            if operation.key is None:
                buffer = _sort_identity_buffer(buffer, reverse=operation.reverse, runtime=active)
                try:
                    runs.append(store.write_run(0, len(runs), buffer, batch_size=1))
                except _CodecSerializationError as error:
                    raise TypeError("external sort values must be picklable") from error
            else:
                records = cast(list[SortRecord], buffer)
                sort_records(records, reverse=operation.reverse)
                try:
                    runs.append(store.write_run(0, len(runs), records, batch_size=1))
                except _CodecSerializationError as error:
                    raise TypeError(
                        "external sort values and cached keys must be picklable"
                    ) from error
            buffer.clear()
            release_buffer()
            active.memory.refresh()
            run_budget = active.memory.available_bytes

        try:
            while True:
                try:
                    value = next(iterator)
                except StopIteration:
                    break
                if operation.buffer_size is not None and len(buffer) >= operation.buffer_size:
                    spill_buffer()
                key = value if operation.key is None else operation.key(value)
                size = estimate_sort_record(value, key)
                workspace = buffer_workspace if buffer_workspace >= size else size
                if buffer and buffer_bytes + size + workspace > run_budget:
                    spill_buffer()
                    workspace = size
                required = buffer_bytes + size + workspace
                needed = required - reserved
                if needed > 0:
                    account_buffer()
                    claim = min(
                        max(_SORT_RESERVATION_CHUNK, needed),
                        max(0, run_budget - reserved),
                    )
                    claimed = (
                        required <= run_budget and claim >= needed and active.memory.reserve(claim)
                    )
                    if not claimed and buffer:
                        spill_buffer()
                        workspace = size
                        required = size + workspace
                        claim = min(max(_SORT_RESERVATION_CHUNK, required), run_budget)
                        claimed = (
                            required <= run_budget
                            and claim >= required
                            and active.memory.reserve(claim)
                        )
                    if not claimed:
                        raise BufferLimitError(
                            "sort record exceeds available working-memory budget"
                        )
                    reserved += claim
                record: Any = value if operation.key is None else SortRecord(key, position, value)
                position += 1
                buffer.append(record)
                account_pending += size
                buffer_bytes += size
                if size > buffer_workspace:
                    buffer_workspace = size

            account_buffer()
            if not runs:
                if reserved > buffer_bytes:
                    active.memory.return_reservation(reserved - buffer_bytes)
                    reserved = buffer_bytes
                if operation.key is None:
                    buffer = _sort_identity_buffer(
                        buffer, reverse=operation.reverse, runtime=active
                    )
                    yield from buffer
                else:
                    records = cast(list[SortRecord], buffer)
                    sort_records(records, reverse=operation.reverse)
                    yield from (record.value for record in records)
                return

            spill_buffer()
            if store is None:
                raise RuntimeError("sort runs require their query-owned spill store")
            if operation.key is None:
                runs = _collapse_identity_runs(
                    store, runs, reverse=operation.reverse, runtime=active
                )
                merged = _merge_identity_runs(store, runs, reverse=operation.reverse)
            else:
                runs = _collapse_sort_runs(store, runs, operation, active)
                merged = (record.value for record in _merge_sort_runs(store, runs, operation))
            _fan_in, merge_reserved = _reserve_sort_merge(runs, active, writing=False)
            try:
                yield from merged
            finally:
                if merge_reserved:
                    active.memory.release(merge_reserved)
                    active.memory.return_reservation(merge_reserved)
                    merge_reserved = 0
        finally:
            buffer.clear()
            release_buffer()
            if merge_reserved:
                active.memory.release(merge_reserved)
                active.memory.return_reservation(merge_reserved)
