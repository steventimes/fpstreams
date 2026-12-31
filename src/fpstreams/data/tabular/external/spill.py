"""Partitioned external-memory joins and grouped aggregations."""

from __future__ import annotations

import operator
import os
import sys
import tempfile
from collections.abc import Callable, Generator, Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

from fpstreams.core.collecting.aggregation import (
    AggregationItems,
    finish_aggregations,
    initialize_aggregations,
    step_aggregations,
)
from fpstreams.core.collecting.statistics import (
    OnlineStatistics,
    mean_from,
    std_from,
    variance_from,
)
from fpstreams.data.storage import SpillRun, SpillStore
from fpstreams.data.storage.exact_membership import ExactDiskSet, encode_key
from fpstreams.data.tabular.external.spill_io import (
    PartitionFile,
    SpillLazyWriter as _SpillLazyWriter,
    SpillPartitionWriters as _SpillPartitionWriters,
    group_count_partial,
    group_count_partial_stats,
    merge_ordered as _merge_ordered,
    partition as _partition,
    read as _read,
    repartition,
)
from fpstreams.data.tabular.external.spill_limits import (
    SpillBudget,
    SpillLimits,
    raise_spill_limit,
)
from fpstreams.engine.runtime._distinct import reraise_key_type_error
from fpstreams.engine.runtime.ownership.iterators import close_iterators
from fpstreams.engine.runtime.ownership.query import QueryRuntime
from fpstreams.errors import BufferLimitError

_MAX_PARTITIONS = 256
_MIN_SPILL_FILES = 3
# Count compaction keeps exact frequency evidence and retained states bounded.
# Two 256-row windows reject persistently cold streams. Stronger recurrence may
# earn up to eight windows to reach admission, while a dominant key activates
# immediately; an active window must then retain at least one row in eight. This
# admits sustained low-cardinality/skewed streams while retiring to canonical raw
# spilling when a prefix signal goes stale. Exact keys are tracked without
# collision-based estimates, and the flat-row proof scans at most 127 fields.
# String limits are measured in characters; bytes and integers use bytes.
_HOT_COUNT_ADMISSION = 8
_HOT_COUNT_ADMISSION_CAPACITY = 8_192
_HOT_COUNT_CACHE_SIZE = 512
_HOT_COUNT_MAX_KEY_BYTES = 4 * 1_024
_HOT_COUNT_SAMPLE_ROWS = 256
_HOT_COUNT_COLD_RECHECK_WINDOWS = 2
_HOT_COUNT_EXTENSION_WINDOWS = 4
_HOT_COUNT_MAX_SAMPLE_WINDOWS = _HOT_COUNT_ADMISSION
_HOT_COUNT_DOMINANT_DIVISOR = 2
_HOT_COUNT_PRODUCTIVITY_DIVISOR = 8
_PICKLE_PURE_SCAN_LIMIT = 256
JoinRow = tuple[int, Any, dict[str, Any] | None]
JoinTargets = tuple[tuple[str, str], ...]
AdaptiveLane = tuple[str, str, Callable[[Any], Any] | None, int]
JoinTargetBuilder = Callable[..., JoinTargets]
MergeRecords = Callable[
    [dict[str, Any], dict[str, Any], JoinTargets, set[str]],
    dict[str, Any],
]


class _AdmissionSketch:
    """Bounded exact frequency evidence; saturation merely declines new keys."""

    __slots__ = ("_counts",)

    def __init__(self) -> None:
        self._counts: dict[Any, int] = {}

    def add(self, key: Any) -> int:
        """Increment a tracked exact key or report one for an untracked saturated key."""
        count = self._counts.get(key)
        if count is not None:
            count += 1
            self._counts[key] = count
            return count
        if len(self._counts) < _HOT_COUNT_ADMISSION_CAPACITY:
            self._counts[key] = 1
        return 1

    @property
    def tracked_keys(self) -> int:
        """Return the number of exact keys currently retaining frequency evidence."""
        return len(self._counts)


def _sample_predicts_compaction(
    sketch: _AdmissionSketch,
    *,
    observed_rows: int,
    window_peak: int,
    window_rows: int,
) -> bool:
    """Require amortizable recurrence or a dominant key before retaining rows."""
    tracked = sketch.tracked_keys
    amortizable = tracked > 0 and observed_rows >= tracked * _HOT_COUNT_ADMISSION
    dominant = window_peak * _HOT_COUNT_DOMINANT_DIVISOR > window_rows
    return amortizable or dominant


def _sampling_can_continue(
    sketch: _AdmissionSketch,
    *,
    observed_rows: int,
    observed_windows: int,
) -> bool:
    """Spend more proof work only while recurrence can plausibly reach admission."""
    if observed_windows >= _HOT_COUNT_MAX_SAMPLE_WINDOWS:
        return False
    if observed_windows < _HOT_COUNT_COLD_RECHECK_WINDOWS:
        return True
    tracked = sketch.tracked_keys
    if tracked == 0 or observed_rows < tracked * _HOT_COUNT_DOMINANT_DIVISOR:
        return False
    if observed_windows < _HOT_COUNT_EXTENSION_WINDOWS:
        return True
    return observed_rows >= tracked * (_HOT_COUNT_ADMISSION // 2)


def _active_window_is_productive(*, retained_rows: int, observed_rows: int) -> bool:
    """Keep an active cache only while its measured retention can repay the proof work."""
    return retained_rows * _HOT_COUNT_PRODUCTIVITY_DIVISOR >= observed_rows


def _exact_primitive_hot_key(key: Any) -> bool:
    """Accept bounded protocol-free keys while leaving non-reflexive floats raw."""
    key_type = type(key)
    if key_type is bool or key is None:
        return True
    if key_type is int:
        return bool(key.bit_length() <= _HOT_COUNT_MAX_KEY_BYTES * 8)
    if key_type is float:
        return bool(key == key)
    if key_type is str or key_type is bytes:
        return len(key) <= _HOT_COUNT_MAX_KEY_BYTES
    return False


def _pickle_pure_row(row: Any, key: Any) -> bool:
    """Accept a bounded flat row whose pickle frame size survives roundtrips."""
    if type(row) is not dict:
        return False
    if 1 + (2 * len(row)) > _PICKLE_PURE_SCAN_LIMIT:
        return False
    key_type = type(key)
    has_string_value = key_type is str
    first_bytes = key if key_type is bytes else None
    multiple_bytes = False
    for field, value in row.items():
        value_type = type(value)
        if type(field) is not str or not (
            value_type is int
            or value_type is float
            or value_type is str
            or value_type is bytes
            or value_type is bool
            or value is None
        ):
            return False
        if value_type is str:
            has_string_value = True
        elif value_type is bytes:
            if first_bytes is None:
                first_bytes = value
            else:
                multiple_bytes = True
    if not has_string_value and not multiple_bytes:
        return True

    string_identities: dict[str, int] = {}
    bytes_identities: dict[bytes, int] = {}
    values = (key, *row.keys(), *row.values())
    for value in values:
        value_type = type(value)
        if value_type is str:
            identity = id(value)
            previous = string_identities.get(value)
            if previous is not None and previous != identity:
                return False
            string_identities[value] = identity
        elif value_type is bytes:
            identity = id(value)
            previous = bytes_identities.get(value)
            if previous is not None and previous != identity:
                return False
            bytes_identities[value] = identity
    return True


def _flush_count_partials(
    hot: dict[Any, list[int]],
    *,
    writers: _SpillPartitionWriters,
    partitions: int,
) -> None:
    """Write retained states before a protocol-bearing row and at end of input."""
    for key, (first, count, virtual_rows, virtual_frame_bytes) in hot.items():
        bucket = _partition(key, partitions, operation="group_by")
        writers.dump(
            bucket,
            group_count_partial(
                first,
                key,
                count,
                virtual_rows,
                virtual_frame_bytes,
            ),
            virtual_rows=virtual_rows,
            virtual_frame_bytes=virtual_frame_bytes,
        )
    hot.clear()


def _partition_count_rows(
    iterator: Iterator[Any],
    *,
    select_key: Callable[[Any], Any],
    writers: _SpillPartitionWriters,
    partitions: int,
    start_position: int = 0,
) -> None:
    """Adaptively write cold rows verbatim and retain only productive hot count states."""
    sketch = _AdmissionSketch()
    window_sketch = _AdmissionSketch()
    # Values are [first position, count, canonical rows, canonical frame bytes].
    hot: dict[Any, list[int]] = {}
    sampling = True
    sample_rows = 0
    sample_windows = 0
    window_rows = 0
    window_peak = 0
    retained_rows = 0
    for position, row in enumerate(iterator, start=start_position):
        key = select_key(row)
        bucket = _partition(key, partitions, operation="group_by")
        raw = (position, key, row)
        eligible = _exact_primitive_hot_key(key) and _pickle_pure_row(row, key)
        if not eligible:
            # A later custom equality or pickle protocol can observe grouping and
            # serialization order.  Materialize every earlier state before this
            # row, then stay byte-for-byte canonical for the rest of the source.
            _flush_count_partials(hot, writers=writers, partitions=partitions)
            writers.dump(bucket, raw)
            _partition_raw_group_rows(
                iterator,
                start_position=position + 1,
                select_key=select_key,
                writers=writers,
                partitions=partitions,
            )
            return
        if sampling:
            sketch.add(key)
            window_peak = max(window_peak, window_sketch.add(key))
            writers.dump(bucket, raw)
            sample_rows += 1
            window_rows += 1
            if window_rows < _HOT_COUNT_SAMPLE_ROWS:
                continue
            if _sample_predicts_compaction(
                sketch,
                observed_rows=sample_rows,
                window_peak=window_peak,
                window_rows=window_rows,
            ):
                sampling = False
                window_rows = 0
                retained_rows = 0
                continue
            sample_windows += 1
            if not _sampling_can_continue(
                sketch,
                observed_rows=sample_rows,
                observed_windows=sample_windows,
            ):
                _partition_raw_group_rows(
                    iterator,
                    start_position=position + 1,
                    select_key=select_key,
                    writers=writers,
                    partitions=partitions,
                )
                return
            window_sketch = _AdmissionSketch()
            window_rows = 0
            window_peak = 0
            continue
        entry = hot.get(key)
        if entry is not None:
            raw_size = writers.encoded_size(raw)
            entry[1] += 1
            entry[2] += 1
            entry[3] += raw_size
            retained_rows += 1
        else:
            frame = writers.encode(raw)
            estimate = sketch.add(key)
            if estimate < _HOT_COUNT_ADMISSION or len(hot) >= _HOT_COUNT_CACHE_SIZE:
                writers.dump_encoded(bucket, frame)
            else:
                entry = [position, 1, 1, len(frame)]
                hot[key] = entry
                retained_rows += 1
        window_rows += 1
        if window_rows == _HOT_COUNT_SAMPLE_ROWS:
            if not _active_window_is_productive(
                retained_rows=retained_rows,
                observed_rows=window_rows,
            ):
                _flush_count_partials(hot, writers=writers, partitions=partitions)
                _partition_raw_group_rows(
                    iterator,
                    start_position=position + 1,
                    select_key=select_key,
                    writers=writers,
                    partitions=partitions,
                )
                return
            window_rows = 0
            retained_rows = 0

    _flush_count_partials(hot, writers=writers, partitions=partitions)


def _partition_raw_group_rows(
    iterator: Iterator[Any],
    *,
    start_position: int,
    select_key: Callable[[Any], Any],
    writers: _SpillPartitionWriters,
    partitions: int,
) -> None:
    """Finish an auto-cold stream through the canonical raw partition loop."""
    for position, row in enumerate(iterator, start=start_position):
        key = select_key(row)
        bucket = _partition(key, partitions, operation="group_by")
        writers.dump(bucket, (position, key, row))


def require_spill_file_budget(runtime: QueryRuntime | None, operation: str) -> None:
    """Reject an unusable injected budget before either one-shot source is opened."""
    if runtime is None:
        return
    limit = runtime.limits.max_open_files
    current = runtime.metrics.open_files
    available = limit - current
    if available < _MIN_SPILL_FILES:
        raise RuntimeError(
            f"spilled {operation} requires at least {_MIN_SPILL_FILES} available file slots: "
            f"available={available}, current={current}, limit={limit}"
        )


@contextmanager
def _owned_spill_store(
    parent: Path,
    operation: str,
    runtime: QueryRuntime | None,
) -> Generator[SpillStore, None, None]:
    """Reuse a query runtime or own one for a spill generator's full lifetime."""
    owned = runtime is None
    active = QueryRuntime() if runtime is None else runtime
    try:
        # These partitions are consumed and deleted by this query. Flushing is
        # required before reopening, but crash durability would only slow them.
        store = SpillStore(active, parent=parent, operation=operation, durable=False)
        yield store
    except BaseException as error:
        if owned:
            active.close(error)
        raise
    else:
        if owned:
            active.close()


@contextmanager
def _closing_iterator(iterator: Iterator[Any]) -> Generator[Iterator[Any], None, None]:
    """Close a partition reader deterministically, including validation failures."""
    from fpstreams.engine.runtime.ownership.iterators import closing_iterators

    with closing_iterators((iterator,)):
        yield iterator


def _close_partition_input(
    writers: _SpillPartitionWriters,
    iterator: Iterator[Any],
    active_error: BaseException | None,
    additional_iterators: Iterable[Iterator[Any]] = (),
) -> None:
    """Close writers and source while retaining the first active pipeline failure."""
    from fpstreams.engine.runtime.ownership.resources import _add_cleanup_failure

    errors: list[BaseException] = []
    try:
        writers.close(active_error)
    except BaseException as error:
        errors.append(error)
    for owned_iterator in (iterator, *additional_iterators):
        close = getattr(owned_iterator, "close", None)
        if not callable(close):
            continue
        try:
            close()
        except BaseException as error:
            errors.append(error)
    _add_cleanup_failure(active_error, errors)


def validate_partitions(partitions: int) -> int:
    """Coerce and validate a partition count between two and the implementation cap."""
    try:
        count = operator.index(partitions)
    except TypeError:
        raise TypeError("partitions must be an integer") from None
    if count < 2 or count > _MAX_PARTITIONS:
        raise ValueError(f"partitions must be between 2 and {_MAX_PARTITIONS}")
    return count


def _partition_issue(
    file: PartitionFile,
    limits: SpillLimits,
) -> tuple[str, int, str, int] | None:
    """Return the first row-count or byte-size limit exceeded by a partition."""
    if file.rows > limits.max_partition_rows:
        return ("rows", file.rows, "max_partition_rows", limits.max_partition_rows)
    if file.bytes > limits.max_partition_bytes:
        return ("bytes", file.bytes, "max_partition_bytes", limits.max_partition_bytes)
    return None


@contextmanager
def _compact_group_leaf(
    file: PartitionFile,
    store: SpillStore,
    lanes: tuple[AdaptiveLane, ...],
) -> Iterator[dict[Any, list[Any]] | None]:
    """Admit live compact states. Only a failed admission needs repartitioning."""
    memory = store._runtime.memory
    groups: dict[Any, list[Any]] = {}
    used = reserved = 0
    key = entry = partials = value = current = None

    def admit(delta: int) -> bool:
        nonlocal used, reserved
        needed = used + delta - reserved
        if needed > 0:
            claim = max(needed, min(4096, memory.available_bytes))
            if not memory.reserve(claim):
                return False
            reserved += claim
        if delta >= 0:
            memory.account(delta, reclaimable=True)
        else:
            memory.release(-delta, reclaimable=True)
        used += delta
        return True

    fits = True
    try:
        with _closing_iterator(_read(file.path, store=store)) as records:
            for first, key, partials in records:
                entry = groups.get(key)
                if entry is None:
                    key_size = sys.getsizeof(key)
                    if type(key) is tuple:
                        key_size += sum(sys.getsizeof(value) for value in key)
                    # Includes the dictionary entry, lane references and ordered output scratch.
                    if not admit(256 + key_size + sum(sys.getsizeof(value) for value in partials)):
                        fits = False
                        break
                    groups[key] = [first, list(partials)]
                    continue
                if first < entry[0]:
                    groups.pop(key)
                    groups[key] = entry
                    entry[0] = first
                for idx, (_name, kind, _selector, _ddof) in enumerate(lanes):
                    current = entry[1][idx]
                    value = partials[idx]
                    if kind in {"mean", "variance", "std"}:
                        current.merge(value)
                        continue
                    if kind in {"count", "sum"}:
                        value = current + value
                    elif current is not None and not (
                        value < current if kind == "min" else value > current
                    ):
                        continue
                    if not admit(sys.getsizeof(value) - sys.getsizeof(current)):
                        fits = False
                        break
                    entry[1][idx] = value
                if not fits:
                    break
        if fits:
            yield groups
            return
    finally:
        groups.clear()
        key = entry = partials = value = current = None
        memory.release(used, reclaimable=True)
        memory.return_reservation(reserved)
    yield None


def _repartition_salt(depth: int) -> int:
    """Derive a deterministic nonzero hash salt for one repartition depth."""
    return 0x9E3779B1 * depth


def _bounded_group_partitions(
    source: PartitionFile,
    *,
    directory: Path,
    partitions: int,
    limits: SpillLimits,
    store: SpillStore,
    lanes: tuple[AdaptiveLane, ...] | None = None,
    writer_buffer_bytes: int = 4 * 1024 * 1024,
    depth: int = 0,
) -> Iterator[tuple[PartitionFile, dict[Any, list[Any]] | None]]:
    """Repartition only when the appropriate raw or compact leaf cannot fit."""
    if store._runtime is not None:
        memory = store._runtime.memory
        memory.refresh()
        available = memory.available_bytes
        limits = SpillLimits(
            max_partition_rows=min(limits.max_partition_rows, max(1, available // 512)),
            max_partition_bytes=min(limits.max_partition_bytes, max(64 * 1024, available // 8)),
            max_matches_per_key=limits.max_matches_per_key,
            max_output_rows=limits.max_output_rows,
            max_repartition_depth=limits.max_repartition_depth,
        )
    if not source.rows:
        return
    issue: tuple[str, int, str, int] | None
    if lanes is not None:
        with _compact_group_leaf(source, store, lanes) as groups:
            if groups is not None:
                yield source, groups
                return
        issue = ("rows", source.rows, "max_partition_rows", limits.max_partition_rows)
    else:
        issue = _partition_issue(source, limits)
        if issue is None:
            yield source, None
            return
    if depth >= limits.max_repartition_depth:
        measurement, actual, field, allowed = issue
        raise_spill_limit(
            "group_by",
            f"partition {measurement}",
            actual,
            field,
            allowed,
            depth=depth,
        )
    children = repartition(
        source,
        directory,
        f"group-depth-{depth + 1}-{source.path.stem}",
        partitions,
        operation="group_by",
        salt=_repartition_salt(depth + 1),
        store=store,
        buffer_limit=writer_buffer_bytes,
    )
    if (
        max(child.rows for child in children) >= source.rows
        and max(child.bytes for child in children) >= source.bytes
    ):
        measurement, actual, field, allowed = issue
        raise_spill_limit(
            "group_by",
            f"partition {measurement} cannot be reduced",
            actual,
            field,
            allowed,
            depth=depth + 1,
        )
    store._runtime.spills.delete(source.path)
    for child in children:
        yield from _bounded_group_partitions(
            child,
            directory=directory,
            partitions=partitions,
            limits=limits,
            store=store,
            lanes=lanes,
            writer_buffer_bytes=writer_buffer_bytes,
            depth=depth + 1,
        )


def _bounded_join_partitions(
    left: PartitionFile,
    right: PartitionFile,
    *,
    directory: Path,
    partitions: int,
    limits: SpillLimits,
    store: SpillStore,
    bound_left: bool,
    allow_skew_blocks: bool,
    writer_buffer_bytes: int = 4 * 1024 * 1024,
    depth: int = 0,
) -> Iterator[tuple[PartitionFile, PartitionFile]]:
    """Recursively repartition matching join sides until both leaves fit their limits."""
    if store._runtime is not None:
        memory = store._runtime.memory
        memory.refresh()
        available = memory.available_bytes
        limits = SpillLimits(
            max_partition_rows=min(limits.max_partition_rows, max(1, available // 512)),
            max_partition_bytes=min(limits.max_partition_bytes, max(64 * 1024, available // 8)),
            max_matches_per_key=limits.max_matches_per_key,
            max_output_rows=limits.max_output_rows,
            max_repartition_depth=limits.max_repartition_depth,
        )
    left_issue = _partition_issue(left, limits) if bound_left else None
    right_issue = _partition_issue(right, limits)
    if left_issue is None and right_issue is None:
        if left.rows or right.rows:
            yield left, right
        return
    if depth >= limits.max_repartition_depth:
        if allow_skew_blocks and not bound_left and right_issue is not None:
            yield left, right
            return
        side, issue = ("left", left_issue) if left_issue is not None else ("right", right_issue)
        if issue is None:
            raise RuntimeError("oversized join partition is missing limit details")
        measurement, actual, field, allowed = issue
        raise_spill_limit(
            "join",
            f"{side} partition {measurement}",
            actual,
            field,
            allowed,
            depth=depth,
        )
    next_depth = depth + 1
    salt = _repartition_salt(next_depth)
    left_children = repartition(
        left,
        directory,
        f"left-depth-{next_depth}-{left.path.stem}",
        partitions,
        operation="join",
        salt=salt,
        store=store,
        buffer_limit=writer_buffer_bytes,
    )
    right_children = repartition(
        right,
        directory,
        f"right-depth-{next_depth}-{right.path.stem}",
        partitions,
        operation="join",
        salt=salt,
        store=store,
        buffer_limit=writer_buffer_bytes,
    )
    right_issue = _partition_issue(right, limits)
    if (
        right_issue is not None
        and max(child.rows for child in right_children) >= right.rows
        and max(child.bytes for child in right_children) >= right.bytes
    ):
        if allow_skew_blocks and not bound_left:
            for child in right_children:
                store._runtime.spills.delete(child.path)
            for child in left_children:
                store._runtime.spills.delete(child.path)
            yield left, right
            return
        measurement, actual, field, allowed = right_issue
        raise_spill_limit(
            "join",
            f"right partition {measurement} cannot be reduced",
            actual,
            field,
            allowed,
            depth=next_depth,
        )
    if (
        bound_left
        and left_issue is not None
        and max(child.rows for child in left_children) >= left.rows
        and max(child.bytes for child in left_children) >= left.bytes
    ):
        measurement, actual, field, allowed = left_issue
        raise_spill_limit(
            "join",
            f"left partition {measurement} cannot be reduced",
            actual,
            field,
            allowed,
            depth=next_depth,
        )
    for left_child, right_child in zip(left_children, right_children, strict=True):
        yield from _bounded_join_partitions(
            left_child,
            right_child,
            directory=directory,
            partitions=partitions,
            limits=limits,
            store=store,
            bound_left=bound_left,
            allow_skew_blocks=allow_skew_blocks,
            writer_buffer_bytes=writer_buffer_bytes,
            depth=next_depth,
        )


def _partition_group_inputs(
    iterator: Iterator[Any],
    *,
    keys: tuple[Callable[[Any], Any], ...],
    writers: _SpillPartitionWriters,
    partitions: int,
    count_spec: tuple[str, str] | None,
    adaptive_lanes: tuple[AdaptiveLane, ...] | None = None,
    adaptive_prefix: Iterable[tuple[int, Any, tuple[Any, ...]]] | None = None,
    start_position: int = 0,
) -> None:
    """Write canonical rows or the closed count-only hot/cold representation."""
    if count_spec is not None:
        _partition_count_rows(
            iterator,
            select_key=keys[0],
            writers=writers,
            partitions=partitions,
            start_position=start_position,
        )
        return
    if adaptive_lanes is not None:
        if adaptive_prefix is not None:
            for partial in adaptive_prefix:
                _first_position, key, _states = partial
                bucket = _partition(key, partitions, operation="group_by")
                writers.dump(bucket, partial, virtual_rows=1)
                del partial, _first_position, key, _states
        for partial in iterator:
            _first_position, key, _states = partial
            bucket = _partition(key, partitions, operation="group_by")
            writers.dump(bucket, partial, virtual_rows=1)
            del partial, _first_position, key, _states
        return
    multiple_keys = len(keys) > 1
    for position, row in enumerate(iterator):
        key = tuple(select(row) for select in keys) if multiple_keys else keys[0](row)
        bucket = _partition(key, partitions, operation="group_by")
        writers.dump(bucket, (position, key, row))


def spilled_group_aggregate(
    source: Iterable[Any],
    *,
    key_names: tuple[str, ...],
    keys: tuple[Callable[[Any], Any], ...],
    aggregation_items: AggregationItems,
    partitions: int,
    tempdir: str | os.PathLike[str] | None,
    limits: SpillLimits,
    runtime: QueryRuntime | None = None,
    count_spec: tuple[str, str] | None = None,
    adaptive_lanes: tuple[AdaptiveLane, ...] | None = None,
    adaptive_prefix: Iterable[tuple[int, Any, tuple[Any, ...]]] | None = None,
    start_position: int = 0,
    writer_buffer_bytes: int = 4 * 1024 * 1024,
    reserved_writer_buffer_bytes: int = 0,
) -> Iterator[dict[str, Any]]:
    """Partition rows by group key, aggregate bounded leaves, and restore first-seen order."""
    require_spill_file_budget(runtime, "group_by")
    if not keys:
        # Public ``Rows.group_by`` rejects this shape, but the executor keeps the
        # invariant explicit so malformed internal plans fail before opening a source.
        raise ValueError("spilled group aggregation requires at least one key")
    multiple_keys = len(keys) > 1
    with (
        tempfile.TemporaryDirectory(prefix="fpstreams-group-", dir=tempdir) as directory_name,
        _owned_spill_store(Path(directory_name), "group_by", runtime) as store,
    ):
        inputs = _SpillPartitionWriters(
            store.directory,
            "input",
            partitions,
            operation="group_by",
            store=store,
            buffer_limit=writer_buffer_bytes,
            reserved_buffer_bytes=reserved_writer_buffer_bytes,
        )
        iterator = iter(source)
        adaptive_iterator = iter(adaptive_prefix) if adaptive_prefix is not None else None
        active_error: BaseException | None = None
        try:
            _partition_group_inputs(
                iterator,
                keys=keys,
                writers=inputs,
                partitions=partitions,
                count_spec=count_spec,
                adaptive_lanes=adaptive_lanes,
                adaptive_prefix=adaptive_iterator,
                start_position=start_position,
            )
        except BaseException as error:
            active_error = error
            raise
        finally:
            _close_partition_input(
                inputs,
                iterator,
                active_error,
                () if adaptive_iterator is None else (adaptive_iterator,),
            )

        output_paths: list[Path] = []
        budget = SpillBudget("group_by", limits)
        for initial in inputs.files():
            leaves = _bounded_group_partitions(
                initial,
                directory=store.directory,
                partitions=partitions,
                limits=limits,
                store=store,
                lanes=adaptive_lanes,
                writer_buffer_bytes=writer_buffer_bytes,
            )
            with _closing_iterator(leaves):
                for input_file, compact in leaves:
                    groups = {} if compact is None else compact
                    if compact is None:
                        with _closing_iterator(_read(input_file.path, store=store)) as rows:
                            for spilled in rows:
                                first_position, key = spilled[0], spilled[1]
                                entry = groups.get(key)
                                if entry is None:
                                    if len(groups) >= limits.max_partition_rows:
                                        raise_spill_limit(
                                            "group_by",
                                            "live group states",
                                            len(groups) + 1,
                                            "max_partition_rows",
                                            limits.max_partition_rows,
                                        )
                                    states = (
                                        0
                                        if count_spec is not None
                                        else initialize_aggregations(aggregation_items)
                                    )
                                    entry = [first_position, states]
                                    groups[key] = entry
                                if count_spec is None:
                                    step_aggregations(entry[1], aggregation_items, spilled[2])
                                else:
                                    partial = group_count_partial_stats(spilled)
                                    increment = 1 if partial is None else spilled[3]
                                    if first_position < entry[0]:
                                        entry[0] = first_position
                                    entry[1] += increment

                    output_path = store.directory / f"result-{len(output_paths)}.bin"
                    output_paths.append(output_path)
                    output = _SpillLazyWriter(output_path, operation="group_by", store=store)
                    active_error = None
                    try:
                        group_items: Iterable[tuple[Any, list[Any]]] = groups.items()
                        if count_spec is not None or adaptive_lanes is not None:
                            group_items = iter(sorted(group_items, key=lambda item: item[1][0]))
                        for key, (first, states) in group_items:
                            budget.add_output()
                            key_values = key if multiple_keys else (key,)
                            result = dict(zip(key_names, key_values, strict=True))
                            if count_spec is None:
                                if adaptive_lanes is None:
                                    result.update(finish_aggregations(states, aggregation_items))
                                else:
                                    result.update(finish_adaptive_lanes(adaptive_lanes, states))
                            else:
                                _key_field, output_name = count_spec
                                result[output_name] = states
                            output.dump((first, result))
                    except BaseException as error:
                        active_error = error
                        raise
                    finally:
                        output.close(active_error)
                    groups.clear()
                    del group_items, result, states, key_values
                    key = entry = spilled = None
                    store._runtime.spills.delete(input_file.path)

        yield from _merge_ordered(output_paths, store=store)


def _step_adaptive_group_lanes(
    states: list[Any],
    values: tuple[Any, ...],
    lanes: tuple[AdaptiveLane, ...],
) -> None:
    for index, (_name, kind, _select, _ddof) in enumerate(lanes):
        value = values[index]
        current = states[index]
        if kind == "count":
            states[index] = current + 1
        elif kind == "sum":
            states[index] = current + value
        elif kind in {"mean", "variance", "std"}:
            current.accept(value)
        elif current is None or (value < current if kind == "min" else value > current):
            states[index] = value


def finish_adaptive_lanes(lanes: tuple[AdaptiveLane, ...], states: list[Any]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for (name, kind, _select, ddof), state in zip(lanes, states, strict=True):
        if kind == "mean":
            value = mean_from(state.snapshot())
        elif kind == "variance":
            value = variance_from(state.snapshot(), ddof)
        elif kind == "std":
            value = std_from(state.snapshot(), ddof)
        else:
            value = state
        result[name] = value
    return result


def adaptive_group_aggregate(
    source: Iterable[Any],
    *,
    key_names: tuple[str, ...],
    key_selectors: tuple[Callable[[Any], Any], ...],
    lanes: tuple[AdaptiveLane, ...],
    tempdir: str | os.PathLike[str] | None,
    runtime: QueryRuntime,
) -> Iterator[dict[str, Any]]:
    """Transfer compact project-owned primitive aggregate states to spill partitions."""
    memory = runtime.memory
    memory.refresh()
    workspace = min(64 * 1024, max(4 * 1024, memory.available_bytes // 8))
    if workspace < 4 * 1024 or not memory.reserve(workspace):
        raise BufferLimitError("adaptive group_by requires at least 4 KiB of spill workspace")
    memory.account(workspace, reclaimable=True)
    writer_buffer = max(2 * 1024, workspace // 2)
    groups: dict[Any, list[Any]] = {}
    state_bytes = 0
    state_reserved = 0
    iterator = iter(source)
    next_position = 0
    row = key = entry = states = None
    key_values: tuple[Any, ...] = ()
    values: tuple[Any, ...] = ()
    active_error: BaseException | None = None
    try:
        for position, row in enumerate(iterator):
            next_position = position + 1
            if position and position % 4096 == 0:
                memory.refresh()
            key_values = tuple(select(row) for select in key_selectors)
            key = key_values[0] if len(key_values) == 1 else key_values
            try:
                entry = groups.get(key)
            except TypeError:
                reraise_key_type_error(key, "group_by keys must be hashable")
            values = tuple(
                None if select is None else select(row) for _name, _kind, select, _ddof in lanes
            )
            if entry is None:
                states = [
                    0
                    if kind in {"count", "sum"}
                    else OnlineStatistics()
                    if kind in {"mean", "variance", "std"}
                    else None
                    for _, kind, _, _ in lanes
                ]
                initial_state_bytes = sum(sys.getsizeof(value) for value in states)
                key_bytes = sys.getsizeof(key) + (
                    sum(sys.getsizeof(value) for value in key) if type(key) is tuple else 0
                )
                entry_bytes = 176 + key_bytes + sum(sys.getsizeof(value) for value in states)
                needed = state_bytes + entry_bytes
                while needed > state_reserved:
                    claim = max(
                        64 * 1024,
                        ((needed - state_reserved + 65535) // 65536) * 65536,
                    )
                    if not memory.reserve(claim):
                        _step_adaptive_group_lanes(states, values, lanes)
                        state_delta = (
                            sum(sys.getsizeof(value) for value in states) - initial_state_bytes
                        )
                        entry_bytes += state_delta
                        groups[key] = [position, states, entry_bytes]
                        state_bytes += entry_bytes
                        memory.account(entry_bytes, reclaimable=True)

                        def transfer_prefix() -> Iterator[tuple[int, Any, tuple[Any, ...]]]:
                            nonlocal groups, key, key_values, row, state_bytes
                            nonlocal state_reserved, states, values
                            transferred_bytes = state_bytes
                            while groups:
                                group_key, state = groups.popitem()
                                first, lane_states, _entry_size = state
                                yield first, group_key, tuple(lane_states)
                                del group_key, state, lane_states
                            groups = {}
                            key = None
                            key_values = ()
                            row = None
                            states = []
                            values = ()
                            memory.release(transferred_bytes, reclaimable=True)
                            state_bytes = 0
                            if state_reserved:
                                memory.return_reservation(state_reserved)
                                state_reserved = 0

                        def tail_partials(
                            start: int = next_position,
                        ) -> Iterator[tuple[int, Any, tuple[Any, ...]]]:
                            available = max(0, memory.available_bytes)
                            chunk_bytes = min(64 * 1024, max(4 * 1024, available // 8))
                            if not memory.reserve(chunk_bytes):
                                chunk_bytes = 4 * 1024
                                if not memory.reserve(chunk_bytes):
                                    raise BufferLimitError(
                                        "adaptive group_by requires 4 KiB for partition state; "
                                        f"budget={memory.budget_bytes}, "
                                        f"reserved={memory.reserved_bytes}, "
                                        f"available={memory.available_bytes}"
                                    )
                            memory.account(chunk_bytes, reclaimable=True)
                            chunk: dict[Any, list[Any]] = {}
                            chunk_rows = 0
                            chunk_used = 0
                            pressure_shrunk = False
                            tail_row = tail_key = state = tail_values = key_values = None

                            def flush() -> Iterator[tuple[int, Any, tuple[Any, ...]]]:
                                nonlocal chunk, chunk_used
                                for chunk_key, state in chunk.items():
                                    first, lane_states, _size = state
                                    yield first, chunk_key, tuple(lane_states)
                                chunk = {}
                                chunk_used = 0

                            try:
                                for tail_position, tail_row in enumerate(iterator, start=start):
                                    chunk_rows += 1
                                    key_values = tuple(select(tail_row) for select in key_selectors)
                                    tail_key = key_values[0] if len(key_values) == 1 else key_values
                                    tail_values = tuple(
                                        None if select is None else select(tail_row)
                                        for _name, _kind, select, _ddof in lanes
                                    )
                                    state = chunk.get(tail_key)
                                    if state is None:
                                        key_bytes = sys.getsizeof(tail_key) + (
                                            sum(sys.getsizeof(value) for value in tail_key)
                                            if type(tail_key) is tuple
                                            else 0
                                        )
                                        entry_bytes = 176 + key_bytes + 64 * len(lanes)
                                        if entry_bytes > chunk_bytes:
                                            raise BufferLimitError(
                                                "adaptive group_by key state exceeds its "
                                                "partition workspace"
                                            )
                                        if chunk_used + entry_bytes > chunk_bytes or len(
                                            chunk
                                        ) >= max(1, chunk_bytes // (512 + 64 * len(lanes))):
                                            yield from flush()
                                        state = [
                                            tail_position,
                                            [
                                                0
                                                if kind in {"count", "sum"}
                                                else OnlineStatistics()
                                                if kind in {"mean", "variance", "std"}
                                                else None
                                                for _, kind, _, _ in lanes
                                            ],
                                            entry_bytes,
                                        ]
                                        chunk[tail_key] = state
                                        chunk_used += entry_bytes
                                    old_size = sum(sys.getsizeof(value) for value in state[1])
                                    _step_adaptive_group_lanes(state[1], tail_values, lanes)
                                    new_size = sum(sys.getsizeof(value) for value in state[1])
                                    state[2] += new_size - old_size
                                    chunk_used += new_size - old_size
                                    if chunk_used > chunk_bytes:
                                        if state[2] > chunk_bytes:
                                            raise BufferLimitError(
                                                "adaptive group_by state exceeds partition "
                                                "workspace"
                                            )
                                        yield from flush()
                                    if chunk_rows and chunk_rows % 4096 == 0:
                                        memory.refresh()
                                        if (
                                            not pressure_shrunk
                                            and memory.budget_bytes <= memory.reserved_bytes
                                        ):
                                            yield from flush()
                                            tail_row = tail_key = state = None
                                            tail_values = key_values = None
                                            memory.release(chunk_bytes, reclaimable=True)
                                            memory.return_reservation(chunk_bytes)
                                            chunk_bytes = 4 * 1024
                                            if not memory.reserve(chunk_bytes):
                                                raise BufferLimitError(
                                                    "adaptive group_by requires 4 KiB "
                                                    "after memory pressure"
                                                )
                                            memory.account(chunk_bytes, reclaimable=True)
                                            pressure_shrunk = True
                                yield from flush()
                            finally:
                                chunk = {}
                                tail_row = tail_key = state = tail_values = key_values = None
                                memory.release(chunk_bytes, reclaimable=True)
                                memory.return_reservation(chunk_bytes)

                        limits = SpillLimits(
                            max_partition_rows=max(1, memory.available_bytes // 512),
                            max_partition_bytes=max(64 * 1024, memory.available_bytes // 8),
                        )
                        yield from spilled_group_aggregate(
                            tail_partials(),
                            key_names=key_names,
                            keys=key_selectors,
                            aggregation_items=(),
                            partitions=32,
                            tempdir=tempdir,
                            limits=limits,
                            runtime=runtime,
                            adaptive_lanes=lanes,
                            adaptive_prefix=transfer_prefix(),
                            writer_buffer_bytes=writer_buffer,
                            reserved_writer_buffer_bytes=writer_buffer,
                        )
                        return
                    state_reserved += claim
                    needed = state_bytes + entry_bytes
                _step_adaptive_group_lanes(states, values, lanes)
                state_delta = sum(sys.getsizeof(value) for value in states) - initial_state_bytes
                entry_bytes += state_delta
                groups[key] = [position, states, entry_bytes]
                state_bytes += entry_bytes
                memory.account(entry_bytes, reclaimable=True)
            else:
                old_size = sum(sys.getsizeof(value) for value in entry[1])
                _step_adaptive_group_lanes(entry[1], values, lanes)
                new_size = sum(sys.getsizeof(value) for value in entry[1])
                delta = new_size - old_size
                entry[2] += delta
                state_bytes += delta
                if delta:
                    if delta > 0:
                        memory.account(delta, reclaimable=True)
                    else:
                        memory.release(-delta, reclaimable=True)

        for key, (_first, states, _entry_size) in groups.items():
            result = dict(zip(key_names, key if len(key_names) > 1 else (key,), strict=True))
            result.update(finish_adaptive_lanes(lanes, states))
            yield result
    except BaseException as error:
        active_error = error
        raise
    finally:
        from fpstreams.engine.runtime.ownership.resources import _add_cleanup_failure

        errors: list[BaseException] = []
        try:
            close_iterators((iterator,), active_error=active_error)
        except BaseException as error:
            errors.append(error)
        groups = {}
        row = key = entry = states = None
        key_values = ()
        values = ()
        if state_bytes:
            memory.release(state_bytes, reclaimable=True)
        if state_reserved:
            memory.return_reservation(state_reserved)
        memory.release(workspace, reclaimable=True)
        memory.return_reservation(workspace)
        _add_cleanup_failure(active_error, errors)


def _partition_join_side(
    source: Iterable[Any],
    *,
    select: Callable[[Any], Any],
    writers: _SpillPartitionWriters,
    partitions: int,
    as_record: Callable[[Any], dict[str, Any]],
    remember_columns: Callable[[Mapping[str, Any], list[str], set[str]], None],
    keys_only: bool = False,
    start_position: int = 0,
) -> tuple[str, ...]:
    """Stream one join side into keyed partitions while recording its output columns."""
    columns: list[str] = []
    seen: set[str] = set()
    iterator = iter(source)
    active_error: BaseException | None = None
    try:
        for position, row in enumerate(iterator, start=start_position):
            record = as_record(row)
            key = select(row)
            if not keys_only:
                remember_columns(record, columns, seen)
            bucket = _partition(key, partitions, operation="join")
            writers.dump(bucket, (position, key, None if keys_only else record))
    except BaseException as error:
        active_error = error
        raise
    finally:
        _close_partition_input(writers, iterator, active_error)
    return tuple(columns)


def _validated_join_rows(
    rows: Iterable[tuple[int, Any, Any]],
    *,
    validate: str,
    side: str,
) -> Iterator[tuple[int, Any, Any]]:
    """Yield partition rows while enforcing the requested side's uniqueness."""
    requires_unique = validate in {"1:1", "1:m"} if side == "left" else validate in {"1:1", "m:1"}
    if not requires_unique:
        yield from rows
        return

    seen: set[Any] = set()
    for item in rows:
        key = item[1]
        if key in seen:
            raise ValueError(
                f"join validate={validate!r} requires unique {side} keys; found duplicate {key!r}"
            )
        seen.add(key)
        yield item


@dataclass(frozen=True, slots=True)
class _JoinLeafConfig:
    """Bundle join mode, schema mapping, validation, and record-merging policy for a leaf."""

    how: str
    shared_names: set[str]
    suffix: str
    validate: str
    left_columns: tuple[str, ...]
    right_columns: tuple[str, ...]
    global_targets: JoinTargets
    join_targets: JoinTargetBuilder
    merge_records: MergeRecords
    right_prevalidated: bool = False
    allow_skew_blocks: bool = False


def _join_leaf_pairs(
    left_files: tuple[PartitionFile, ...],
    right_files: tuple[PartitionFile, ...],
    *,
    directory: Path,
    partitions: int,
    limits: SpillLimits,
    store: SpillStore,
    bound_left: bool,
    allow_skew_blocks: bool,
    writer_buffer_bytes: int,
) -> Iterator[tuple[PartitionFile, PartitionFile]]:
    """Pair corresponding partitions and yield recursively bounded join leaves."""
    for left_file, right_file in zip(left_files, right_files, strict=True):
        yield from _bounded_join_partitions(
            left_file,
            right_file,
            directory=directory,
            partitions=partitions,
            limits=limits,
            store=store,
            bound_left=bound_left,
            allow_skew_blocks=allow_skew_blocks,
            writer_buffer_bytes=writer_buffer_bytes,
        )


def _require_join_record(record: dict[str, Any] | None) -> dict[str, Any]:
    """Return a materialized join record or flag an invalid internal keys-only row."""
    if record is None:
        raise RuntimeError("regular spilled join row is missing its record")
    return record


def _write_semi_or_anti_leaf(
    left_rows: Iterable[JoinRow],
    right_rows: Iterable[JoinRow],
    *,
    how: str,
    output: _SpillLazyWriter,
    budget: SpillBudget,
) -> None:
    """Emit left rows selected by semi/anti key membership in the right leaf."""
    right_keys = {key for _position, key, _record in right_rows}
    for left_position, key, left_record in left_rows:
        if (key in right_keys) == (how == "semi"):
            budget.add_output()
            output.dump(((left_position, 0), _require_join_record(left_record)))


def _index_right_rows(right_rows: list[JoinRow]) -> dict[Any, list[int]]:
    """Map each right-side key to all matching local row positions."""
    index: dict[Any, list[int]] = {}
    for local_position, (_right_position, key, _right) in enumerate(right_rows):
        index.setdefault(key, []).append(local_position)
    return index


def _left_targets(config: _JoinLeafConfig, left: dict[str, Any]) -> JoinTargets:
    """Resolve right-column output names, using global names when unmatched rights may emit."""
    if config.how in {"right", "full"}:
        return config.global_targets
    return config.join_targets(
        left,
        config.right_columns,
        shared_names=config.shared_names,
        suffix=config.suffix,
    )


def _write_left_matches(
    left_position: int,
    left: dict[str, Any],
    key: Any,
    matches: list[int] | tuple[()],
    right_rows: list[JoinRow],
    matched_right: bytearray,
    matched_counts: dict[Any, int],
    *,
    config: _JoinLeafConfig,
    output: _SpillLazyWriter,
    budget: SpillBudget,
) -> bool:
    """Emit every right match for one left row and mark matched right positions.

    ``max_matches_per_key`` bounds the total matched output rows for the
    whole key, accumulated across every left row sharing it, not the fan-out
    of a single left row. Hash partitioning (including repartitioning) keeps
    one key in one leaf, and ``matched_counts`` only holds keys present in
    this leaf's right index, so the accounting stays partition-bounded.
    """
    if not matches:
        return False
    total = matched_counts.get(key, 0) + len(matches)
    budget.check_matches(total)
    matched_counts[key] = total
    targets = _left_targets(config, left)
    for ordinal, local_position in enumerate(matches):
        budget.add_output()
        matched_right[local_position] = 1
        right = _require_join_record(right_rows[local_position][2])
        result = config.merge_records(left, right, targets, config.shared_names)
        output.dump(((left_position, ordinal), result))
    return True


def _write_unmatched_left(
    left_position: int,
    left: dict[str, Any],
    *,
    config: _JoinLeafConfig,
    output: _SpillLazyWriter,
    budget: SpillBudget,
) -> None:
    """Emit an unmatched left row with None-filled right-side columns."""
    budget.add_output()
    targets = (
        config.global_targets
        if config.how == "full"
        else config.join_targets(
            left,
            config.right_columns,
            shared_names=config.shared_names,
            suffix=config.suffix,
        )
    )
    merged = left.copy()
    for name, target in targets:
        if name not in config.shared_names:
            merged[target] = None
    output.dump(((left_position, 0), merged))


def _write_regular_left_rows(
    left_rows: Iterable[JoinRow],
    right_rows: list[JoinRow],
    *,
    config: _JoinLeafConfig,
    output: _SpillLazyWriter,
    budget: SpillBudget,
) -> bytearray:
    """Drive a regular join from left rows and return flags for matched right rows."""
    index = _index_right_rows(right_rows)
    matched_right = bytearray(len(right_rows))
    matched_counts: dict[Any, int] = {}
    for left_position, key, left_record in left_rows:
        left = _require_join_record(left_record)
        matched = _write_left_matches(
            left_position,
            left,
            key,
            index.get(key, ()),
            right_rows,
            matched_right,
            matched_counts,
            config=config,
            output=output,
            budget=budget,
        )
        if not matched and config.how in {"left", "full"}:
            _write_unmatched_left(
                left_position,
                left,
                config=config,
                output=output,
                budget=budget,
            )
    return matched_right


def _write_unmatched_right_rows(
    right_rows: list[JoinRow],
    matched_right: bytearray,
    *,
    config: _JoinLeafConfig,
    output: _SpillLazyWriter,
    budget: SpillBudget,
) -> None:
    """Emit unmatched right rows with None-filled left-side columns."""
    for local_position, (right_position, _key, right_record) in enumerate(right_rows):
        if matched_right[local_position]:
            continue
        budget.add_output()
        right = _require_join_record(right_record)
        merged = {name: None for name in config.left_columns}
        for name, target in config.global_targets:
            if name in right:
                merged[target] = right[name]
        output.dump((right_position, merged))


def _process_join_leaf(
    left_input: PartitionFile,
    right_input: PartitionFile,
    *,
    left_output_path: Path,
    right_output_path: Path,
    config: _JoinLeafConfig,
    budget: SpillBudget,
    store: SpillStore,
) -> None:
    """Reserve one resident build leaf before materializing its right-side index."""
    memory = store._runtime.memory
    memory.refresh()
    estimate = right_input.rows * 192 + right_input.bytes * 2 + 64 * 1024
    if config.validate in {"1:1", "1:m"}:
        estimate += left_input.rows * 192 + left_input.bytes * 2
    estimate = max(4096, estimate)
    if not memory.reserve(estimate):
        if config.allow_skew_blocks:
            block_estimate = min(64 * 1024, max(16 * 1024, memory.available_bytes // 8))
            if memory.reserve(block_estimate):
                memory.account(block_estimate, reclaimable=True)
                try:
                    _process_join_leaf_block(
                        left_input,
                        right_input,
                        left_output_path=left_output_path,
                        right_output_path=right_output_path,
                        config=config,
                        budget=budget,
                        store=store,
                    )
                finally:
                    memory.release(block_estimate, reclaimable=True)
                    memory.return_reservation(block_estimate)
                return
        raise BufferLimitError(
            f"join leaf working state estimate {estimate} exceeds available "
            f"query memory {memory.available_bytes}"
        )
    memory.account(estimate, reclaimable=True)
    try:
        _process_join_leaf_data(
            left_input,
            right_input,
            left_output_path=left_output_path,
            right_output_path=right_output_path,
            config=config,
            budget=budget,
            store=store,
        )
    finally:
        memory.release(estimate, reclaimable=True)
        memory.return_reservation(estimate)


def _process_join_leaf_block(
    left_input: PartitionFile,
    right_input: PartitionFile,
    *,
    left_output_path: Path,
    right_output_path: Path,
    config: _JoinLeafConfig,
    budget: SpillBudget,
    store: SpillStore,
) -> None:
    """Sort a skewed leaf once, then process equal-key runs with bounded state."""
    from itertools import groupby

    from fpstreams.engine.execution.pipelines.sorting import external_sort
    from fpstreams.engine.planning.model.sync import SortOp

    def sort_leaf(source: PartitionFile) -> Any:
        rows = _read(source.path, store=store)
        with _closing_iterator(rows):
            ordered = external_sort(
                iter(rows),
                SortOp(
                    key=lambda row: encode_key(row[1]),
                    reverse=False,
                    tempdir=store.directory,
                ),
                runtime=store._runtime,
            )
            try:
                return store.write_run(0, 0, ordered, batch_size=1)
            finally:
                close = getattr(ordered, "close", None)
                if callable(close):
                    close()

    left_run = sort_leaf(left_input)
    right_run = sort_leaf(right_input)
    output = _SpillLazyWriter(left_output_path, operation="join", store=store)
    right_output = _SpillLazyWriter(right_output_path, operation="join", store=store)

    def read_join_rows(run: SpillRun) -> Iterator[JoinRow]:
        for row in store.read(run):
            yield cast(JoinRow, row)

    left_rows = read_join_rows(left_run)
    right_rows = read_join_rows(right_run)
    left_groups = iter(groupby(left_rows, key=lambda row: encode_key(row[1])))
    right_groups = iter(groupby(right_rows, key=lambda row: encode_key(row[1])))

    def emit_unmatched_left(rows: Iterable[JoinRow]) -> None:
        if config.how in {"left", "full"}:
            for position, _key, record in rows:
                _write_unmatched_left(
                    position,
                    _require_join_record(record),
                    config=config,
                    output=output,
                    budget=budget,
                )
        else:
            for _ in rows:
                pass

    def emit_unmatched_right(rows: Iterable[JoinRow]) -> None:
        if config.how in {"right", "full"}:
            for position, _key, record in rows:
                budget.add_output()
                right = _require_join_record(record)
                merged = {name: None for name in config.left_columns}
                for name, target in config.global_targets:
                    if name in right:
                        merged[target] = right[name]
                right_output.dump((position, merged))
        else:
            for _ in rows:
                pass

    left_group = next(left_groups, None)
    right_group = next(right_groups, None)
    active_error: BaseException | None = None
    try:
        while left_group is not None or right_group is not None:
            if left_group is None:
                if right_group is not None:
                    emit_unmatched_right(right_group[1])
                right_group = next(right_groups, None)
                continue
            if right_group is None:
                emit_unmatched_left(left_group[1])
                left_group = next(left_groups, None)
                continue
            left_key, left_values = left_group
            right_key, right_values = right_group
            if left_key < right_key:
                emit_unmatched_left(left_values)
                left_group = next(left_groups, None)
                continue
            if right_key < left_key:
                emit_unmatched_right(right_values)
                right_group = next(right_groups, None)
                continue

            right_group_run = store.write_run(0, 0, right_values, batch_size=1)
            for left_position, _key_value, left_record in left_values:
                left = _require_join_record(left_record)
                ordinal = 0
                targets = _left_targets(config, left)
                for ordinal, (_right_position, _right_key, right_record) in enumerate(
                    read_join_rows(right_group_run)
                ):
                    budget.add_output()
                    result = config.merge_records(
                        left,
                        _require_join_record(right_record),
                        targets,
                        config.shared_names,
                    )
                    output.dump(((left_position, ordinal), result))
            store._runtime.spills.delete(right_group_run.path)
            left_group = next(left_groups, None)
            right_group = next(right_groups, None)
    except BaseException as error:
        active_error = error
        raise
    finally:
        from fpstreams.engine.runtime.ownership.resources import _add_cleanup_failure

        errors: list[BaseException] = []
        try:
            output.close(active_error)
        except BaseException as error:
            errors.append(error)
        try:
            right_output.close(active_error)
        except BaseException as error:
            errors.append(error)
        _add_cleanup_failure(active_error, errors)
        close_iterators((left_rows, right_rows), active_error=active_error)
        store._runtime.spills.delete(left_run.path)
        store._runtime.spills.delete(right_run.path)


def _process_join_leaf_data(
    left_input: PartitionFile,
    right_input: PartitionFile,
    *,
    left_output_path: Path,
    right_output_path: Path,
    config: _JoinLeafConfig,
    budget: SpillBudget,
    store: SpillStore,
) -> None:
    """Validate and join one bounded partition pair into ordered temporary outputs."""
    # Validation can stop in the middle of either generator. Keep both the raw
    # file reader and its validating wrapper under explicit ownership rather than
    # relying on implementation-specific generator garbage collection.
    with (
        _closing_iterator(_read(right_input.path, store=store)) as right_reader,
        _closing_iterator(
            right_reader
            if config.right_prevalidated
            else _validated_join_rows(right_reader, validate=config.validate, side="right")
        ) as validated_right,
    ):
        right_rows = list(validated_right)
    with (
        _closing_iterator(_read(left_input.path, store=store)) as left_reader,
        _closing_iterator(
            _validated_join_rows(left_reader, validate=config.validate, side="left")
        ) as validated_left,
    ):
        left_iterator = iter(validated_left)
        left_output = _SpillLazyWriter(left_output_path, operation="join", store=store)
        right_output = _SpillLazyWriter(right_output_path, operation="join", store=store)
        active_error: BaseException | None = None
        try:
            if config.how in {"semi", "anti"}:
                _write_semi_or_anti_leaf(
                    left_iterator,
                    right_rows,
                    how=config.how,
                    output=left_output,
                    budget=budget,
                )
                return
            matched_right = _write_regular_left_rows(
                left_iterator,
                right_rows,
                config=config,
                output=left_output,
                budget=budget,
            )
            if config.how in {"right", "full"}:
                _write_unmatched_right_rows(
                    right_rows,
                    matched_right,
                    config=config,
                    output=right_output,
                    budget=budget,
                )
        except BaseException as error:
            active_error = error
            raise
        finally:
            from fpstreams.engine.runtime.ownership.resources import (
                _add_cleanup_failure,
            )

            errors: list[BaseException] = []
            for output in (left_output, right_output):
                try:
                    output.close(active_error)
                except BaseException as error:
                    errors.append(error)
            _add_cleanup_failure(active_error, errors)


def spilled_join(
    left_source: Iterable[Any],
    right_source: Iterable[Any],
    *,
    left_key: Callable[[Any], Any],
    right_key: Callable[[Any], Any],
    how: str,
    shared_names: set[str],
    suffix: str,
    validate: str,
    partitions: int,
    tempdir: str | os.PathLike[str] | None,
    limits: SpillLimits,
    as_record: Callable[[Any], dict[str, Any]],
    remember_columns: Callable[[Mapping[str, Any], list[str], set[str]], None],
    join_targets: JoinTargetBuilder,
    merge_records: MergeRecords,
    runtime: QueryRuntime | None = None,
    allow_skew_blocks: bool = False,
    validate_right_before_left: bool = False,
    right_prefix: Iterable[JoinRow] = (),
    right_prefix_columns: tuple[str, ...] = (),
    right_start_position: int = 0,
    writer_buffer_bytes: int = 4 * 1024 * 1024,
    reserved_writer_buffer_bytes: int = 0,
) -> Iterator[dict[str, Any]]:
    """Join hash partitions and merge their position-tagged output in stable order."""
    require_spill_file_budget(runtime, "join")
    with (
        tempfile.TemporaryDirectory(prefix="fpstreams-join-", dir=tempdir) as directory_name,
        _owned_spill_store(Path(directory_name), "join", runtime) as store,
    ):
        right_keys = (
            ExactDiskSet(store._runtime)
            if validate_right_before_left and validate in {"1:1", "m:1"}
            else None
        )
        right_inputs = _SpillPartitionWriters(
            store.directory,
            "right",
            partitions,
            operation="join",
            store=store,
            buffer_limit=writer_buffer_bytes,
            reserved_buffer_bytes=reserved_writer_buffer_bytes,
        )
        prefix_iterator = iter(right_prefix)
        position = key = record = None
        prefix_error: BaseException | None = None
        try:
            for position, key, record in prefix_iterator:
                if right_keys is not None and not right_keys.add_encoded(encode_key(key)):
                    raise ValueError(
                        f"join validate={validate!r} requires unique right keys; "
                        f"found duplicate {key!r}"
                    )
                bucket = _partition(key, partitions, operation="join")
                right_inputs.dump(bucket, (position, key, record))
                position = key = record = None
        except BaseException as error:
            prefix_error = error
            raise
        finally:
            _close_partition_input(right_inputs, prefix_iterator, prefix_error)
        right_prefix_files = right_inputs.files()
        right_inputs = _SpillPartitionWriters(
            store.directory,
            "right",
            partitions,
            operation="join",
            store=store,
            buffer_limit=writer_buffer_bytes,
            reserved_buffer_bytes=reserved_writer_buffer_bytes,
        )
        select_right = right_key
        if right_keys is not None:
            membership = right_keys

            def select_unique_right(row: Any) -> Any:
                key = right_key(row)
                if not membership.add_encoded(encode_key(key)):
                    raise ValueError(
                        f"join validate={validate!r} requires unique right keys; "
                        f"found duplicate {key!r}"
                    )
                return key

            select_right = select_unique_right
        right_prevalidated = right_keys is not None
        right_tail_columns = _partition_join_side(
            right_source,
            select=select_right,
            writers=right_inputs,
            partitions=partitions,
            as_record=as_record,
            remember_columns=remember_columns,
            keys_only=how in {"semi", "anti"},
            start_position=right_start_position,
        )
        if right_keys is not None:
            del select_unique_right
            right_keys.close()
            right_keys = None
            del membership
        right_columns = tuple(dict.fromkeys((*right_prefix_columns, *right_tail_columns)))
        right_tail_files = right_inputs.files()
        right_files = tuple(
            PartitionFile(
                prefix.path,
                prefix.rows + tail.rows,
                prefix.path.stat().st_size if prefix.path.exists() else 0,
            )
            for prefix, tail in zip(right_prefix_files, right_tail_files, strict=True)
        )
        left_inputs = _SpillPartitionWriters(
            store.directory,
            "left",
            partitions,
            operation="join",
            store=store,
            buffer_limit=writer_buffer_bytes,
            reserved_buffer_bytes=reserved_writer_buffer_bytes,
        )
        left_columns = _partition_join_side(
            left_source,
            select=left_key,
            writers=left_inputs,
            partitions=partitions,
            as_record=as_record,
            remember_columns=remember_columns,
        )

        left_outputs: list[Path] = []
        right_outputs: list[Path] = []
        budget = SpillBudget("join", limits)
        global_targets = (
            join_targets(
                left_columns,
                right_columns,
                shared_names=shared_names,
                suffix=suffix,
            )
            if how in {"right", "full"}
            else ()
        )

        config = _JoinLeafConfig(
            how,
            shared_names,
            suffix,
            validate,
            left_columns,
            right_columns,
            global_targets,
            join_targets,
            merge_records,
            right_prevalidated,
            allow_skew_blocks,
        )
        leaf_pairs = _join_leaf_pairs(
            left_inputs.files(),
            right_files,
            directory=store.directory,
            partitions=partitions,
            limits=limits,
            store=store,
            bound_left=validate in {"1:1", "1:m"},
            allow_skew_blocks=allow_skew_blocks,
            writer_buffer_bytes=writer_buffer_bytes,
        )
        for serial, (left_input, right_input) in enumerate(leaf_pairs):
            left_output_path = store.directory / f"left-result-{serial}.bin"
            right_output_path = store.directory / f"right-result-{serial}.bin"
            left_outputs.append(left_output_path)
            right_outputs.append(right_output_path)
            _process_join_leaf(
                left_input,
                right_input,
                left_output_path=left_output_path,
                right_output_path=right_output_path,
                config=config,
                budget=budget,
                store=store,
            )

        yield from _merge_ordered(left_outputs, store=store)
        if how in {"right", "full"}:
            yield from _merge_ordered(right_outputs, store=store)
