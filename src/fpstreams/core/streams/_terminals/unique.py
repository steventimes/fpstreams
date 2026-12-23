"""Adaptive stable-unique list materialization for retained numeric sources."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from typing import Any, cast

from fpstreams.engine.execution.pipelines import sync_ops as _sync_ops
from fpstreams.engine.execution.pipelines.physical import operations_from_physical_nodes
from fpstreams.engine.execution.pipelines.sync import open_operations
from fpstreams.engine.execution.pipelines.sync_ops import close_iterators
from fpstreams.engine.physical.plan import PhysicalPlan
from fpstreams.engine.planning.backends.native import _AUTO_I64_EXTERNAL_IDENTITY_REASON
from fpstreams.engine.planning.model.logical import Pipeline
from fpstreams.engine.planning.model.source import Source
from fpstreams.engine.planning.model.sync import UniqueOp
from fpstreams.engine.runtime.ownership.iterators import prepend_boundary
from fpstreams.engine.runtime.ownership.query import QueryRuntime

_BUILTIN_INT: type[int] = int
_BUILTIN_BOOL: type[bool] = bool
_BUILTIN_DICT: type[dict[Any, Any]] = dict
_BUILTIN_GETATTR = getattr
_BUILTIN_LIST: type[list[Any]] = list
_BUILTIN_RANGE = range
_BUILTIN_SET: type[set[Any]] = set
_BUILTIN_TUPLE: type[tuple[Any, ...]] = tuple
_BUILTIN_TYPE: Callable[[Any], type[Any]] = type
_BUILTIN_VALUE_ERROR: type[ValueError] = ValueError
_BUILTIN_LEN: Callable[[Any], int] = len
_NATIVE_UNIQUE_MIN_ROWS = 4_096
_RANGE_UNIQUE_MIN_ROWS = 4_096
_NATIVE_UNIQUE_PREFIX_SAMPLE = 128
_NATIVE_UNIQUE_SPREAD_SAMPLE = 128
_NATIVE_UNIQUE_CACHE_MAX_DISTINCT = 32
_UNIQUE_SAMPLE_REJECT = 0
_UNIQUE_SAMPLE_BASELINE = 1
_UNIQUE_SAMPLE_CACHED = 2
_UNIQUE_SAMPLE_IDENTITY_CACHED = 3
_UNIQUE_LOW_CARDINALITY_SAMPLES = frozenset(
    {_UNIQUE_SAMPLE_CACHED, _UNIQUE_SAMPLE_IDENTITY_CACHED}
)
_MISSING = object()
_LIST_ITERATOR_TYPE = _BUILTIN_TYPE(iter([]))
_TUPLE_ITERATOR_TYPE = _BUILTIN_TYPE(iter(()))
_RANGE_ITERATOR_TYPES = (
    _BUILTIN_TYPE(iter(_BUILTIN_RANGE(0))),
    _BUILTIN_TYPE(iter(_BUILTIN_RANGE(0, 1 << 100))),
)


def _sample_exact_i64(source: list[Any] | tuple[Any, ...]) -> int:
    """Classify one large representative exact-integer source without invoking protocols."""
    size = _BUILTIN_LEN(source)
    if size < _NATIVE_UNIQUE_MIN_ROWS:
        return _UNIQUE_SAMPLE_REJECT

    try:
        representatives: dict[int, Any] | None = _BUILTIN_DICT()
    except MemoryError:
        representatives = None
    duplicate_samples = 0
    identity_hits = 0
    prefix_count = min(_NATIVE_UNIQUE_PREFIX_SAMPLE, size)
    denominator = _NATIVE_UNIQUE_SPREAD_SAMPLE + 1
    sample_count = prefix_count + _NATIVE_UNIQUE_SPREAD_SAMPLE
    for position in _BUILTIN_RANGE(sample_count):
        index = (
            position
            if position < prefix_count
            else ((position - prefix_count + 1) * size) // denominator
        )
        try:
            value = source[index]
        except IndexError:
            return _UNIQUE_SAMPLE_REJECT
        if _BUILTIN_TYPE(value) not in (_BUILTIN_INT, _BUILTIN_BOOL):
            return _UNIQUE_SAMPLE_REJECT
        if representatives is not None:
            try:
                representative = representatives.get(value, _MISSING)
                if representative is _MISSING:
                    representatives[value] = value
                else:
                    duplicate_samples += 1
                    if representative is value:
                        identity_hits += 1
            except MemoryError:
                representatives = None
            else:
                if _BUILTIN_LEN(representatives) > _NATIVE_UNIQUE_CACHE_MAX_DISTINCT:
                    representatives = None
    if representatives is None:
        return _UNIQUE_SAMPLE_BASELINE
    if duplicate_samples and identity_hits * 4 >= duplicate_samples * 3:
        return _UNIQUE_SAMPLE_IDENTITY_CACHED
    return _UNIQUE_SAMPLE_CACHED


_NativeUniqueEndpoint = Callable[
    [list[Any], Iterator[Any]],
    tuple[Any | None, bool] | None,
]


def _select_unique_endpoint(
    sample: int,
    baseline: _NativeUniqueEndpoint,
    cached: _NativeUniqueEndpoint | None,
    identity_cached: _NativeUniqueEndpoint | None,
) -> tuple[_NativeUniqueEndpoint, str]:
    """Select the narrowest endpoint proven by one live post-open sample."""
    if sample == _UNIQUE_SAMPLE_IDENTITY_CACHED and identity_cached is not None:
        return identity_cached, "unique_i64_exact_prefix_identity_cached"
    if sample in _UNIQUE_LOW_CARDINALITY_SAMPLES and cached is not None:
        return cached, "unique_i64_exact_prefix_cached"
    return baseline, "unique_i64_exact_prefix"


def _seeded_unique_suffix(
    iterator: Iterator[Any],
    hashable: set[Any],
    hashable_order: list[Any],
) -> Iterator[Any]:
    """Resume canonical keyless uniqueness inside a PEP 479 generator boundary."""
    unhashable: list[Any] = []
    for item in iterator:
        wrapped = (
            item
            if type(item) is int or type(item) is str
            else _sync_ops._UniqueKey(item)
        )
        try:
            if wrapped in hashable:
                continue
        except _sync_ops._UniqueHashFailure:
            is_hashable = False
        else:
            if unhashable:
                live_any = cast(
                    Callable[[object], bool], _resolved_unique_binding("any")
                )
                if live_any(seen == item for seen in unhashable):
                    continue
            try:
                hashable.add(wrapped)
            except _sync_ops._UniqueHashFailure:
                is_hashable = False
            else:
                is_hashable = True
        if is_hashable:
            hashable_order.append(item)
        else:
            live_any = cast(Callable[[object], bool], _resolved_unique_binding("any"))
            if live_any(item == seen for seen in unhashable) or (
                hashable_order and live_any(item == seen for seen in hashable_order)
            ):
                continue
            unhashable.append(item)
        yield item


def _append_unique_suffix(output: list[Any], iterator: Iterator[Any]) -> None:
    """Seed the canonical hashable state, then append a mixed suffix once."""
    hashable: set[Any] = _BUILTIN_SET(output)
    unique = _seeded_unique_suffix(iterator, hashable, list(output))
    try:
        output.extend(unique)
    finally:
        cast(Any, unique).close()


def _materialize_range_unique(
    physical: PhysicalPlan,
    pipeline: Pipeline,
) -> list[Any]:
    """Consume a proven range iterator directly because every emitted integer is distinct."""
    from fpstreams.engine.runtime.report import _record_direct_strategy

    output: list[Any] = []
    with QueryRuntime() as runtime:
        try:
            source_iterator = pipeline.source.open()
        except StopIteration as error:
            raise RuntimeError("generator raised StopIteration") from error
        closed_by_context = False
        active_error: BaseException | None = None
        try:
            if _BUILTIN_TYPE(source_iterator) in _RANGE_ITERATOR_TYPES:
                output.extend(source_iterator)
            else:
                with open_operations(
                    source_iterator, pipeline.operations, runtime=runtime
                ) as iterator:
                    closed_by_context = True
                    output.extend(iterator)
            _record_direct_strategy(
                physical,
                "python_direct",
                "an exact range iterator is already distinct and was materialized without hashing",
            )
            return output
        except BaseException as error:
            active_error = error
            output.clear()
            raise
        finally:
            if not closed_by_context:
                close_iterators((source_iterator,), active_error=active_error)


def _direct_unique_plan_is_eligible(
    physical: PhysicalPlan,
    pipeline: Pipeline,
) -> bool:
    """Recognize one automatic operation-free retained-source plan."""
    return (
        physical.root is None
        and physical.parallel is None
        and _BUILTIN_TYPE(pipeline.engine) is str
        and pipeline.engine == "auto"
        and physical.source is pipeline.source
        and _BUILTIN_TYPE(pipeline.source) is Source
    )


def _single_keyless_unique(
    physical: PhysicalPlan,
    pipeline: Pipeline,
) -> tuple[tuple[Any, ...], UniqueOp] | None:
    """Return the sole canonical keyless unique operation, if present."""
    operations = operations_from_physical_nodes(physical.nodes)
    raw_operation = operations[0] if _BUILTIN_LEN(operations) == 1 else None
    if (
        _BUILTIN_TYPE(operations) is not _BUILTIN_TUPLE
        or _BUILTIN_LEN(operations) != 1
        or _BUILTIN_TYPE(raw_operation) is not UniqueOp
        or _BUILTIN_LEN(pipeline.operations) != 1
        or raw_operation is not pipeline.operations[0]
    ):
        return None
    operation = cast(UniqueOp, raw_operation)
    return None if operation.key is not None else (operations, operation)


def _native_unique_payload_is_eligible(payload: Any) -> bool:
    """Return whether the compiler selected the retained exact-i64 unique sink."""
    if payload is None or payload.arrow_prefix is not None:
        return False
    decision = payload.native_decision
    return decision is not None and (
        decision.engine == "native"
        or decision.reason == _AUTO_I64_EXTERNAL_IDENTITY_REASON
    )


def _try_range_unique(
    retained: Any,
    physical: PhysicalPlan,
    pipeline: Pipeline,
) -> tuple[bool, list[Any] | None] | None:
    """Handle an exact range, or return None when another source path should decide."""
    if _BUILTIN_TYPE(retained) is not _BUILTIN_RANGE:
        return None
    if _BUILTIN_LEN(cast(range, retained)) < _RANGE_UNIQUE_MIN_ROWS:
        return False, None
    return True, _materialize_range_unique(
        physical,
        pipeline,
    )


def _load_native_unique_endpoints() -> (
    tuple[
        _NativeUniqueEndpoint,
        _NativeUniqueEndpoint | None,
        _NativeUniqueEndpoint | None,
    ]
    | None
):
    """Resolve optional native endpoints without making the direct sink mandatory."""
    try:
        from fpstreams import _native
    except ImportError:
        return None
    raw_baseline = getattr(_native, "unique_i64_exact_prefix", None)
    if not callable(raw_baseline):
        return None
    raw_cached = getattr(_native, "unique_i64_exact_prefix_cached", None)
    raw_identity = getattr(_native, "unique_i64_exact_prefix_identity_cached", None)
    return (
        cast(_NativeUniqueEndpoint, raw_baseline),
        cast(
            _NativeUniqueEndpoint | None, raw_cached if callable(raw_cached) else None
        ),
        cast(
            _NativeUniqueEndpoint | None,
            raw_identity if callable(raw_identity) else None,
        ),
    )


def try_direct_unique_list(
    physical: PhysicalPlan,
    pipeline: Pipeline | None,
) -> tuple[bool, list[Any] | None]:
    """Push one large stable integer distinct sink into Rust."""
    from fpstreams.engine.runtime.report import _record_direct_strategy

    if pipeline is None or not _direct_unique_plan_is_eligible(physical, pipeline):
        return False, None
    unique_plan = _single_keyless_unique(physical, pipeline)
    if unique_plan is None:
        return False, None
    operations, operation = unique_plan
    payload = physical.backend_payload
    retained = pipeline.source.retained_sequence()
    range_result = _try_range_unique(retained, physical, pipeline)
    if range_result is not None:
        return range_result
    if not _native_unique_payload_is_eligible(payload):
        return False, None
    if _BUILTIN_TYPE(retained) not in (_BUILTIN_LIST, _BUILTIN_TUPLE):
        return False, None
    source_values = cast(list[Any] | tuple[Any, ...], retained)
    if _BUILTIN_LEN(source_values) < _NATIVE_UNIQUE_MIN_ROWS:
        return False, None

    endpoints = _load_native_unique_endpoints()
    if endpoints is None:
        return False, None
    baseline_endpoint, cached_endpoint, identity_endpoint = endpoints
    output: list[Any] = []
    with QueryRuntime() as runtime:
        try:
            source_iterator = pipeline.source.open()
        except StopIteration as error:
            raise RuntimeError("generator raised StopIteration") from error
        active_error: BaseException | None = None
        try:
            sample = _sample_exact_i64(source_values)
            endpoint, endpoint_name = _select_unique_endpoint(
                sample,
                baseline_endpoint,
                cached_endpoint,
                identity_endpoint,
            )
            if (
                sample == _UNIQUE_SAMPLE_REJECT
                or _BUILTIN_TYPE(source_iterator)
                not in (_LIST_ITERATOR_TYPE, _TUPLE_ITERATOR_TYPE)
            ):
                with open_operations(
                    source_iterator, operations, runtime=runtime
                ) as iterator:
                    output.extend(iterator)
                return True, output

            native = endpoint(output, source_iterator)
            if native is None:
                # A native decline is guaranteed to happen before consuming the exact
                # iterator.  Reuse the source we already opened so free-threaded builds and
                # optional older endpoints do not invoke a reiterable source factory twice.
                with open_operations(
                    source_iterator, operations, runtime=runtime
                ) as iterator:
                    output.extend(iterator)
                _record_direct_strategy(
                    physical,
                    "python_direct",
                    "the optional Rust unique endpoint declined before consuming the opened source",
                )
                return True, output
            first_incompatible, completed = native
            if completed:
                _record_direct_strategy(
                    physical,
                    "rust_direct",
                    "retained exact integers were deduplicated by the Rust direct sink",
                )
                return True, output
            _record_direct_strategy(
                physical,
                "rust_python_hybrid",
                "a Rust-deduplicated integer prefix continued through Python",
            )
            remaining = prepend_boundary(first_incompatible, source_iterator)
            try:
                _append_unique_suffix(output, remaining)
            finally:
                cast(Any, remaining).close()
            return True, output
        except BaseException as error:
            active_error = error
            output.clear()
            raise
        finally:
            close_iterators((source_iterator,), active_error=active_error)
