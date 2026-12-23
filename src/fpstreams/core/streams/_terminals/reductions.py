"""Numeric terminal execution and aggregation helpers."""

from __future__ import annotations

import builtins
from collections.abc import Generator, Iterable, Iterator
from contextlib import contextmanager
from typing import Any, cast

from fpstreams.core.collecting.aggregate_program import (
    AggregationProgram,
)
from fpstreams.core.collecting.aggregation import (
    AggregationItems,
    finish_native_aggregations,
)
from fpstreams.core.collecting.program import run_collector_program
from fpstreams.core.streams._terminals import _iterator_starts_at_retained_sequence
from fpstreams.core.collecting.statistics import (
    _continue_compensated_mean,
    compensated_mean,
)
from fpstreams.engine.execution import execute, try_native_mean, try_native_statistics
from fpstreams.engine.execution.pipelines.physical import execute_physical
from fpstreams.engine.execution.pipelines.sync import open_operations
from fpstreams.engine.physical.plan import PhysicalPlan
from fpstreams.engine.planning.backends.native import EngineDecision
from fpstreams.engine.planning.model.logical import Pipeline
from fpstreams.engine.planning.model.source import Source
from fpstreams.engine.runtime._distinct import (
    dict_get,
    dict_set,
    reraise_key_type_error,
)
from fpstreams.engine.runtime.ownership.iterators import (
    close_iterators,
    closing_iterators,
)
from fpstreams.engine.runtime.report import _record_direct_strategy
from fpstreams.errors import EmptyFlowError


_BUILTIN_TYPE = type
_LIST_ITERATOR_TYPE = type(iter([]))
_TUPLE_ITERATOR_TYPE = type(iter(()))
_RANGE_ITERATOR_TYPE = type(iter(range(0)))
_LONG_RANGE_ITERATOR_TYPE = type(iter(range(1 << 100, (1 << 100) + 1)))
_LIST_ITERATOR_LENGTH_HINT = _LIST_ITERATOR_TYPE.__length_hint__
_TUPLE_ITERATOR_LENGTH_HINT = _TUPLE_ITERATOR_TYPE.__length_hint__
_RANGE_ITERATOR_LENGTH_HINT = _RANGE_ITERATOR_TYPE.__length_hint__
_LONG_RANGE_ITERATOR_LENGTH_HINT = _LONG_RANGE_ITERATOR_TYPE.__length_hint__
_NATIVE_ITERATOR_MEAN_MIN_ROWS = 128


def _try_direct_numeric_iterator_mean(
    pipeline: Pipeline,
    iterator: Iterator[Any],
) -> tuple[bool, float | None, bool]:
    """Consume a callback-free exact prefix, then resume custom values in Python."""
    iterator_type = _BUILTIN_TYPE(iterator)
    try:
        if iterator_type is _LIST_ITERATOR_TYPE:
            estimated_rows = _LIST_ITERATOR_LENGTH_HINT(iterator)
        elif iterator_type is _TUPLE_ITERATOR_TYPE:
            estimated_rows = _TUPLE_ITERATOR_LENGTH_HINT(iterator)
        elif iterator_type is _RANGE_ITERATOR_TYPE:
            estimated_rows = _RANGE_ITERATOR_LENGTH_HINT(iterator)
        elif iterator_type is _LONG_RANGE_ITERATOR_TYPE:
            estimated_rows = _LONG_RANGE_ITERATOR_LENGTH_HINT(iterator)
        else:
            return False, None, False
    except OverflowError:
        return False, None, False
    if (
        estimated_rows < _NATIVE_ITERATOR_MEAN_MIN_ROWS
        or pipeline.engine != "auto"
    ):
        return False, None, False
    from fpstreams.engine.execution.native import execute_numeric_iterator_mean

    outcome = execute_numeric_iterator_mean(iterator)
    if outcome is None:
        return False, None, False
    status, count, total, compensation, boundary = outcome
    if status == 0:
        return True, (total + compensation) / count if count else None, False
    if status == 2:
        if boundary is None:
            raise RuntimeError("native iterator mean omitted its Python boundary")
        boundary_holder = [boundary]
        del outcome, boundary
        return (
            True,
            _continue_compensated_mean(
                iterator,
                count,
                total,
                compensation,
                boundary_holder,
            ),
            True,
        )
    if status == 3:
        return (
            True,
            _continue_compensated_mean(
                iterator,
                count,
                total,
                compensation,
            ),
            True,
        )
    raise RuntimeError(f"native iterator mean returned unknown status {status}")


def _run_opened_auto_numeric_mean(
    pipeline: Pipeline,
    native_decision: EngineDecision | None,
    arrow_prefix: Any | None = None,
) -> tuple[float | None, str, str]:
    """Open the live source once, then use Rust only when that iterator proves retained data."""
    source_iterator = pipeline.source.open()
    if type(pipeline.source) is Source:
        retained = pipeline.source.retained_sequence()
        if type(retained) in (list, tuple, range):
            retained_sequence = cast(list[Any] | tuple[Any, ...] | range, retained)
        else:
            retained_sequence = None
        retained_iterator_matches = (
            retained_sequence is not None
            and _iterator_starts_at_retained_sequence(source_iterator, retained_sequence)
        )
        from fpstreams.data.tabular.adapters.numpy import (
            guarded_numpy_f64_column,
            guarded_numpy_i64_column,
        )

        native_kind = (
            native_decision.program.kind
            if native_decision is not None and native_decision.program is not None
            else None
        )
        numpy_source_matches = retained_sequence is None and (
            (
                native_kind == "i64"
                and guarded_numpy_i64_column(pipeline.source) is not None
            )
            or (
                native_kind == "f64"
                and guarded_numpy_f64_column(pipeline.source) is not None
            )
        )
        if (
            (retained_iterator_matches or numpy_source_matches)
        ):
            try:
                native, result = try_native_mean(pipeline, decision=native_decision)
            except BaseException as error:
                close_iterators((source_iterator,), active_error=error)
                raise
            if native:
                close_iterators((source_iterator,))
                return (
                    result,
                    "rust_direct",
                    "the live source opened before its proven numeric storage was reduced in Rust",
                )
        if arrow_prefix is not None:
            from fpstreams.data.tabular.adapters.arrow import guarded_arrow_mean_source
            from fpstreams.engine.execution.arrow import try_arrow_numeric_field_mean

            if (
                guarded_arrow_mean_source(pipeline.source) is not None
            ):
                try:
                    handled, result = try_arrow_numeric_field_mean(
                        pipeline, arrow_prefix
                    )
                except BaseException as error:
                    close_iterators((source_iterator,), active_error=error)
                    raise
                if handled:
                    close_iterators((source_iterator,))
                    return (
                        result,
                        "arrow_direct",
                        "the live source opened before a compensated Arrow column reduction",
                    )

    with open_operations(source_iterator, pipeline.operations) as iterator:
        handled, result, hybrid = _try_direct_numeric_iterator_mean(
            pipeline, iterator
        )
        if handled:
            return (
                result,
                "rust_python_hybrid" if hybrid else "rust_direct",
                (
                    "a callback-free numeric prefix continued through the canonical Python "
                    "compensated mean loop"
                    if hybrid
                    else "the opened numeric iterator was reduced by a callback-free "
                    "compensated Rust loop"
                ),
            )
        return (
            compensated_mean(iterator),
            "python_direct",
            "the live opened source required the canonical Python compensated mean loop",
        )


def _sum_python_pipeline(pipeline: Pipeline, start: Any) -> Any:
    """Reduce a Python iterator chain in CPython's C loop under query-scoped ownership."""
    with open_operations(
        pipeline.source.open(),
        pipeline.operations,
        fuse_callable_map_filter=True,
    ) as iterator:
        return builtins.sum(iterator, start)


@contextmanager
def _open_python_pipeline_values(
    pipeline: Pipeline,
) -> Generator[Iterator[Any], None, None]:
    with open_operations(pipeline.source.open(), pipeline.operations) as iterator:
        yield iterator


@contextmanager
def _open_terminal_values(
    physical: PhysicalPlan | None, pipeline: Pipeline | None
) -> Generator[Iterator[Any], None, None]:
    if physical is None:
        if pipeline is None:
            raise RuntimeError("direct terminal plan is missing its canonical pipeline")
        with _open_python_pipeline_values(pipeline) as iterator:
            yield iterator
        return

    payload = physical.backend_payload
    if physical.root is not None or (
        payload is not None and payload.arrow_prefix is not None
    ):
        if payload is not None and payload.arrow_prefix is not None:
            _record_direct_strategy(
                physical,
                "arrow_direct",
                "the planner executed a proven Arrow prefix without Python row iteration",
            )
        iterator = execute_physical(physical)
    elif pipeline is None:
        raise RuntimeError("linear terminal plan is missing its canonical pipeline")
    elif pipeline.engine != "native":
        with _open_python_pipeline_values(pipeline) as iterator:
            yield iterator
        return
    else:
        iterator = execute(pipeline, auto_native=False)
    with closing_iterators((iterator,)):
        yield iterator


def _run_statistics_aggregations(
    pipeline: Pipeline,
    items: AggregationItems,
    program: AggregationProgram,
    native_decision: EngineDecision | None,
) -> dict[str, Any]:
    """Run one statistics snapshot or enter the canonical collectors once."""
    native, statistics = try_native_statistics(pipeline, decision=native_decision)
    if native:
        if statistics is None:
            raise RuntimeError("native statistics result is missing")
        count, mean, squared_deviations = statistics
        return finish_native_aggregations(
            items,
            (
                count,
                0,
                None,
                None,
                None,
                None,
                mean,
                squared_deviations,
            ),
        )
    # A rejected or failed statistics attempt may already have touched
    # conversion protocols. Do not observe user state through another ABI.
    return run_collector_program(
        execute(pipeline, auto_native=False), program.collectors
    )


def _run_mean_only_aggregations(
    physical: PhysicalPlan,
    pipeline: Pipeline,
    items: AggregationItems,
    program: AggregationProgram,
    native_decision: EngineDecision | None,
) -> dict[str, Any]:
    """Run repeated mean aggregators without bypassing automatic source-open semantics."""
    if (
        pipeline.engine == "auto"
        and physical.parallel is None
        and pipeline.parallel is None
    ):
        payload = physical.backend_payload
        arrow_prefix = payload.arrow_prefix if payload is not None else None
        result, strategy, reason = _run_opened_auto_numeric_mean(
            pipeline,
            native_decision,
            arrow_prefix,
        )
        _record_direct_strategy(physical, strategy, reason)
        return {name: result for name, _aggregation in items}
    if pipeline.engine == "native":
        native, result = try_native_mean(pipeline, decision=native_decision)
        if native:
            return {name: result for name, _aggregation in items}
    return run_collector_program(
        execute(pipeline, auto_native=False), program.collectors
    )


def _minmax_python_values(iterator: Iterator[Any]) -> tuple[Any, Any]:
    """Compare keyless values directly while their caller retains iterator ownership."""
    try:
        minimum = maximum = next(iterator)
    except StopIteration:
        raise EmptyFlowError("minmax() requires at least one item") from None
    for item in iterator:
        if item < minimum:
            minimum = item
        if item > maximum:
            maximum = item
    return minimum, maximum


@contextmanager
def _open_frequency_values(
    physical: PhysicalPlan,
    pipeline: Pipeline | None,
    *,
    direct_range: bool,
    has_key: bool,
) -> Generator[Iterator[Any], None, None]:
    """Preserve key callbacks before reading later inputs in automatic linear plans."""
    if (
        has_key
        and pipeline is not None
        and pipeline.engine == "auto"
        and physical.root is None
        and physical.parallel is None
    ):
        with _open_python_pipeline_values(pipeline) as iterator:
            _record_direct_strategy(
                physical,
                "python_frequency",
                "Python frequency counting preserves key callbacks before later input reads",
            )
            yield iterator
        return

    payload = physical.backend_payload
    python_selected = (
        physical.root is None
        and physical.parallel is None
        and pipeline is not None
        and payload is not None
        and payload.arrow_prefix is None
        and payload.native_decision is not None
        and payload.native_decision.engine == "python"
    )
    if direct_range or python_selected:
        with _open_terminal_values(physical, pipeline) as iterator:
            yield iterator
        return

    with _open_terminal_values(physical, pipeline) as iterator:
        yield iterator


def _update_identity_frequency_counts(
    values: Iterable[Any],
    counts: dict[Any, int],
) -> dict[Any, int]:
    for selected in values:
        try:
            count = dict_get(counts, selected, 0)
        except TypeError:
            reraise_key_type_error(selected, "reduce_by() keys must be hashable")
        dict_set(counts, selected, count + 1)
    return counts


def _try_native_identity_frequencies(
    pipeline: Pipeline | None,
    physical: PhysicalPlan | None = None,
) -> tuple[bool, dict[Any, int] | None]:
    """Count retained builtin keys without observing custom key protocols."""
    if (
        pipeline is None
        or pipeline.engine == "python"
        or pipeline.operations
        or type(source := pipeline.source.native_data) not in (list, tuple)
    ):
        return False, None
    try:
        from fpstreams import _native
    except ImportError:
        return False, None

    kernel = getattr(_native, "frequencies_i64_exact", None)
    if kernel is None:
        return False, None
    result = kernel(source)
    if result is None:
        return False, None
    if type(result) is dict:
        _record_direct_strategy(
            physical, "rust_direct", "native integer frequency counting completed"
        )
        return True, result
    counts, remainder = cast(tuple[dict[Any, int], Iterator[Any]], result)
    continue_native = getattr(_native, "frequencies_exact_prefix", None)
    if continue_native is not None:
        outcome = continue_native(counts, remainder)
        if outcome is not None:
            boundary, exhausted = outcome
            if exhausted:
                _record_direct_strategy(
                    physical,
                    "rust_direct",
                    "native frequency counting completed for exact builtin keys",
                )
                return True, counts
            remainder = _prepend_frequency_boundary(boundary, remainder)
            del boundary, outcome
    counts = _update_identity_frequency_counts(remainder, counts)
    _record_direct_strategy(
        physical,
        "python_frequency",
        "Python counting completed after the native frequency prefix",
    )
    return True, counts


def _prepend_frequency_boundary(first: Any, remainder: Iterator[Any]) -> Iterator[Any]:
    """Pass a native boundary to Python once, retaining normal loop-variable lifetimes."""
    yield first
    del first
    yield from remainder


def _try_numpy_frequency_iterator(
    iterator: Iterator[Any],
    physical: PhysicalPlan,
    pipeline: Pipeline | None,
) -> dict[Any, int] | None:
    """Count a selected NumPy stream through its existing runtime-owned generator."""
    payload = physical.backend_payload
    if (
        pipeline is None
        or pipeline.engine != "auto"
        or pipeline.operations
        or physical.root is not None
        or physical.parallel is not None
        or payload is None
        or payload.arrow_prefix is not None
        or payload.native_decision is None
        or payload.native_decision.engine != "native"
    ):
        return None
    from fpstreams.data.tabular.adapters.numpy import NumpyColumnSource

    if type(pipeline.source.native_data) is not NumpyColumnSource:
        return None
    try:
        from fpstreams import _native
    except ImportError:
        return None
    kernel = getattr(_native, "frequencies_iter_prefix", None)
    if kernel is None or (outcome := kernel(iterator)) is None:
        return None
    counts, boundary, exhausted = outcome
    if exhausted:
        _record_direct_strategy(
            physical,
            "rust_direct",
            "native frequency counting consumed the selected NumPy iterator",
        )
        return cast(dict[Any, int], counts)
    remainder = _prepend_frequency_boundary(boundary, iterator)
    del boundary, outcome
    counts = _update_identity_frequency_counts(remainder, counts)
    _record_direct_strategy(
        physical,
        "python_frequency",
        "Python counting completed after the native iterator prefix",
    )
    return counts
