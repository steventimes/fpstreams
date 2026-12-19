"""Terminal operations shared by synchronous Flow instances."""

from __future__ import annotations

import builtins
import csv
import dis as _dis
import heapq
import json
import math
import operator
import os
import sys as _sys
from collections import Counter, deque
from collections.abc import Callable, Generator, Iterable, Iterator, Mapping
from contextlib import AbstractContextManager, contextmanager
from numbers import Real
from time import perf_counter_ns
from typing import Any, Generic, Literal, TypeVar, cast, overload

import fpstreams
from fpstreams.core.collecting.aggregate_program import (
    AggregationProgram,
    NativeAggregateField,
    NativeAggregateMask,
    compile_aggregations,
    native_mean_only,
)
from fpstreams.core.collecting.aggregation import (
    AggregationItems,
    finish_native_aggregations,
    prepare_aggregations,
)
from fpstreams.core.collecting.collector import (
    Collector,
    prepare_collectors,
    run_collectors,
)
from fpstreams.core.collecting.program import run_collector_program
from fpstreams.core.collecting.statistics import (
    OnlineStatistics,
    StatisticsSnapshot,
    _continue_compensated_mean,
    compensated_mean,
    std_from,
    validate_ddof,
    variance_from,
)
from fpstreams.core.expressions.scalar import Expr, FExpr
from fpstreams.core.expressions.selectors import Selector, compile_selector
from fpstreams.core.primitives.result import Err, Ok
from fpstreams.core.streams import _terminals as _flow_materialize
from fpstreams.core.streams._terminals import (
    _canonical_python_materializer as _canonical_python_materializer,
    _direct_python_scalar_loop as _direct_python_scalar_loop,
    _open_direct_python_scalar_values as _open_direct_python_scalar_values,
    _try_direct_arrow_list as _try_direct_arrow_list,
    _try_direct_numpy_list as _try_direct_numpy_list,
    _try_direct_python_scalar_sum as _try_direct_python_scalar_sum,
    reductions as _flow_reductions,
    structural as _flow_structural_list,
)
from fpstreams.core.streams._terminals.reductions import (
    _minmax_python_values as _minmax_python_values,
    _prepend_frequency_boundary as _prepend_frequency_boundary,
    _update_identity_frequency_counts as _update_identity_frequency_counts,
)
from fpstreams.data.io_safety import (
    _closing_output_writer,
    _resolve_output_atomic,
    output_path,
    spreadsheet_safe_cell,
)
from fpstreams.engine.execution import (
    exact_count,
    execute,
    try_native_aggregate,
    try_native_materialize,
    try_native_mean,
    try_native_statistics,
    try_native_terminal,
)
from fpstreams.engine.execution.pipelines.physical import execute_physical
from fpstreams.engine.execution.pipelines.sync import open_operations
from fpstreams.engine.physical.plan import PhysicalPlan
from fpstreams.engine.planning.backends.native import (
    _AUTO_THRESHOLD as _NATIVE_AUTO_THRESHOLD,
    EngineDecision,
    TerminalName,
)
from fpstreams.engine.planning.compilation.compiler import compile_query
from fpstreams.engine.planning.model.logical import (
    Pipeline,
    Query,
    SourceNode,
    linear_pipeline,
)
from fpstreams.engine.planning.model.source import (
    _CANONICAL_RETAINED_SEQUENCE,
    _CANONICAL_SOURCE_CLAIM,
    _CANONICAL_SOURCE_CLAIM_CODE,
    _CANONICAL_SOURCE_CURRENT_EXACT_SIZE,
    _CANONICAL_SOURCE_CURRENT_EXACT_SIZE_CODE,
    _CANONICAL_SOURCE_NATIVE_DATA,
    _CANONICAL_SOURCE_OPEN,
    _CANONICAL_SOURCE_OPEN_CODE,
    _CANONICAL_SOURCE_OPEN_NATIVE,
    _CANONICAL_SOURCE_OPEN_NATIVE_CODE,
    Source,
    _function_code as _function_code_no_audit,
)
from fpstreams.engine.planning.model.sync import DropOp, Operation, SortOp, TakeOp
from fpstreams.engine.runtime import failpoints as _failpoints
from fpstreams.engine.runtime._distinct import (
    dict_get,
    dict_set,
    reraise_key_type_error,
)
from fpstreams.engine.runtime.failpoints import has_active_failpoints
from fpstreams.engine.runtime.ownership.iterators import closing_iterators
from fpstreams.engine.runtime.report import (
    ExecutionResult,
    _record_direct_strategy,
    _record_sync_plan,
    _start_recording,
    _stop_recording,
)
from fpstreams.errors import BufferLimitError, EmptyFlowError

T = TypeVar("T")
R = TypeVar("R")
C = TypeVar("C")
S = TypeVar("S")
_MISSING = object()
_BUILTIN_LIST: type[list[Any]] = builtins.list
_BUILTIN_INT = builtins.int
_BUILTIN_MAX = builtins.max
_BUILTIN_MIN = builtins.min
_BUILTIN_TUPLE: type[tuple[Any, ...]] = builtins.tuple
_BUILTIN_SET: type[set[Any]] = builtins.set
_BUILTIN_TYPE = builtins.type
_BUILTIN_ITER = builtins.iter
_BUILTIN_SORTED = builtins.sorted
_LIST_ITERATOR_TYPE: type[Iterator[Any]] = type(iter([]))
_TUPLE_ITERATOR_TYPE: type[Iterator[Any]] = type(iter(()))
_RANGE_ITERATOR_TYPE: type[Iterator[Any]] = type(iter(range(0)))
_LONG_RANGE_ITERATOR_TYPE: type[Iterator[Any]] = type(
    iter(range(1 << 100, (1 << 100) + 1))
)
_LIST_ITERATOR_LENGTH_HINT = cast(
    Callable[[Iterator[Any]], int],
    vars(_LIST_ITERATOR_TYPE)["__length_hint__"],
)
_TUPLE_ITERATOR_LENGTH_HINT = cast(
    Callable[[Iterator[Any]], int],
    vars(_TUPLE_ITERATOR_TYPE)["__length_hint__"],
)
_RANGE_ITERATOR_LENGTH_HINT = cast(
    Callable[[Iterator[Any]], int],
    vars(_RANGE_ITERATOR_TYPE)["__length_hint__"],
)
_LONG_RANGE_ITERATOR_LENGTH_HINT = cast(
    Callable[[Iterator[Any]], int],
    vars(_LONG_RANGE_ITERATOR_TYPE)["__length_hint__"],
)


def _resolve_load_global(
    global_namespace: dict[str, Any],
    builtin_namespace: dict[str, Any],
    name: str,
) -> Any:
    """Resolve one function global with CPython's globals-before-builtins order."""
    if name in global_namespace:
        return global_namespace[name]
    return builtin_namespace[name]


_READ_FUNCTION_CODE = cast(Callable[[Any], Any], _function_code_no_audit)
_CANONICAL_COMPILE_QUERY = compile_query
_CANONICAL_COMPILE_QUERY_CODE = compile_query.__code__
_CANONICAL_FAILPOINT_HIT = _failpoints.hit
_CANONICAL_FAILPOINT_HIT_CODE = _READ_FUNCTION_CODE(_failpoints.hit)
_CANONICAL_HAS_ACTIVE_FAILPOINTS = has_active_failpoints
_CANONICAL_HAS_ACTIVE_FAILPOINTS_CODE = _READ_FUNCTION_CODE(has_active_failpoints)
_CANONICAL_TRY_NATIVE_TERMINAL = try_native_terminal
_CANONICAL_TRY_NATIVE_TERMINAL_CODE = try_native_terminal.__code__
_CANONICAL_COMPENSATED_MEAN = compensated_mean
_CANONICAL_COMPENSATED_MEAN_CODE = _READ_FUNCTION_CODE(compensated_mean)
_CANONICAL_CONTINUE_COMPENSATED_MEAN = _continue_compensated_mean
_CANONICAL_CONTINUE_COMPENSATED_MEAN_CODE = _READ_FUNCTION_CODE(
    _continue_compensated_mean
)
_CANONICAL_RETAINED_SEQUENCE_CODE = _READ_FUNCTION_CODE(_CANONICAL_RETAINED_SEQUENCE)
_CANONICAL_SOURCE_FACTORY_IS_PRISTINE = Source._factory_is_pristine
_CANONICAL_SOURCE_FACTORY_IS_PRISTINE_CODE = _READ_FUNCTION_CODE(
    _CANONICAL_SOURCE_FACTORY_IS_PRISTINE
)
_CANONICAL_SOURCE_NATIVE_DATA_GETTER = cast(Any, _CANONICAL_SOURCE_NATIVE_DATA).fget
_CANONICAL_SOURCE_NATIVE_DATA_GETTER_CODE = _READ_FUNCTION_CODE(
    _CANONICAL_SOURCE_NATIVE_DATA_GETTER
)
_CANONICAL_COMPENSATED_MEAN_GLOBALS = compensated_mean.__globals__
_CANONICAL_COMPENSATED_MEAN_BUILTINS = cast(Any, compensated_mean).__builtins__
_CANONICAL_MEAN_LOAD_GLOBAL_NAMES = tuple(
    dict.fromkeys(
        cast(str, instruction.argval)
        for instruction in _dis.get_instructions(_CANONICAL_COMPENSATED_MEAN_CODE)
        if instruction.opname == "LOAD_GLOBAL"
    )
)
_CANONICAL_MEAN_GLOBAL_BINDINGS = tuple(
    (
        name,
        _resolve_load_global(
            _CANONICAL_COMPENSATED_MEAN_GLOBALS,
            _CANONICAL_COMPENSATED_MEAN_BUILTINS,
            name,
        ),
    )
    for name in _CANONICAL_MEAN_LOAD_GLOBAL_NAMES
)
_CANONICAL_MEAN_MATH = cast(
    Any,
    dict(_CANONICAL_MEAN_GLOBAL_BINDINGS)["math"],
)
_CANONICAL_MEAN_MATH_DICT = cast(dict[str, Any], _CANONICAL_MEAN_MATH.__dict__)
_CANONICAL_MEAN_ISFINITE = _CANONICAL_MEAN_MATH_DICT["isfinite"]
_FLOW_TERMINALS_GLOBALS = globals()
_CANONICAL_MEAN_NATIVE_BINDINGS = (
    *(
        (
            _CANONICAL_COMPENSATED_MEAN_GLOBALS,
            _CANONICAL_COMPENSATED_MEAN_BUILTINS,
            name,
            expected,
        )
        for name, expected in _CANONICAL_MEAN_GLOBAL_BINDINGS
    ),
    (
        _CANONICAL_MEAN_MATH_DICT,
        None,
        "isfinite",
        _CANONICAL_MEAN_ISFINITE,
    ),
    (
        _FLOW_TERMINALS_GLOBALS,
        _CANONICAL_COMPENSATED_MEAN_BUILTINS,
        "compensated_mean",
        _CANONICAL_COMPENSATED_MEAN,
    ),
    (
        _FLOW_TERMINALS_GLOBALS,
        _CANONICAL_COMPENSATED_MEAN_BUILTINS,
        "_continue_compensated_mean",
        _CANONICAL_CONTINUE_COMPENSATED_MEAN,
    ),
)
_CANONICAL_MEAN_FUNCTION_BINDINGS = (
    (
        "compensated_mean",
        _CANONICAL_COMPENSATED_MEAN,
        _CANONICAL_COMPENSATED_MEAN_CODE,
    ),
    (
        "_continue_compensated_mean",
        _CANONICAL_CONTINUE_COMPENSATED_MEAN,
        _CANONICAL_CONTINUE_COMPENSATED_MEAN_CODE,
    ),
)
_CANONICAL_MEAN_SOURCE_METHOD_BINDINGS = (
    ("open", _CANONICAL_SOURCE_OPEN, _CANONICAL_SOURCE_OPEN_CODE),
    (
        "open_native",
        _CANONICAL_SOURCE_OPEN_NATIVE,
        _CANONICAL_SOURCE_OPEN_NATIVE_CODE,
    ),
    ("_claim", _CANONICAL_SOURCE_CLAIM, _CANONICAL_SOURCE_CLAIM_CODE),
    (
        "retained_sequence",
        _CANONICAL_RETAINED_SEQUENCE,
        _CANONICAL_RETAINED_SEQUENCE_CODE,
    ),
    (
        "_factory_is_pristine",
        _CANONICAL_SOURCE_FACTORY_IS_PRISTINE,
        _CANONICAL_SOURCE_FACTORY_IS_PRISTINE_CODE,
    ),
)
_MINMAX_NATIVE_MASK = NativeAggregateMask(
    frozenset({NativeAggregateField.MINIMUM, NativeAggregateField.MAXIMUM})
).bits
_NATIVE_NUMPY_I64_MIN_ROWS = 4_096
_NATIVE_ITERATOR_MEAN_MIN_ROWS = 128
_I64_MIN = -(1 << 63)
_I64_MAX = (1 << 63) - 1
_REPORTABLE_SYNC_TERMINALS = frozenset(
    {
        "aggregate",
        "all",
        "any",
        "average",
        "bottom",
        "collect",
        "count",
        "count_by",
        "describe",
        "find",
        "find_index",
        "first",
        "fold_by",
        "fold_right",
        "for_each",
        "frequencies",
        "greatest",
        "index_of",
        "join",
        "last",
        "least",
        "max",
        "mean",
        "min",
        "minmax",
        "none",
        "nth",
        "partition",
        "partition_results",
        "reduce",
        "reduce_by",
        "reduce_right",
        "std",
        "sum",
        "summarize",
        "to_csv",
        "to_df",
        "to_json",
        "to_list",
        "to_np",
        "to_numpy",
        "to_pandas",
        "to_set",
        "to_tuple",
        "top",
        "variance",
    }
)


def _is_exact_i64(value: object) -> bool:
    return _BUILTIN_TYPE(value) is _BUILTIN_INT and _I64_MIN <= value <= _I64_MAX


def _compensated_mean_dependencies_are_live(
    _mean: Any = _CANONICAL_COMPENSATED_MEAN,
    _mean_globals: dict[str, Any] = _CANONICAL_COMPENSATED_MEAN_GLOBALS,
    _mean_builtins: dict[str, Any] = _CANONICAL_COMPENSATED_MEAN_BUILTINS,
    _bindings: tuple[tuple[str, object], ...] = _CANONICAL_MEAN_GLOBAL_BINDINGS,
    _math_dict: dict[str, Any] = _CANONICAL_MEAN_MATH_DICT,
    _isfinite: object = _CANONICAL_MEAN_ISFINITE,
    _key_error: type[KeyError] = builtins.KeyError,
) -> bool:
    """Return whether native code may bypass every live global used by the mean loop."""
    if (
        _mean.__globals__ is not _mean_globals
        or _mean.__builtins__ is not _mean_builtins
    ):
        return False
    try:
        for name, expected in _bindings:
            live = (
                _mean_globals[name] if name in _mean_globals else _mean_builtins[name]
            )
            if live is not expected:
                return False
    except _key_error:
        return False
    return _math_dict.get("isfinite") is _isfinite


@contextmanager
def _open_python_pipeline_values(
    pipeline: Pipeline,
) -> Generator[Iterator[Any], None, None]:
    """Open one linear Python plan inside the canonical generator boundary."""
    with open_operations(pipeline.source.open(), pipeline.operations) as iterator:
        yield iterator


@contextmanager
def _open_terminal_values(
    physical: PhysicalPlan | None, pipeline: Pipeline | None
) -> Generator[Iterator[Any], None, None]:
    """Open one iterator selected by a compiled plan or safe identity shortcut.

    A linear query can enter the compatibility Python loop after its scalar native
    attempt declines. A relational query has no equivalent linear view: it must
    execute the recursive physical root so joins and aggregates are not bypassed.
    """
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
        # The terminal has already attempted its selected native/Arrow route. Enter the
        # canonical Python operation chain directly instead of forwarding every item through
        # execute()'s generator frame; this matters for built-in reductions over large lists.
        with _open_python_pipeline_values(pipeline) as iterator:
            yield iterator
        return
    else:
        # Forced-native iteration remains an end-to-end contract even when the terminal itself
        # has an opaque callback that cannot be compiled into the scalar kernel.
        iterator = execute(pipeline, auto_native=False)
    with closing_iterators((iterator,)):
        yield iterator


def _canonical_mean_functions_are_live(
    _flow_globals: dict[str, Any] = _FLOW_TERMINALS_GLOBALS,
    _bindings: tuple[tuple[str, Any, Any], ...] = _CANONICAL_MEAN_FUNCTION_BINDINGS,
    _read_code: Callable[[Any], Any] = _READ_FUNCTION_CODE,
) -> bool:
    """Check every Python call boundary bypassed or resumed by native mean chunks."""
    for name, function, code in _bindings:
        if _flow_globals.get(name) is not function or _read_code(function) is not code:
            return False
    return True


def _canonical_mean_source_boundaries_are_live(
    _flow_globals: dict[str, Any] = _FLOW_TERMINALS_GLOBALS,
    _source_type: type[Source[Any]] = Source,
    _source_methods: tuple[
        tuple[str, Any, Any], ...
    ] = _CANONICAL_MEAN_SOURCE_METHOD_BINDINGS,
    _source_native_data: Any = _CANONICAL_SOURCE_NATIVE_DATA,
    _source_native_data_getter: Any = _CANONICAL_SOURCE_NATIVE_DATA_GETTER,
    _source_native_data_getter_code: Any = _CANONICAL_SOURCE_NATIVE_DATA_GETTER_CODE,
    _failpoint_module: Any = _failpoints,
    _failpoint_hit: Any = _CANONICAL_FAILPOINT_HIT,
    _failpoint_hit_code: Any = _CANONICAL_FAILPOINT_HIT_CODE,
    _active_failpoints: Any = _CANONICAL_HAS_ACTIVE_FAILPOINTS,
    _active_failpoints_code: Any = _CANONICAL_HAS_ACTIVE_FAILPOINTS_CODE,
    _read_code: Callable[[Any], Any] = _READ_FUNCTION_CODE,
) -> bool:
    """Check source opening and failpoint boundaries before an automatic native mean."""
    if (
        _flow_globals.get("Source") is not _source_type
        or _flow_globals.get("has_active_failpoints") is not _active_failpoints
        or _read_code(_active_failpoints) is not _active_failpoints_code
        or _flow_globals.get("_failpoints") is not _failpoint_module
        or cast(Any, _failpoint_module).has_active_failpoints is not _active_failpoints
        or cast(Any, _failpoint_module).hit is not _failpoint_hit
        or _read_code(_failpoint_hit) is not _failpoint_hit_code
    ):
        return False
    namespace = _source_type.__dict__
    if (
        namespace.get("native_data") is not _source_native_data
        or cast(Any, _source_native_data).fget is not _source_native_data_getter
        or _read_code(_source_native_data_getter) is not _source_native_data_getter_code
    ):
        return False
    for name, function, code in _source_methods:
        if namespace.get(name) is not function or _read_code(function) is not code:
            return False
    return True


def _auto_mean_fastpath_is_safe(
    _functions_are_live: Callable[[], bool] = _canonical_mean_functions_are_live,
    _source_boundaries_are_live: Callable[
        [], bool
    ] = _canonical_mean_source_boundaries_are_live,
    _dependencies_are_live: Callable[
        [], bool
    ] = _compensated_mean_dependencies_are_live,
) -> bool:
    """Protect every automatic mean shortcut with the canonical Python call boundary."""
    return (
        _functions_are_live()
        and _source_boundaries_are_live()
        and _dependencies_are_live()
    )


def _iterator_mean_continuation_is_safe(
    _failpoints_active: Callable[[], bool] = _CANONICAL_HAS_ACTIVE_FAILPOINTS,
    _mean_fastpath_is_safe: Callable[[], bool] = _auto_mean_fastpath_is_safe,
) -> bool:
    """Recheck callbacks and instrumentation before every native iterator chunk."""
    return not _failpoints_active() and _mean_fastpath_is_safe()


def _retained_identity_sequence(
    owner: Any,
    terminal: str,
    *arguments: Any,
) -> list[Any] | tuple[Any, ...] | range | None:
    """Return an exact identity sequence only when direct access is unobservable."""
    from fpstreams.core.streams.flow import (
        _CANONICAL_FLOW_DROP,
        _CANONICAL_FLOW_FIRST,
        _CANONICAL_FLOW_LAST,
        _CANONICAL_FLOW_TERMINAL_CONTEXT,
        Flow,
    )

    if type(owner) is not Flow:
        return None
    if (
        terminal == "last"
        and Flow._terminal_context is not _CANONICAL_FLOW_TERMINAL_CONTEXT
    ):
        return None
    if terminal == "nth":
        position = cast(int, arguments[0])
        if position >= 0 and (
            Flow.drop is not _CANONICAL_FLOW_DROP
            or Flow.first is not _CANONICAL_FLOW_FIRST
        ):
            return None
        if position == -1 and Flow.last is not _CANONICAL_FLOW_LAST:
            return None

    if (
        has_active_failpoints()
        or Source.__dict__.get("open") is not _CANONICAL_SOURCE_OPEN
        or Source.__dict__.get("retained_sequence") is not _CANONICAL_RETAINED_SEQUENCE
    ):
        return None
    pipeline = owner._uncompiled_python_identity_pipeline(
        owner._query(terminal, *arguments)
    )
    if pipeline is None or pipeline.parallel is not None or pipeline.operations:
        return None
    retained = pipeline.source.retained_sequence()
    if type(retained) not in (list, tuple, range):
        return None
    return cast(list[Any] | tuple[Any, ...] | range, retained)


def _try_direct_numpy_i64_extreme(
    owner: Any,
    terminal: str,
    key: Callable[[Any], Any] | None,
) -> tuple[bool, Any | None]:
    """Reduce one exact identity i64 ndarray before constructing a physical plan."""
    from fpstreams.core.streams.flow import (
        _CANONICAL_FLOW_COMPILED_TERMINAL_CONTEXT,
        _CANONICAL_FLOW_COMPILED_TERMINAL_CONTEXT_CODE,
        _CANONICAL_FLOW_NATIVE_DECISION,
        _CANONICAL_FLOW_NATIVE_DECISION_CODE,
        _CANONICAL_FLOW_QUERY,
        _CANONICAL_FLOW_QUERY_CODE,
        _CANONICAL_FLOW_TERMINAL_CONTEXT,
        _CANONICAL_FLOW_TERMINAL_CONTEXT_CODE,
        Flow,
    )

    if (
        key is not None
        or terminal not in {"min", "max"}
        or type(owner) is not Flow
        or Flow._query is not _CANONICAL_FLOW_QUERY
        or _CANONICAL_FLOW_QUERY.__code__ is not _CANONICAL_FLOW_QUERY_CODE
        or Flow._terminal_context is not _CANONICAL_FLOW_TERMINAL_CONTEXT
        or _CANONICAL_FLOW_TERMINAL_CONTEXT.__code__
        is not _CANONICAL_FLOW_TERMINAL_CONTEXT_CODE
        or Flow._compiled_terminal_context
        is not _CANONICAL_FLOW_COMPILED_TERMINAL_CONTEXT
        or _CANONICAL_FLOW_COMPILED_TERMINAL_CONTEXT.__code__
        is not _CANONICAL_FLOW_COMPILED_TERMINAL_CONTEXT_CODE
        or Flow._native_decision is not _CANONICAL_FLOW_NATIVE_DECISION
        or _CANONICAL_FLOW_NATIVE_DECISION.__code__
        is not _CANONICAL_FLOW_NATIVE_DECISION_CODE
        or globals().get("compile_query") is not _CANONICAL_COMPILE_QUERY
        or _CANONICAL_COMPILE_QUERY.__code__ is not _CANONICAL_COMPILE_QUERY_CODE
        or globals().get("has_active_failpoints")
        is not _CANONICAL_HAS_ACTIVE_FAILPOINTS
        or globals().get("try_native_terminal") is not _CANONICAL_TRY_NATIVE_TERMINAL
        or _CANONICAL_TRY_NATIVE_TERMINAL.__code__
        is not _CANONICAL_TRY_NATIVE_TERMINAL_CODE
        or (builtins.min if terminal == "min" else builtins.max)
        is not (_BUILTIN_MIN if terminal == "min" else _BUILTIN_MAX)
        or _failpoints.hit is not _CANONICAL_FAILPOINT_HIT
        or _CANONICAL_FAILPOINT_HIT.__code__ is not _CANONICAL_FAILPOINT_HIT_CODE
        or Source.__dict__.get("open") is not _CANONICAL_SOURCE_OPEN
        or _CANONICAL_SOURCE_OPEN.__code__ is not _CANONICAL_SOURCE_OPEN_CODE
        or Source.__dict__.get("open_native") is not _CANONICAL_SOURCE_OPEN_NATIVE
        or _CANONICAL_SOURCE_OPEN_NATIVE.__code__
        is not _CANONICAL_SOURCE_OPEN_NATIVE_CODE
        or Source.__dict__.get("_claim") is not _CANONICAL_SOURCE_CLAIM
        or _CANONICAL_SOURCE_CLAIM.__code__ is not _CANONICAL_SOURCE_CLAIM_CODE
        or Source.__dict__.get("current_exact_size")
        is not _CANONICAL_SOURCE_CURRENT_EXACT_SIZE
        or _CANONICAL_SOURCE_CURRENT_EXACT_SIZE.__code__
        is not _CANONICAL_SOURCE_CURRENT_EXACT_SIZE_CODE
        or _CANONICAL_HAS_ACTIVE_FAILPOINTS()
    ):
        return False, None
    logical = owner._logical_plan
    if (
        logical.engine != "auto"
        or logical.parallel is not None
        or type(logical.root) is not SourceNode
    ):
        return False, None

    from fpstreams.data.tabular.adapters.numpy import guarded_numpy_i64_column

    values = guarded_numpy_i64_column(logical.root.source)
    if values is None or values.size < _NATIVE_AUTO_THRESHOLD:
        return False, None
    reduced = values.min() if terminal == "min" else values.max()
    result = reduced.item()
    _record_direct_strategy(
        None,
        "numpy_direct",
        f"an exact identity NumPy int64 column used ndarray.{terminal}()",
    )
    return True, result


def _retained_identity_range(owner: Any) -> range | None:
    """Return a canonical Flow range without constructing a discarded query."""
    from fpstreams.core.streams.flow import _CANONICAL_FLOW_QUERY, Flow

    if (
        type(owner) is not Flow
        or Flow._query is not _CANONICAL_FLOW_QUERY
        or Flow.find_index is not FlowTerminalsMixin.find_index
        or has_active_failpoints()
        or Source.__dict__.get("open") is not _CANONICAL_SOURCE_OPEN
        or Source.__dict__.get("retained_sequence") is not _CANONICAL_RETAINED_SEQUENCE
    ):
        return None
    logical = owner._logical_plan
    root = logical.root
    if (
        logical.engine not in {"auto", "python"}
        or logical.parallel is not None
        or not isinstance(root, SourceNode)
        or type(root.source) is not Source
        or type(root.source.native_data) is not range
    ):
        return None
    retained = root.source.retained_sequence()
    return retained if type(retained) is range else None


def _iterator_starts_at_retained_sequence(
    iterator: Iterator[Any],
    source: list[Any] | tuple[Any, ...] | range,
) -> bool:
    """Prove an exact built-in iterator was opened over this retained source at offset zero."""
    source_type = type(source)
    iterator_type = type(iterator)
    expected_iterators: tuple[type[Iterator[Any]], ...]
    if source_type is list:
        expected_iterators = (_LIST_ITERATOR_TYPE,)
    elif source_type is tuple:
        expected_iterators = (_TUPLE_ITERATOR_TYPE,)
    else:
        expected_iterators = (_RANGE_ITERATOR_TYPE, _LONG_RANGE_ITERATOR_TYPE)
    if iterator_type not in expected_iterators:
        return False
    reduced = iterator.__reduce__()
    if type(reduced) is not tuple or len(reduced) != 3:
        return False
    constructor, arguments, offset = reduced
    if (
        constructor is not _BUILTIN_ITER
        or type(arguments) is not tuple
        or len(arguments) != 1
    ):
        return False
    remaining = arguments[0]
    if source_type is range:
        range_source = cast(range, source)
        return (
            type(remaining) is range
            and remaining.start == range_source.start
            and remaining.stop == range_source.stop
            and remaining.step == range_source.step
            and offset is None
        )
    return remaining is source and type(offset) is int and offset == 0


def _sum_python_pipeline(pipeline: Pipeline, start: Any) -> Any:
    """Reduce through the current Python operation opener under query ownership."""
    return _flow_reductions._sum_python_pipeline(
        pipeline,
        start,
        hooks=cast(_flow_reductions.NumericHooks, _sys.modules[__name__]),
    )


def _open_direct_python_materialize_values(
    pipeline: Pipeline, operations: tuple[Operation, ...]
) -> AbstractContextManager[Iterator[Any]]:
    """Preserve the live operation opener while a direct materializer owns the input."""
    return _flow_materialize._open_direct_python_materialize_values(
        pipeline,
        operations,
        hooks=cast(_flow_materialize.MaterializeHooks, _sys.modules[__name__]),
    )


def _materialize_opened_python_sort(
    source_iterator: Iterator[Any], operation: SortOp
) -> list[Any]:
    """Finish an opened sort through the current Python operation boundary."""
    return _flow_materialize._materialize_opened_python_sort(
        source_iterator,
        operation,
        hooks=cast(_flow_materialize.MaterializeHooks, _sys.modules[__name__]),
    )


def _try_direct_numeric_iterator_mean(
    pipeline: Pipeline,
    iterator: Iterator[Any],
) -> tuple[bool, float | None, bool]:
    """Consume a callback-free exact prefix, then resume custom values in Python."""
    return _flow_reductions._try_direct_numeric_iterator_mean(
        pipeline,
        iterator,
        hooks=cast(_flow_reductions.NumericHooks, _sys.modules[__name__]),
    )


def _run_opened_auto_numeric_mean(
    pipeline: Pipeline,
    native_decision: EngineDecision | None,
    arrow_prefix: Any | None = None,
) -> tuple[float | None, str, str]:
    """Open the live source once, then use Rust only when that iterator proves retained data."""
    return _flow_reductions._run_opened_auto_numeric_mean(
        pipeline,
        native_decision,
        arrow_prefix,
        hooks=cast(_flow_reductions.NumericHooks, _sys.modules[__name__]),
    )


def _run_statistics_aggregations(
    pipeline: Pipeline,
    items: AggregationItems,
    program: AggregationProgram,
    native_decision: EngineDecision | None,
) -> dict[str, Any]:
    """Run one statistics snapshot or enter the canonical collectors once."""
    return _flow_reductions._run_statistics_aggregations(
        pipeline,
        items,
        program,
        native_decision,
        hooks=cast(_flow_reductions.NumericHooks, _sys.modules[__name__]),
    )


def _run_mean_only_aggregations(
    physical: PhysicalPlan,
    pipeline: Pipeline,
    items: AggregationItems,
    program: AggregationProgram,
    native_decision: EngineDecision | None,
) -> dict[str, Any]:
    """Run repeated mean aggregators without bypassing automatic source-open semantics."""
    return _flow_reductions._run_mean_only_aggregations(
        physical,
        pipeline,
        items,
        program,
        native_decision,
        hooks=cast(_flow_reductions.NumericHooks, _sys.modules[__name__]),
    )


def _open_frequency_values(
    physical: PhysicalPlan,
    pipeline: Pipeline | None,
    *,
    direct_range: bool,
    has_key: bool,
) -> AbstractContextManager[Iterator[Any]]:
    """Preserve key callbacks before reading later inputs in automatic linear plans."""
    return _flow_reductions._open_frequency_values(
        physical,
        pipeline,
        direct_range=direct_range,
        has_key=has_key,
        hooks=cast(_flow_reductions.FrequencyHooks, _sys.modules[__name__]),
    )


def _try_native_identity_frequencies(
    pipeline: Pipeline | None,
    physical: PhysicalPlan | None = None,
) -> tuple[bool, dict[Any, int] | None]:
    """Count retained builtin keys without observing custom key protocols."""
    return _flow_reductions._try_native_identity_frequencies(
        pipeline,
        physical,
        hooks=cast(_flow_reductions.FrequencyHooks, _sys.modules[__name__]),
    )


def _try_numpy_frequency_iterator(
    iterator: Iterator[Any], physical: PhysicalPlan, pipeline: Pipeline | None
) -> dict[Any, int] | None:
    """Count a selected NumPy stream through its existing runtime-owned generator."""
    return _flow_reductions._try_numpy_frequency_iterator(
        iterator,
        physical,
        pipeline,
        hooks=cast(_flow_reductions.FrequencyHooks, _sys.modules[__name__]),
    )


def _try_direct_python_materialize(
    physical: PhysicalPlan,
    pipeline: Pipeline | None,
    target: str,
    materializer: Callable[[Iterable[Any]], Any],
) -> tuple[bool, Any | None]:
    """Drain one selected linear Python plan without executor forwarding."""
    return _flow_materialize._try_direct_python_materialize(
        physical,
        pipeline,
        target,
        materializer,
        hooks=cast(_flow_materialize.MaterializeHooks, _sys.modules[__name__]),
    )


def _try_direct_sort_list(
    physical: PhysicalPlan,
    pipeline: Pipeline | None,
) -> tuple[bool, list[Any] | None]:
    """Materialize one planner-selected direct Arrow or retained Python sort."""
    return _flow_materialize._try_direct_sort_list(
        physical,
        pipeline,
        hooks=cast(_flow_materialize.MaterializeHooks, _sys.modules[__name__]),
    )


class FlowTerminalsMixin(Generic[T]):
    """Terminal and reduction methods mixed into the public Flow class."""

    @property
    def _pipeline(self) -> Pipeline:
        """Return the canonical unopened linear view for backend selection."""
        raise NotImplementedError

    def _uncompiled_exact_count(self) -> int | None:
        """Return safe identity cardinality without constructing a physical plan."""
        raise NotImplementedError

    def _uncompiled_python_identity_pipeline(self, query: Query) -> Pipeline | None:
        """Return an identity auto/Python plan that does not require backend selection."""
        raise NotImplementedError

    def _query(self, name: str, *arguments: Any, **options: Any) -> Query:
        """Describe one terminal request without consuming the stream."""
        raise NotImplementedError

    def _terminal_context(
        self, name: str, *arguments: Any, **options: Any
    ) -> tuple[PhysicalPlan, Pipeline | None]:
        """Compile once and return a linear view only when the physical plan is linear."""
        return self._compiled_terminal_context(self._query(name, *arguments, **options))

    def _compiled_terminal_context(
        self, query: Query
    ) -> tuple[PhysicalPlan, Pipeline | None]:
        """Compile one already-constructed terminal query into its execution context."""
        physical = compile_query(query)
        _record_sync_plan(physical)
        if physical.root is not None:
            return physical, None
        return physical, linear_pipeline(query.logical)

    @staticmethod
    def _native_decision(physical: PhysicalPlan) -> Any:
        """Extract the compiler's native decision without allowing a reselection."""
        payload = physical.backend_payload
        if payload is None:
            return None
        return payload.native_decision

    def _try_native_materialize(
        self, physical: PhysicalPlan, pipeline: Pipeline | None, target: str
    ) -> tuple[bool, Any | None]:
        """Use the compiler's complete native decision only when no other route owns it."""
        payload = physical.backend_payload
        if (
            physical.root is not None
            or pipeline is None
            or payload is None
            or payload.arrow_prefix is not None
            or payload.native_decision is None
            or payload.native_decision.engine != "native"
        ):
            return False, None
        return try_native_materialize(pipeline, target, payload.native_decision)

    def run_with_report(
        self,
        terminal: str,
        /,
        *args: Any,
        **kwargs: Any,
    ) -> ExecutionResult[Any]:
        """Run one eager terminal normally and return its value with a read-only report.

        ``terminal`` names an existing eager method such as ``"to_list"`` or
        ``"sum"``. Lazy transformations and iteration are deliberately excluded.
        """
        if terminal not in _REPORTABLE_SYNC_TERMINALS:
            raise ValueError(f"{terminal!r} is not a reportable eager terminal")
        method = getattr(self, terminal)
        recorder, token = _start_recording(
            terminal,
            str(self._query("iterate").logical.engine),
        )
        started = perf_counter_ns()
        try:
            value = method(*args, **kwargs)
            return recorder.finish(value, perf_counter_ns() - started)
        finally:
            _stop_recording(token)

    def __iter__(self) -> Iterator[T]:
        """Yield items from the concrete Flow implementation."""
        raise NotImplementedError

    def _open(self) -> Any:
        """Return a context manager that closes the active pipeline iterator."""
        raise NotImplementedError

    def filter(self, predicate: Callable[[T], Any]) -> FlowTerminalsMixin[T]:
        """Build a lazy pipeline that keeps items satisfying `predicate`."""
        raise NotImplementedError

    def reject(self, predicate: Callable[[T], Any]) -> FlowTerminalsMixin[T]:
        """Build a lazy pipeline that drops items satisfying `predicate`."""
        raise NotImplementedError

    def drop(self, count: int) -> FlowTerminalsMixin[T]:
        """Build a lazy pipeline that skips the first `count` items."""
        raise NotImplementedError

    def to_list(self) -> list[T]:
        """Execute the pipeline and collect its items in a list.

        Returns:
            All emitted items in encounter order.
        """
        physical, pipeline = self._terminal_context("list")
        materializer = list
        if materializer is not _BUILTIN_LIST:
            return materializer(execute_physical(physical))
        if physical.root is not None:
            from fpstreams.engine.execution.relational import (
                try_direct_global_list,
                try_direct_group_list,
                try_native_record_join,
                try_retained_arrow_unique_join,
            )

            arrow_records = try_retained_arrow_unique_join(physical)
            if arrow_records is not None:
                _record_direct_strategy(
                    physical,
                    "arrow_direct",
                    "retained Arrow columns materialized the record join",
                )
                return cast(list[T], arrow_records)
            native_records = try_native_record_join(physical)
            if native_records is not None:
                _record_direct_strategy(
                    physical,
                    "rust_direct",
                    "guarded native record-join kernel returned the result",
                )
                return cast(list[T], native_records)
            direct_global, physical = try_direct_global_list(physical)
            if direct_global is not None:
                return cast(list[T], direct_global)
            direct_groups, physical = try_direct_group_list(physical)
            if direct_groups is not None:
                return cast(list[T], direct_groups)
        handled, value = _try_direct_sort_list(physical, pipeline)
        if handled:
            return cast(list[T], value)
        from fpstreams.engine.execution.arrays.numpy_prefix import try_numpy_prefix_list

        handled, value = try_numpy_prefix_list(self, physical, pipeline)
        if handled:
            return cast(list[T], value)
        handled, value = _try_direct_numpy_list(self, physical, pipeline)
        if handled:
            return cast(list[T], value)
        handled, value = _try_direct_arrow_list(physical, pipeline)
        if handled:
            return cast(list[T], value)
        handled, value = _flow_structural_list.try_direct_python_structural_list(
            physical,
            pipeline,
        )
        if handled:
            return cast("list[T]", value)
        handled, value = self._try_native_materialize(physical, pipeline, "list")
        if handled:
            return cast(list[T], value)
        handled, value = _try_direct_python_materialize(
            physical,
            pipeline,
            "list",
            materializer,
        )
        return (
            cast("list[T]", value)
            if handled
            else materializer(execute_physical(physical))
        )

    def to_tuple(self) -> tuple[T, ...]:
        """Execute the pipeline and collect its items in a tuple.

        Returns:
            All emitted items in encounter order as a tuple.
        """
        physical, pipeline = self._terminal_context("tuple")
        materializer = tuple
        if (
            materializer is _BUILTIN_TUPLE
            and pipeline is not None
            and pipeline.operations
            and type(pipeline.operations[0]) in (TakeOp, DropOp)
        ):
            handled, value = _flow_structural_list.try_direct_retained_sequence_window(
                physical,
                pipeline,
                "tuple",
            )
            if handled:
                return cast("tuple[T, ...]", value)
        handled, value = self._try_native_materialize(physical, pipeline, "tuple")
        if handled:
            return cast(tuple[T, ...], value)
        handled, value = _try_direct_python_materialize(
            physical,
            pipeline,
            "tuple",
            materializer,
        )
        return (
            cast("tuple[T, ...]", value)
            if handled
            else materializer(execute_physical(physical))
        )

    def to_set(self) -> set[T]:
        """Execute the pipeline and collect distinct hashable items.

        Returns:
            The distinct emitted items; every item must be hashable.
        """
        physical, pipeline = self._terminal_context("set")
        handled, value = self._try_native_materialize(physical, pipeline, "set")
        if handled:
            return cast(set[T], value)
        materializer = set
        handled, value = _try_direct_python_materialize(
            physical,
            pipeline,
            "set",
            materializer,
        )
        return (
            cast("set[T]", value)
            if handled
            else materializer(execute_physical(physical))
        )

    def to_pandas(self, columns: Iterable[str] | None = None) -> Any:
        """Execute the pipeline and build a pandas DataFrame.

        Args:
            columns: Optional column labels passed to `pandas.DataFrame`.

        Returns:
            A pandas `DataFrame` containing the emitted items.
        """
        try:
            import pandas as pd  # type: ignore[import-untyped]
        except ImportError:
            raise ImportError(
                "to_pandas() requires the 'data' extra: pip install fpstreams[data]"
            ) from None
        names = list(columns) if columns is not None else None
        return pd.DataFrame(self.to_list(), columns=names)

    to_df = to_pandas

    def to_numpy(self, dtype: Any = None) -> Any:
        """Execute the pipeline and build a NumPy array.

        Args:
            dtype: The optional NumPy data type used for the resulting array.

        Returns:
            A NumPy array containing the emitted items.
        """
        try:
            import numpy as np
        except ImportError:
            raise ImportError(
                "to_numpy() requires the 'data' extra: pip install fpstreams[data]"
            ) from None
        values = self.to_list()
        resolved_dtype = np.dtype(dtype) if dtype is not None else np.dtype(int)
        if (
            len(values) >= _NATIVE_NUMPY_I64_MIN_ROWS
            and resolved_dtype == np.dtype(np.int64)
            and resolved_dtype.isnative
            and _is_exact_i64(values[0])
            and _is_exact_i64(values[-1])
        ):
            try:
                from fpstreams import _native
            except ImportError:
                pass
            else:
                pack = getattr(_native, "pack_i64_exact_sequence", None)
                if callable(pack) and (packed := pack(values)) is not None:
                    return np.frombuffer(packed, dtype=resolved_dtype).copy()
        return np.asarray(values, dtype=resolved_dtype if dtype is not None else None)

    to_np = to_numpy

    def to_csv(
        self,
        path: str | os.PathLike[str],
        *,
        header: Iterable[str] | None = None,
        encoding: str = "utf-8",
        spreadsheet_safe: bool = False,
        atomic: bool = False,
        if_exists: Literal["replace", "error"] = "replace",
    ) -> None:
        """Execute the pipeline and stream its items to a CSV file.

        Args:
            path: Destination file, opened in text write mode.
            header: Optional header row. For mapping items, these names also select and order cells.
            encoding: Encoding used when opening the destination.
            spreadsheet_safe: Prefix formula-like string cells, including headers, so spreadsheet
                software treats them as text. Mapping keys used for lookup remain unchanged.
            atomic: Publish after the writer and source close successfully.
                Writing or source-cleanup failures preserve the old target.
                Exporting onto an identifiable source file always publishes
                atomically, even with ``atomic=False``; unidentifiable sources
                (opener callbacks, custom iterables) need explicit
                ``atomic=True`` for in-place use.
            if_exists: With atomic=True, replace the target or fail if it already exists.
        """
        columns = tuple(header) if header is not None else None
        atomic = _resolve_output_atomic(
            path,
            atomic=atomic,
            if_exists=if_exists,
            logical_root=getattr(self, "_logical_plan", None),
        )
        with (
            output_path(path, atomic=atomic, if_exists=if_exists) as destination,
            self._open() as iterator,
            _closing_output_writer(
                open(destination, "w", encoding=encoding, newline="")
            ) as handle,
        ):
            writer = csv.writer(handle, lineterminator="\n")
            if columns is not None:
                writer.writerow(
                    [spreadsheet_safe_cell(name) for name in columns]
                    if spreadsheet_safe
                    else columns
                )
            for item in iterator:
                values: Iterable[Any]
                if isinstance(item, Mapping):
                    values = (
                        [item.get(column) for column in columns]
                        if columns is not None
                        else item.values()
                    )
                elif isinstance(item, (list, tuple)):
                    values = item
                else:
                    values = (item,)
                writer.writerow(
                    [spreadsheet_safe_cell(value) for value in values]
                    if spreadsheet_safe
                    else values
                )

    def to_json(
        self,
        path: str | os.PathLike[str],
        *,
        encoding: str = "utf-8",
        ensure_ascii: bool = False,
        default: Callable[[Any], Any] | None = None,
        atomic: bool = False,
        if_exists: Literal["replace", "error"] = "replace",
    ) -> None:
        """Execute the pipeline and stream its items to one JSON array.

        Args:
            path: Destination file, replaced with one streamed JSON array.
            encoding: Encoding used when opening the destination.
            ensure_ascii: Whether JSON output escapes non-ASCII characters.
            default: Optional serializer called for objects the JSON encoder cannot handle.
            atomic: Publish after the writer and source close successfully.
                Writing or source-cleanup failures preserve the old target.
                Exporting onto an identifiable source file always publishes
                atomically, even with ``atomic=False``; unidentifiable sources
                (opener callbacks, custom iterables) need explicit
                ``atomic=True`` for in-place use.
            if_exists: With atomic=True, replace the target or fail if it already exists.
        """
        encoder = (
            json.JSONEncoder(ensure_ascii=ensure_ascii)
            if default is None
            else json.JSONEncoder(ensure_ascii=ensure_ascii, default=default)
        )
        atomic = _resolve_output_atomic(
            path,
            atomic=atomic,
            if_exists=if_exists,
            logical_root=getattr(self, "_logical_plan", None),
        )
        with (
            output_path(path, atomic=atomic, if_exists=if_exists) as destination,
            self._open() as iterator,
            _closing_output_writer(open(destination, "w", encoding=encoding)) as handle,
        ):
            handle.write("[")
            first = True
            for item in iterator:
                if not first:
                    handle.write(",")
                first = False
                for chunk in encoder.iterencode(item):
                    handle.write(chunk)
            handle.write("]")

    def to_jsonl(
        self,
        path: str | os.PathLike[str],
        *,
        encoding: str = "utf-8",
        ensure_ascii: bool = False,
        default: Callable[[Any], Any] | None = None,
        atomic: bool = False,
        if_exists: Literal["replace", "error"] = "replace",
    ) -> None:
        """Stream each item as one JSON value followed by a newline.

        Values may be scalars, sequences, or records. An empty flow writes an empty file.
        This terminal consumes the source once without collecting the output in memory.

        Args:
            path: Destination JSON Lines file.
            encoding: Encoding used when opening the destination.
            ensure_ascii: Whether JSON output escapes non-ASCII characters.
            default: Optional serializer called for objects the JSON encoder cannot handle.
            atomic: Publish after the writer and source close successfully.
                Writing or source-cleanup failures preserve the old target.
                Exporting onto an identifiable source file always publishes
                atomically, even with ``atomic=False``; unidentifiable sources
                (opener callbacks, custom iterables) need explicit
                ``atomic=True`` for in-place use.
            if_exists: With atomic=True, replace the target or fail if it already exists.
        """
        encoder = json.JSONEncoder(ensure_ascii=ensure_ascii, default=default)
        atomic = _resolve_output_atomic(
            path,
            atomic=atomic,
            if_exists=if_exists,
            logical_root=getattr(self, "_logical_plan", None),
        )
        with (
            output_path(path, atomic=atomic, if_exists=if_exists) as destination,
            self._open() as iterator,
            _closing_output_writer(open(destination, "w", encoding=encoding)) as handle,
        ):
            for item in iterator:
                for chunk in encoder.iterencode(item):
                    handle.write(chunk)
                handle.write("\n")

    def describe(self) -> dict[str, int | float]:
        """Return count and one-pass summary statistics for numeric items.

        Returns:
            A dictionary containing `count`, or `{}` for an empty flow. Real-valued items
                add `sum`, `min`, `max`, and `mean`. Mixed input also adds `numeric_count`;
                two or more numeric items add sample standard deviation as `std`.
        """
        count = 0
        numeric_count = 0
        total = 0.0
        compensation = 0.0
        mean = 0.0
        squared_deviations = 0.0
        minimum = maximum = 0.0

        with self._open() as iterator:
            for item in iterator:
                count += 1
                if not isinstance(item, Real):
                    continue
                value = float(item)
                numeric_count += 1
                combined = total + value
                if (
                    math.isfinite(total)
                    and math.isfinite(value)
                    and math.isfinite(combined)
                ):
                    compensation += (
                        (total - combined) + value
                        if abs(total) >= abs(value)
                        else (value - combined) + total
                    )
                else:
                    compensation = 0.0
                total = combined

                delta = value - mean
                mean += delta / numeric_count
                squared_deviations += delta * (value - mean)
                if numeric_count == 1:
                    minimum = maximum = value
                else:
                    minimum = value if value < minimum else minimum
                    maximum = value if value > maximum else maximum

        if count == 0:
            return {}
        result: dict[str, int | float] = {"count": count}
        if numeric_count == 0:
            return result
        if numeric_count != count:
            result["numeric_count"] = numeric_count
        result.update(
            {
                "sum": total + compensation,
                "min": minimum,
                "max": maximum,
                "mean": mean,
            }
        )
        if numeric_count > 1:
            result["std"] = math.sqrt(
                max(squared_deviations, 0.0) / (numeric_count - 1)
            )
        return result

    def aggregate(self, **aggregations: Collector[Any, Any, Any]) -> dict[str, Any]:
        """Compute several named aggregations while traversing the flow once.

        Collectors and `agg` factory results share the same source traversal.

        Args:
            **aggregations: Result names mapped to collectors updated in one traversal.

        Returns:
            Finished aggregation values keyed by the supplied argument names.
        """
        physical, pipeline = self._terminal_context("aggregate", **aggregations)
        items = prepare_aggregations(aggregations)
        program = compile_aggregations(items)
        if physical.root is not None:
            # CollectorProgram owns and closes this iterator, including when all
            # collectors finish before the relational source is exhausted.
            return run_collector_program(execute_physical(physical), program.collectors)
        if pipeline is None:
            raise RuntimeError(
                "linear aggregate plan is missing its canonical pipeline"
            )
        native_decision = self._native_decision(physical)
        mask = program.native_mask
        mean_only = native_mean_only(items)
        terminal: TerminalName | None = None if mask is None else mask.scalar_terminal
        specialized_allowed = pipeline.engine == "native" or not has_active_failpoints()
        if not specialized_allowed:
            return run_collector_program(
                execute(pipeline, auto_native=False), program.collectors
            )
        if mean_only:
            return _run_mean_only_aggregations(
                physical,
                pipeline,
                items,
                program,
                native_decision,
            )
        if terminal == "count" and (known_size := exact_count(pipeline)) is not None:
            return {name: known_size for name, _aggregation in items}
        if terminal is not None:
            native, result = try_native_terminal(
                pipeline, terminal, decision=native_decision
            )
            if native:
                # A one-field mask can only contain repetitions of the matching
                # native aggregation kind, so one scalar result projects to all
                # requested names without another traversal.
                return {name: result for name, _aggregation in items}
            return run_collector_program(
                execute(pipeline, auto_native=False), program.collectors
            )
        if mask is not None and mask.statistics_only:
            return _run_statistics_aggregations(
                pipeline, items, program, native_decision
            )
        if mask is not None:
            masked_bits: int | None = mask.bits
            if (
                native_decision is not None
                and native_decision.program is not None
                and not mask.prefers_masked_kernel(native_decision.program.kind)
            ):
                masked_bits = None
            native, snapshot = try_native_aggregate(
                pipeline, decision=native_decision, mask=masked_bits
            )
            if native:
                if snapshot is None:
                    raise RuntimeError("native aggregate result is missing")
                return finish_native_aggregations(items, snapshot)
        return run_collector_program(
            execute(pipeline, auto_native=False), program.collectors
        )

    summarize = aggregate

    @overload
    def collect(
        self,
        collector: Collector[T, S, C],
        /,
        **collectors: Collector[T, Any, Any],
    ) -> C: ...

    @overload
    def collect(
        self,
        collector: Callable[[Iterable[T]], C],
        /,
        **collectors: Collector[T, Any, Any],
    ) -> C: ...

    @overload
    def collect(
        self,
        collector: None = None,
        /,
        **collectors: Collector[T, Any, Any],
    ) -> dict[str, Any]: ...

    def collect(
        self,
        collector: Callable[[Iterable[T]], C] | Collector[T, Any, C] | None = None,
        /,
        **collectors: Collector[T, Any, Any],
    ) -> C | dict[str, Any]:
        """Reduce the pipeline with one Collector or named Collectors.

        One collector returns its finished value. Named collectors share one source traversal
        and return a dictionary.

        Args:
            collector: One `Collector` or callable invoked with this flow to produce the result.
            **collectors: Named streaming collectors updated together in one traversal.

        Returns:
            The collector result, or a dictionary of results for named collectors.
        """
        if collector is not None and collectors:
            raise TypeError(
                "collect accepts either one collector or named collectors, not both"
            )
        if collector is not None:
            _record_direct_strategy(
                None,
                "dynamic_collector",
                "callable collector controls whether and how the input pipeline is consumed",
            )
            return collector(self)
        return run_collectors(self, prepare_collectors(cast(Any, collectors)))

    def join(self, separator: str = "") -> str:
        """Convert items to strings and join them with separator.

        This is a string terminal operation; it consumes the flow and does not perform a
        relational join.

        Args:
            separator: String placed between consecutive `str(item)` values.

        Returns:
            One string containing every item separated by `separator`.
        """
        with self._open() as iterator:
            return separator.join(str(item) for item in iterator)

    def for_each(self, action: Callable[[T], Any]) -> None:
        """Execute action once for every item.

        Args:
            action: Called once for each emitted item; its return value is ignored.
        """
        with self._open() as iterator:
            for item in iterator:
                action(item)

    def partition(self, predicate: Callable[[T], bool]) -> tuple[list[T], list[T]]:
        """Collect matching and non-matching items in separate lists.

        Args:
            predicate: Called once per item; truthy items enter the first returned list.

        Returns:
            `(matches, misses)`, preserving encounter order within both lists.
        """
        matches: list[T] = []
        misses: list[T] = []
        with self._open() as iterator:
            for item in iterator:
                (matches if predicate(item) else misses).append(item)
        return matches, misses

    def partition_results(self) -> tuple[list[Any], list[Exception]]:
        """Separate Result values into successes and failures.

        Returns:
            success_values (list[Any]): Unwrapped `Ok` values in encounter order.
            exceptions (list[Exception]): Exceptions stored by `Err`, in encounter order.

        Raises:
            TypeError: If any emitted item is neither `Ok` nor `Err`.
        """
        successes: list[Any] = []
        failures: list[Exception] = []
        with self._open() as iterator:
            for result in iterator:
                if isinstance(result, Ok):
                    successes.append(result.value)
                elif isinstance(result, Err):
                    failures.append(result.error)
                else:
                    raise TypeError("partition_results() requires Result values")
        return successes, failures

    def to_async(self) -> fpstreams.AsyncFlow[T]:
        """View this synchronous pipeline as an AsyncFlow.

        Returns:
            An `AsyncFlow` that yields the same items.
        """
        from fpstreams.core.streams.async_flow import aflow

        return aflow(self)

    @overload
    def first(self) -> T: ...

    @overload
    def first(self, default: R) -> T | R: ...

    def first(self, default: Any = _MISSING) -> T | Any:
        """Return the first item without consuming an unnecessary tail.

        Args:
            default: Returned only when the flow is empty.

        Returns:
            The first item, or `default` when the flow is empty.

        Raises:
            EmptyFlowError: If the flow is empty and no default is supplied.
        """
        physical, pipeline = self._terminal_context("first", default)
        if pipeline is not None:
            native, result = try_native_terminal(
                pipeline, "first", decision=self._native_decision(physical)
            )
            if native:
                if result is not None:
                    return cast(T, result)
                if default is _MISSING:
                    raise EmptyFlowError("first() requires at least one item")
                return default
        with _open_terminal_values(physical, pipeline) as iterator:
            try:
                return next(iterator)
            except StopIteration:
                if default is _MISSING:
                    raise EmptyFlowError("first() requires at least one item") from None
                return default

    @overload
    def last(self) -> T: ...

    @overload
    def last(self, default: R) -> T | R: ...

    def last(self, default: Any = _MISSING) -> T | Any:
        """Return the last item, or default when the flow is empty.

        Args:
            default: Returned only when the flow is empty.

        Returns:
            The last item, or `default` when the flow is empty.

        Raises:
            EmptyFlowError: If the flow is empty and no default is supplied.
        """
        retained = _retained_identity_sequence(self, "last", default)
        if retained is not None:
            _record_direct_strategy(
                None,
                "python_direct",
                "an exact retained identity sequence answered last() by direct indexing",
            )
            try:
                return retained[-1]
            except IndexError:
                if default is _MISSING:
                    raise EmptyFlowError("last() requires at least one item") from None
                return default
        physical, pipeline = self._terminal_context("last", default)
        if pipeline is not None:
            native, result = try_native_terminal(
                pipeline, "last", decision=self._native_decision(physical)
            )
            if native:
                if result is not None:
                    return cast(T, result)
                if default is _MISSING:
                    raise EmptyFlowError("last() requires at least one item")
                return default
        found = default
        with _open_terminal_values(physical, pipeline) as iterator:
            for item in iterator:
                found = item
        if found is _MISSING:
            raise EmptyFlowError("last() requires at least one item")
        return found

    @overload
    def find(self, predicate: Callable[[T], Any]) -> T: ...

    @overload
    def find(self, predicate: Callable[[T], Any], default: R) -> T | R: ...

    def find(self, predicate: Callable[[T], Any], default: Any = _MISSING) -> T | Any:
        """Return the first matching item, a default, or raise EmptyFlowError.

        Args:
            predicate: Called in order until its first truthy result.
            default: Returned when no predicate result is truthy.

        Returns:
            The first matching item, or `default` when no item matches.

        Raises:
            EmptyFlowError: If no item matches and no default is supplied.
        """
        matches = self.filter(predicate)
        if default is not _MISSING:
            return matches.first(default)
        missing = object()
        result = matches.first(missing)
        if result is missing:
            raise EmptyFlowError("find() found no matching item")
        return result

    def find_index(self, predicate: Callable[[T], Any]) -> int | None:
        """Return the index of the first matching item, or None.

        Args:
            predicate: Called with each item in order until its first truthy result.

        Returns:
            The zero-based position of the first truthy predicate result, or `None`.
        """
        if not callable(predicate):
            raise TypeError("predicate must be callable")
        with self._open() as iterator:
            for position, item in enumerate(iterator):
                if predicate(item):
                    return position
        return None

    def index_of(self, value: T) -> int | None:
        """Return the index of the first equal value, or None.

        Args:
            value: Target compared to each source item with equality.

        Returns:
            The zero-based position of the first item equal to `value`, or `None`.
        """
        value_type = type(value)
        retained = (
            _retained_identity_range(self)
            if value_type is int or value_type is bool
            else None
        )
        if type(retained) is range:
            _record_direct_strategy(
                None,
                "python_direct",
                "an exact retained range answered index_of() arithmetically",
            )
            try:
                return retained.index(cast(int, value))
            except ValueError:
                return None
        return self.find_index(lambda item: item == value)

    @overload
    def nth(self, index: int) -> T: ...

    @overload
    def nth(self, index: int, default: R) -> T | R: ...

    def nth(self, index: int, default: Any = _MISSING) -> T | Any:
        """Return the item at a positive or negative index.

        Args:
            index: Zero-based position; negative values count backward from the end.
            default: Returned when `index` is outside the flow.

        Returns:
            The selected item, or `default` when the index is out of range.

        Raises:
            EmptyFlowError: If the index is out of range and no default is supplied.
        """
        position = operator.index(index)
        retained = _retained_identity_sequence(self, "nth", position, default)
        if retained is not None:
            _record_direct_strategy(
                None,
                "python_direct",
                "an exact retained identity sequence answered nth() by direct indexing",
            )
            try:
                return retained[position]
            except IndexError:
                if default is not _MISSING:
                    return default
                raise EmptyFlowError(f"nth({position}) is out of range") from None
        if position >= 0:
            candidate = self.drop(position)
            if default is not _MISSING:
                return candidate.first(default)
            missing = object()
            result = candidate.first(missing)
            if result is missing:
                raise EmptyFlowError(f"nth({position}) is out of range")
            return result
        if position == -1:
            if default is not _MISSING:
                return self.last(default)
            missing = object()
            result = self.last(missing)
            if result is missing:
                raise EmptyFlowError("nth(-1) is out of range")
            return result

        width = -position
        with self._open() as iterator:
            tail: deque[T] = deque(iterator, maxlen=width)
        if len(tail) == width:
            return tail[0]
        if default is not _MISSING:
            return default
        raise EmptyFlowError(f"nth({position}) is out of range")

    def count(self) -> int:
        """Count all items produced by the pipeline.

        Returns:
            The total number of emitted items.
        """
        instrumented = has_active_failpoints()
        if (
            not instrumented
            and (known_size := self._uncompiled_exact_count()) is not None
        ):
            return known_size
        physical, pipeline = self._terminal_context("count")
        if pipeline is not None:
            specialized_allowed = not instrumented or pipeline.engine == "native"
            if specialized_allowed:
                known_size = exact_count(pipeline)
                if known_size is not None:
                    return known_size
                native, result = try_native_terminal(
                    pipeline, "count", decision=self._native_decision(physical)
                )
                if native:
                    return cast(int, result)
                payload = physical.backend_payload
                if payload is not None and payload.arrow_prefix is not None:
                    from fpstreams.engine.execution.arrow import try_arrow_count

                    handled, result = try_arrow_count(
                        pipeline, prefix=payload.arrow_prefix
                    )
                    if handled:
                        return result
        with _open_terminal_values(physical, pipeline) as iterator:
            return builtins.sum(1 for _ in iterator)

    def sum(self, start: Any = 0) -> Any:
        """Add all items, starting with start.

        Args:
            start: Value added before all emitted items, matching Python's built-in `sum`.

        Returns:
            The total of `start` and all emitted items.
        """
        physical, pipeline = self._terminal_context("sum", start)
        if (
            pipeline is not None
            and type(start) is int
            and start == 0
            and (pipeline.engine != "auto" or not has_active_failpoints())
        ):
            native, result = try_native_terminal(
                pipeline, "sum", decision=self._native_decision(physical)
            )
            if native:
                return result
        # Consuming the selected iterator directly avoids two generator forwarding layers.
        # open_operations retains source ownership and automatically restores the precise
        # pull/callback boundaries whenever a failpoint is active.
        if pipeline is not None:
            payload = physical.backend_payload
            arrow_prefix = payload.arrow_prefix if payload is not None else None
            if arrow_prefix is not None and type(start) is int:
                from fpstreams.engine.execution.arrow import (
                    try_arrow_i64_field_reduction,
                )

                reduction = try_arrow_i64_field_reduction(
                    pipeline,
                    arrow_prefix,
                    "sum",
                )
                if reduction is not None:
                    if reduction.source_value_error is not None:
                        raise reduction.source_value_error
                    _record_direct_strategy(
                        physical,
                        "arrow_direct",
                        "an exact int64 Arrow field was reduced by a columnar kernel",
                    )
                    return (
                        start
                        if not reduction.seen
                        else start + cast(int, reduction.value)
                    )
            if arrow_prefix is None or type(start) is not int:
                handled, result = _try_direct_python_scalar_sum(
                    physical, pipeline, start
                )
                if handled:
                    return result
                return _sum_python_pipeline(pipeline, start)
        with _open_terminal_values(physical, pipeline) as iterator:
            return builtins.sum(iterator, start)

    def _statistics_snapshot(self) -> StatisticsSnapshot:
        """Compute one-pass numeric statistics, using the native terminal when supported."""
        physical, pipeline = self._terminal_context("statistics")
        if pipeline is not None:
            native_allowed = (
                pipeline.engine != "auto" or not _failpoints.has_active_failpoints()
            )
        else:
            native_allowed = False
        if pipeline is not None and native_allowed:
            native, snapshot = try_native_statistics(
                pipeline, decision=self._native_decision(physical)
            )
            if native:
                if snapshot is None:
                    raise RuntimeError("native statistics result is missing")
                return snapshot
        statistics = OnlineStatistics()
        with _open_terminal_values(physical, pipeline) as iterator:
            for item in iterator:
                statistics.accept(item)
        return statistics.snapshot()

    def mean(self) -> float | None:
        """Return the arithmetic mean, or None for an empty flow.

        Returns:
            The compensated floating-point mean, or `None` when no items are emitted.

        Raises:
            TypeError: If an emitted item is not a real number.
        """
        physical, pipeline = self._terminal_context("mean")
        if pipeline is not None:
            native_decision = self._native_decision(physical)
            payload = physical.backend_payload
            arrow_prefix = payload.arrow_prefix if payload is not None else None
            if (
                pipeline.engine == "auto"
                and physical.root is None
                and physical.parallel is None
                and pipeline.parallel is None
            ):
                result, strategy, reason = _run_opened_auto_numeric_mean(
                    pipeline,
                    native_decision,
                    arrow_prefix,
                )
                _record_direct_strategy(physical, strategy, reason)
                return result
            if pipeline.engine == "native":
                native, result = try_native_mean(
                    pipeline, decision=self._native_decision(physical)
                )
                if native:
                    return result
            if arrow_prefix is not None and pipeline.engine == "native":
                from fpstreams.engine.execution.arrow import (
                    try_arrow_numeric_field_mean,
                )

                handled, result = try_arrow_numeric_field_mean(pipeline, arrow_prefix)
                if handled:
                    _record_direct_strategy(
                        physical,
                        "arrow_direct",
                        "an exact numeric Arrow field was reduced by a compensated batch kernel",
                    )
                    return result
        with _open_terminal_values(physical, pipeline) as iterator:
            if pipeline is not None:
                handled, result, hybrid = _try_direct_numeric_iterator_mean(
                    pipeline, iterator
                )
                if handled:
                    _record_direct_strategy(
                        physical,
                        "rust_python_hybrid" if hybrid else "rust_direct",
                        (
                            "a callback-free numeric prefix continued through the canonical "
                            "Python compensated mean loop"
                            if hybrid
                            else "the opened numeric iterator was reduced by a callback-free "
                            "compensated Rust loop"
                        ),
                    )
                    return result
            return compensated_mean(iterator)

    average = mean

    def variance(self, *, ddof: int = 1) -> float | None:
        """Return the variance, or None when too few values are available.

        Args:
            ddof: Non-negative adjustment in the divisor `count - ddof`.

        Returns:
            The floating-point variance, or `None` when `count <= ddof`.

        Raises:
            TypeError: If an emitted item is not a real number.
            ValueError: If `ddof` is negative.
        """
        validate_ddof(ddof)
        return variance_from(self._statistics_snapshot(), ddof)

    def std(self, *, ddof: int = 1) -> float | None:
        """Return the standard deviation, or None when too few values are available.

        Args:
            ddof: Non-negative adjustment in the variance divisor `count - ddof`.

        Returns:
            The square root of the variance, or `None` when `count <= ddof`.

        Raises:
            TypeError: If an emitted item is not a real number.
            ValueError: If `ddof` is negative.
        """
        validate_ddof(ddof)
        return std_from(self._statistics_snapshot(), ddof)

    def min(self, *, key: Callable[[T], Any] | None = None) -> T:
        """Return the smallest item and raise on an empty flow.

        Args:
            key: Optional callable whose result is compared instead of the item.

        Returns:
            The smallest item according to `key`.
        """
        direct, direct_result = _try_direct_numpy_i64_extreme(self, "min", key)
        if direct:
            if direct_result is None:
                raise EmptyFlowError("min() requires at least one item")
            return cast(T, direct_result)
        physical, pipeline = self._terminal_context("min", key=key)
        if (
            key is None
            and pipeline is not None
            and (pipeline.engine != "auto" or not has_active_failpoints())
        ):
            native, result = try_native_terminal(
                pipeline, "min", decision=self._native_decision(physical)
            )
            if native:
                if result is None:
                    raise EmptyFlowError("min() requires at least one item")
                return cast(T, result)
        payload = physical.backend_payload
        if (
            key is None
            and pipeline is not None
            and payload is not None
            and payload.arrow_prefix is not None
        ):
            from fpstreams.engine.execution.arrow import try_arrow_i64_field_reduction

            reduction = try_arrow_i64_field_reduction(
                pipeline, payload.arrow_prefix, "min"
            )
            if reduction is not None:
                if reduction.source_value_error is not None:
                    raise reduction.source_value_error
                if not reduction.seen:
                    raise EmptyFlowError("min() requires at least one item")
                _record_direct_strategy(
                    physical,
                    "arrow_direct",
                    "an exact int64 Arrow field was reduced by a columnar kernel",
                )
                return cast(T, reduction.value)
        missing = object()
        with _open_terminal_values(physical, pipeline) as iterator:
            extreme = builtins.min(iterator, key=key, default=missing)
        if extreme is missing:
            raise EmptyFlowError("min() requires at least one item")
        return cast(T, extreme)

    def max(self, *, key: Callable[[T], Any] | None = None) -> T:
        """Return the largest item and raise on an empty flow.

        Args:
            key: Optional callable whose result is compared instead of the item.

        Returns:
            The largest item according to `key`.
        """
        direct, direct_result = _try_direct_numpy_i64_extreme(self, "max", key)
        if direct:
            if direct_result is None:
                raise EmptyFlowError("max() requires at least one item")
            return cast(T, direct_result)
        physical, pipeline = self._terminal_context("max", key=key)
        if (
            key is None
            and pipeline is not None
            and (pipeline.engine != "auto" or not has_active_failpoints())
        ):
            native, result = try_native_terminal(
                pipeline, "max", decision=self._native_decision(physical)
            )
            if native:
                if result is None:
                    raise EmptyFlowError("max() requires at least one item")
                return cast(T, result)
        payload = physical.backend_payload
        if (
            key is None
            and pipeline is not None
            and payload is not None
            and payload.arrow_prefix is not None
        ):
            from fpstreams.engine.execution.arrow import try_arrow_i64_field_reduction

            reduction = try_arrow_i64_field_reduction(
                pipeline, payload.arrow_prefix, "max"
            )
            if reduction is not None:
                if reduction.source_value_error is not None:
                    raise reduction.source_value_error
                if not reduction.seen:
                    raise EmptyFlowError("max() requires at least one item")
                _record_direct_strategy(
                    physical,
                    "arrow_direct",
                    "an exact int64 Arrow field was reduced by a columnar kernel",
                )
                return cast(T, reduction.value)
        missing = object()
        with _open_terminal_values(physical, pipeline) as iterator:
            extreme = builtins.max(iterator, key=key, default=missing)
        if extreme is missing:
            raise EmptyFlowError("max() requires at least one item")
        return cast(T, extreme)

    def top(self, count: int, *, key: Selector | None = None) -> list[T]:
        """Return up to count largest items without sorting the entire result.

        Args:
            count: Maximum number of items to return.
            key: Optional callable, field name, index, path, or expression used for ranking.

        Returns:
            Up to `count` items ordered from largest to smallest selected value.
        """
        if count < 0:
            raise ValueError("top count must be non-negative")
        select = (
            None if key is None else cast(Callable[[T], Any], compile_selector(key))
        )
        with self._open() as iterator:
            return heapq.nlargest(count, iterator, key=cast(Any, select))

    greatest = top

    def bottom(self, count: int, *, key: Selector | None = None) -> list[T]:
        """Return up to count smallest items without sorting the entire result.

        Args:
            count: Maximum number of items to return.
            key: Optional callable, field name, index, path, or expression used for ranking.

        Returns:
            Up to `count` items ordered from smallest to largest selected value.
        """
        if count < 0:
            raise ValueError("bottom count must be non-negative")
        select = (
            None if key is None else cast(Callable[[T], Any], compile_selector(key))
        )
        with self._open() as iterator:
            return heapq.nsmallest(count, iterator, key=cast(Any, select))

    least = bottom

    def minmax(self, *, key: Selector | None = None) -> tuple[T, T]:
        """Return the smallest and largest items in one traversal.

        Args:
            key: Optional callable, field name, index, path, or expression used for comparison.

        Returns:
            `(minimum_item, maximum_item)` according to the selected values.

        Raises:
            EmptyFlowError: If the flow emits no items.
        """
        if key is not None:
            select = cast(Callable[[T], Any], compile_selector(key))
            with self._open() as iterator:
                try:
                    minimum = maximum = next(iterator)
                except StopIteration:
                    raise EmptyFlowError(
                        "minmax() requires at least one item"
                    ) from None
                minimum_key = maximum_key = select(minimum)
                for item in iterator:
                    item_key = select(item)
                    if item_key < minimum_key:
                        minimum = item
                        minimum_key = item_key
                    if item_key > maximum_key:
                        maximum = item
                        maximum_key = item_key
            return minimum, maximum

        physical, pipeline = self._terminal_context("minmax")
        if pipeline is not None:
            if pipeline.engine != "auto" or not _failpoints.has_active_failpoints():
                native, snapshot = try_native_aggregate(
                    pipeline,
                    decision=self._native_decision(physical),
                    mask=_MINMAX_NATIVE_MASK,
                )
                if native:
                    if snapshot is None:
                        raise RuntimeError("native aggregate result is missing")
                    minimum, maximum = snapshot[2], snapshot[3]
                    if minimum is None:
                        raise EmptyFlowError("minmax() requires at least one item")
                    return cast(tuple[T, T], (minimum, maximum))
            with open_operations(
                pipeline.source.open(), pipeline.operations
            ) as iterator:
                return cast(tuple[T, T], _minmax_python_values(iterator))

        with _open_terminal_values(physical, pipeline) as iterator:
            return cast(tuple[T, T], _minmax_python_values(iterator))

    def any(self, predicate: Callable[[T], bool] = bool) -> bool:
        """Return whether at least one item satisfies predicate.

        Args:
            predicate: Tested in order until one result is truthy; defaults to `bool`.

        Returns:
            `True` when any item satisfies `predicate`; `False` for an empty flow.
        """
        query = self._query("any", predicate)
        direct_pipeline: Pipeline | None = None
        if (
            predicate is not bool
            and not isinstance(predicate, (Expr, FExpr))
            and not has_active_failpoints()
        ):
            direct_pipeline = self._uncompiled_python_identity_pipeline(query)
        if direct_pipeline is not None:
            _record_direct_strategy(
                None,
                "python_direct",
                "opaque predicate uses the direct Python identity pipeline",
            )
            values = _open_terminal_values(None, direct_pipeline)
        else:
            physical, pipeline = self._compiled_terminal_context(query)
            if predicate is bool and pipeline is not None:
                native, result = try_native_terminal(
                    pipeline, "any", decision=self._native_decision(physical)
                )
                if native:
                    return bool(result)
            elif pipeline is not None and isinstance(predicate, (Expr, FExpr)):
                filtered = self.filter(cast(Callable[[T], Any], predicate))
                native, result = try_native_terminal(filtered._pipeline, "first")
                if native:
                    return result is not None
            values = _open_terminal_values(physical, pipeline)
        with values as iterator:
            return builtins.any(predicate(item) for item in iterator)

    def all(self, predicate: Callable[[T], bool] = bool) -> bool:
        """Return whether every item satisfies predicate.

        Args:
            predicate: Tested in order until one result is falsey; defaults to `bool`.

        Returns:
            `True` when every item satisfies `predicate`, including for an empty flow.
        """
        physical, pipeline = self._terminal_context("all", predicate)
        if predicate is bool and pipeline is not None:
            native, result = try_native_terminal(
                pipeline, "all", decision=self._native_decision(physical)
            )
            if native:
                return bool(result)
        elif pipeline is not None and isinstance(predicate, (Expr, FExpr)):
            rejected = self.reject(cast(Callable[[T], Any], predicate))
            native, result = try_native_terminal(rejected._pipeline, "first")
            if native:
                return result is None
        with _open_terminal_values(physical, pipeline) as iterator:
            return builtins.all(map(predicate, iterator))

    def none(self, predicate: Callable[[T], bool] = bool) -> bool:
        """Return whether no item satisfies predicate.

        Args:
            predicate: Tested in order until one result is truthy; defaults to `bool`.

        Returns:
            `True` only when no item satisfies `predicate`, including for an empty flow.
        """
        return not self.any(predicate)

    def reduce(
        self,
        function: Callable[[Any, T], Any],
        initial: Any = _MISSING,
    ) -> Any:
        """Combine items from left to right with an optional initial value.

        Args:
            function: Called as `function(accumulator, item)` from left to right.
            initial: Starting accumulator; when omitted, the first item becomes the accumulator.

        Returns:
            The final left-to-right accumulator.

        Raises:
            EmptyFlowError: If the flow is empty and `initial` is omitted.
        """
        with self._open() as iterator:
            if initial is _MISSING:
                try:
                    accumulator = next(iterator)
                except StopIteration:
                    raise EmptyFlowError(
                        "reduce() requires at least one item"
                    ) from None
            else:
                accumulator = initial
            for item in iterator:
                accumulator = function(accumulator, item)
        return accumulator

    def reduce_right(
        self,
        function: Callable[[T, Any], Any],
        initial: Any = _MISSING,
        *,
        max_items: int | None = None,
    ) -> Any:
        """Combine buffered items from right to left.

        Args:
            function: Called as `function(item, accumulator)` from right to left.
            initial: Starting accumulator; when omitted, the last item becomes the accumulator.
            max_items: Optional maximum number of source items that may be buffered.

        Returns:
            The final right-to-left accumulator.

        Raises:
            BufferLimitError: If the source contains more than `max_items` items.
            EmptyFlowError: If the flow is empty and `initial` is omitted.
        """
        if not callable(function):
            raise TypeError("function must be callable")
        if max_items is not None:
            max_items = operator.index(max_items)
            if max_items < 0:
                raise ValueError("max_items must be non-negative")
        values: list[T] = []
        with self._open() as iterator:
            for item in iterator:
                if max_items is not None and len(values) >= max_items:
                    raise BufferLimitError(
                        f"reduce_right() exceeded max_items={max_items}"
                    )
                values.append(item)
        if initial is _MISSING:
            if not values:
                raise EmptyFlowError("reduce_right() requires at least one item")
            accumulator = values.pop()
        else:
            accumulator = initial
        for item in reversed(values):
            accumulator = function(item, accumulator)
        return accumulator

    fold_right = reduce_right

    def reduce_by(
        self,
        key: Selector,
        function: Callable[[R, T], R],
        *,
        initializer: Callable[[], R],
    ) -> dict[Any, R]:
        """Reduce items independently for each selected key.

        Args:
            key: Callable, field name, index, path, or expression selecting each group key.
            function: Called as `function(group_state, item)` for items in that group.
            initializer: Called once when each distinct group is first encountered.

        Returns:
            Final accumulator state for each hashable key, in first-key encounter order.
        """
        if not callable(initializer):
            raise TypeError("initializer must be callable")
        select = compile_selector(key)
        states: dict[Any, R] = {}
        missing = cast(R, object())
        with self._open() as iterator:
            for item in iterator:
                group = select(item)
                try:
                    state = dict_get(states, group, missing)
                except TypeError:
                    reraise_key_type_error(group, "reduce_by() keys must be hashable")
                if state is missing:
                    state = initializer()
                dict_set(states, group, function(state, item))
        return states

    fold_by = reduce_by

    def frequencies(self, key: Selector | None = None) -> dict[Any, int]:
        """Count occurrences of values or selected keys.

        Args:
            key: Optional callable, field name, index, path, or expression selecting the value to
                count; the item itself is counted when omitted.

        Returns:
            Occurrence counts keyed by each hashable selected value.
        """
        physical, pipeline = self._terminal_context("iterate")
        select = None if key is None else compile_selector(key)

        if select is None:
            handled, native_counts = _try_native_identity_frequencies(
                pipeline, physical
            )
            if handled:
                return cast(dict[Any, int], native_counts)

        direct_range = (
            select is None
            and pipeline is not None
            and not pipeline.operations
            and not has_active_failpoints()
            # A range proves every key is an exact integer without a full prepass.
            # Retained lists and tuples may contain protocol-bearing custom keys;
            # their stable one-pass dictionary loop also wins on repeated keys.
            and type(pipeline.source.native_data) is range
        )
        with _open_frequency_values(
            physical,
            pipeline,
            direct_range=direct_range,
            has_key=select is not None,
        ) as iterator:
            if direct_range:
                try:
                    return dict(Counter(iterator))
                except TypeError:
                    raise TypeError("reduce_by() keys must be hashable") from None

            if select is None:
                native_counts = _try_numpy_frequency_iterator(
                    iterator, physical, pipeline
                )
                if native_counts is not None:
                    return native_counts
                return _update_identity_frequency_counts(iterator, {})

            counts: dict[Any, int] = {}
            for item in iterator:
                selected = select(item)
                try:
                    count = dict_get(counts, selected, 0)
                except TypeError:
                    reraise_key_type_error(
                        selected, "reduce_by() keys must be hashable"
                    )
                dict_set(counts, selected, count + 1)
            return counts

    count_by = frequencies
