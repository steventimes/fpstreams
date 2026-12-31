"""Execution of recursively compiled record relation trees."""

from __future__ import annotations

import signal as _signal
import sys as _sys
from abc import get_cache_token
from collections import namedtuple as _namedtuple
from collections.abc import Callable, Generator, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import replace
from importlib import import_module
from operator import itemgetter
from types import CodeType, FunctionType, MappingProxyType
from typing import Any, cast

from fpstreams.core.collecting.aggregation import (
    AggregationItems,
)
from fpstreams.core.collecting.program import run_collector_program
from fpstreams.core.expressions.selectors import compile_selector
from fpstreams.data.tabular import records as _records
from fpstreams.data.tabular.external.spill import (
    adaptive_group_aggregate,
    require_spill_file_budget,
    spilled_group_aggregate,
)
from fpstreams.data.tabular.external.spill_limits import SpillLimits
from fpstreams.data.tabular.join import _compose_composite_selector, _direct_mapping_mro
from fpstreams.data.tabular.records import _as_record
from fpstreams.engine.execution import execute
from fpstreams.engine.execution.arrays.numpy_group import (
    try_numpy_global_aggregate as _numpy_global_aggregate,
    try_numpy_group_aggregate as _numpy_group_aggregate,
)
from fpstreams.engine.execution.pipelines.sync_ops import close_iterators
from fpstreams.engine.execution.relational.arrow_global import (
    _try_arrow_global_count_impl,
    _try_arrow_global_reduction_impl,
)
from fpstreams.engine.execution.relational.arrow_group import (
    _try_arrow_group_sum,
)
from fpstreams.engine.execution.relational.collector_group import execute_collector_group
from fpstreams.engine.execution.relational.join import (
    _execute_join,
    _try_native_i64_record_join,
    _try_retained_arrow_unique_join,
)
from fpstreams.engine.execution.relational.native_group import (
    NativeGroupHooks,
    _encode_native_multi_group_lane,
    _try_native_group_sum as _try_native_group_sum_impl,
)
from fpstreams.engine.physical.plan import (
    PhysicalNode,
    PhysicalPlan,
)
from fpstreams.engine.physical.relational import (
    AdaptiveGroupSpec,
    ArrowGlobalAggregateSpec,
    ArrowGroupAggregateSpec,
    CompositeCountSumSpec,
    GlobalAggregatePhysicalNode,
    GroupAggregatePhysicalNode,
    JoinPhysicalNode,
    MergeSortedPhysicalNode,
    NativeGlobalI64AggregateSpec,
    PhysicalRelNode,
    PipelinePhysicalNode,
    SortedGroupAggregatePhysicalNode,
    SortedJoinPhysicalNode,
    SourcePhysicalNode,
)
from fpstreams.engine.planning.backends.arrow.source import ArrowBatchSource
from fpstreams.engine.planning.model.logical import LogicalPlan, Pipeline, SourceNode
from fpstreams.engine.planning.model.source import (
    Source,
)
from fpstreams.engine.runtime.ownership.iterators import closing_iterators
from fpstreams.engine.runtime.ownership.query import QueryRuntime
from fpstreams.errors import BufferLimitError

_RECORD_JOIN_MAX_FIELDS = 64
_NUMPY_GLOBAL_CHUNK_ROWS = 65_536
_NUMPY_GROUP_CHUNK_ROWS = 65_536
_SYS_MAXSIZE = _sys.maxsize
_RECORD_GLOBALS = vars(_records)
_CANONICAL_RECORD_CONTINUATIONS = _RECORD_GLOBALS["_RECORD_CONTINUATIONS"]
_BUILTIN_ANY = any
_BUILTIN_CALLABLE = callable
_BUILTIN_GETATTR = getattr
_BUILTIN_INT = int
_BUILTIN_LIST = list
_BUILTIN_STR = str
_BUILTIN_TUPLE: Any = tuple
_BUILTIN_TYPE = type
_CANONICAL_GROUP_INDEX_SELECTOR = cast(FunctionType, compile_selector(0))
_CANONICAL_GROUP_PAIR_SELECTOR = cast(
    FunctionType,
    _compose_composite_selector((0, 1), (_CANONICAL_GROUP_INDEX_SELECTOR, compile_selector(1))),
)
_SYS_IS_GIL_ENABLED = getattr(_sys, "_is_gil_enabled", None)
_SIGNAL_GETITIMER = getattr(_signal, "getitimer", None)
_SIGNAL_INTERVAL_TIMERS = tuple(
    (name, getattr(_signal, name))
    for name in ("ITIMER_REAL", "ITIMER_VIRTUAL", "ITIMER_PROF")
    if hasattr(_signal, name)
)
_CallableJoinRecordCapability = tuple[
    type[Any],
    tuple[type[Any], ...] | None,
]


def _native_multi_group_timer_active() -> bool:
    """Conservatively detect interval timers that can mutate an open exact list."""
    if _SIGNAL_GETITIMER is not None:
        try:
            for _name, timer in _SIGNAL_INTERVAL_TIMERS:
                delay, interval = _SIGNAL_GETITIMER(timer)
                if delay or interval:
                    return True
        except (AttributeError, OSError, TypeError, ValueError):
            return True
    return False


def _native_execution_unsafe() -> bool:
    """Keep native whole-container scans away from concurrent mutation."""
    if _BUILTIN_CALLABLE(_SYS_IS_GIL_ENABLED):
        try:
            if not _SYS_IS_GIL_ENABLED():
                return True
        except (RuntimeError, TypeError):
            return True

    return _native_multi_group_timer_active()


def _standard_namedtuple_record_type(row_type: type[Any]) -> bool:
    """Recognize an unmodified standard-library-style direct NamedTuple class safely."""
    if type(row_type) is not type or row_type.__bases__ != (tuple,):
        return False
    namespace = vars(row_type)
    fields = namespace.get("_fields")
    slots = namespace.get("__slots__")
    return (
        type(fields) is tuple
        and all(type(field) is str for field in fields)
        and type(slots) is tuple
        and not slots
        and type(namespace.get("_asdict")) is FunctionType
        and type(namespace.get("__new__")) is staticmethod
    )


def _make_standard_namedtuple_record_adapter(
    record_types: tuple[type[Any], ...],
) -> Callable[[Any], dict[str, Any]] | None:
    """Skip generic protocol discovery while its exact NamedTuple proof remains live."""
    abc_token = get_cache_token()
    if (
        not record_types
        or len(record_types) > 2
        or any(
            not _standard_namedtuple_record_type(row_type)
            or issubclass(row_type, Mapping)
            or hasattr(row_type, "__dataclass_fields__")
            for row_type in record_types
        )
        or get_cache_token() != abc_token
    ):
        return None
    first_type = record_types[0]
    second_type = record_types[-1]

    def adapt(row: Any) -> dict[str, Any]:
        # An earlier selector may replace a later live-list row after native preflight. Compare
        # exact identities without equality dispatch; an unobserved type needs the complete
        # canonical protocol order even when it also exposes ``_asdict``.
        row_type = type(row)
        if row_type is not first_type and row_type is not second_type:
            return _as_record(row)
        try:
            continuations = cast(
                tuple[
                    Callable[[Any], dict[str, Any]],
                    Callable[[Any], dict[str, Any]],
                ],
                _RECORD_GLOBALS["_RECORD_CONTINUATIONS"],
            )
        except KeyError:
            return _as_record(row)
        # Mapping priority can change after an arbitrary subclass-hook/cache transition without
        # advancing the ABC token. Recheck the actual protocol before observing live `_asdict`.
        if isinstance(row, Mapping):
            return continuations[0](row)
        return continuations[1](row)

    return adapt


def _native_standard_namedtuple_record_adapter(
    native_module: Any,
    record_types: tuple[type[Any], ...],
    fallback: Callable[[Any], dict[str, Any]],
) -> Callable[[Any], dict[str, Any]]:
    """Create a guarded native snapshot adapter for canonical NamedTuple rows."""
    factory = getattr(native_module, "standard_namedtuple_record_adapter", None)
    if not callable(factory):
        return fallback
    adapter = factory(
        record_types,
        fallback,
        get_cache_token,
        get_cache_token(),
        _namedtuple,
        CodeType,
        Mapping,
        _CANONICAL_RECORD_CONTINUATIONS,
        _RECORD_GLOBALS,
    )
    return fallback if adapter is None else cast(Callable[[Any], dict[str, Any]], adapter)


def _observed_callable_join_record_types(
    left: list[Any] | tuple[Any, ...],
    right: list[Any] | tuple[Any, ...],
    *,
    allow_namedtuple: bool,
) -> tuple[tuple[_CallableJoinRecordCapability, ...], bool] | None:
    """Return narrow exact-type and live-MRO capabilities observed at source heads.

    The native ABI rechecks every initial and live row before invoking an adapter or selector.
    Nominal Mapping types retain the exact MRO object that proved direct Mapping access safe;
    changing ``__bases__`` keeps the same type identity but replaces that object. Sampling only
    the first row keeps this Python gate constant-time, and native preflight declines a later
    distinct type or stale MRO before callback ownership. The boolean result records whether an
    accepted type requires canonical ``_as_record`` conversion instead of built-in ``dict``.
    """
    observed: list[_CallableJoinRecordCapability] = []
    requires_record_adapter = False
    for rows in (left, right):
        try:
            row = rows[0]
        except IndexError:
            continue
        row_type = type(row)
        if row_type is dict:
            continue
        mapping_mro = None if row_type is MappingProxyType else _direct_mapping_mro(row_type)
        if row_type is not MappingProxyType and mapping_mro is None:
            if not allow_namedtuple or not _standard_namedtuple_record_type(row_type):
                return None
            requires_record_adapter = True
        matching = next((known for known in observed if row_type is known[0]), None)
        if matching is None:
            observed.append((row_type, mapping_mro))
        elif matching[1] is not mapping_mro:
            # No callback runs during observation, but a concurrently mutated live list/type can
            # still invalidate the first head proof before native preflight owns either source.
            return None
    return tuple(observed), requires_record_adapter


def _try_native_hashable_record_join(
    native_module: Any,
    root: JoinPhysicalNode,
    left: list[Any] | tuple[Any, ...],
    right: list[Any] | tuple[Any, ...],
    left_key: Callable[[Any], Any],
    right_key: Callable[[Any], Any],
    *,
    many: bool,
    require_non_dict: bool = False,
    allow_namedtuple: bool = False,
) -> list[dict[str, Any]] | None:
    """Try one exact-type-preflight hashable record ABI without selector replay."""
    observed = _observed_callable_join_record_types(
        left,
        right,
        allow_namedtuple=allow_namedtuple,
    )
    if observed is None:
        return None
    record_capabilities, requires_record_adapter = observed
    record_types = tuple(capability[0] for capability in record_capabilities)
    native_capabilities = tuple(
        row_type if mapping_mro is None else (row_type, mapping_mro)
        for row_type, mapping_mro in record_capabilities
    )
    if require_non_dict and (
        not record_types or any(type(row) is dict for rows in (left, right) for row in rows)
    ):
        # The canonical direct-field executor can traverse exact dictionaries without
        # rehashing protocol-sensitive field-name subclasses. The broader callable ABI cannot
        # make that promise, so this secondary specialization is Mapping-only.
        return None
    cardinality = "many" if many else "unique"
    callback_kernel = getattr(
        native_module,
        (
            f"join_hashable_{cardinality}_records"
            if record_types
            else f"join_hashable_{cardinality}_exact_dict_records"
        ),
        None,
    )
    if not callable(callback_kernel):
        return None
    record_adapter: (
        Callable[[Any], dict[str, Any]]
        | tuple[type[dict[Any, Any]], Callable[[Any], dict[str, Any]]]
    )
    if requires_record_adapter:
        record_adapter = _make_standard_namedtuple_record_adapter(record_types) or _as_record
        if record_adapter is not _as_record:
            record_adapter = _native_standard_namedtuple_record_adapter(
                native_module,
                record_types,
                record_adapter,
            )
    else:
        # Current native kernels parse this exact pair as a fast adapter for preflighted
        # Mapping rows plus the canonical protocol fallback for callback-replaced live rows.
        record_adapter = (dict, _as_record)
    arguments = (
        left,
        right,
        left_key,
        right_key,
        record_adapter,
        root.spec.logical.how == "left",
        root.spec.logical.suffix,
        root.spec.shared_names,
    )
    if record_types:
        return cast(
            list[dict[str, Any]] | None,
            callback_kernel(*arguments, native_capabilities),
        )
    return cast(list[dict[str, Any]] | None, callback_kernel(*arguments))


def _try_native_direct_record_join(
    native_module: Any,
    root: JoinPhysicalNode,
    left: list[Any] | tuple[Any, ...],
    right: list[Any] | tuple[Any, ...],
    left_field: str,
    right_field: str,
    *,
    many: bool,
) -> list[dict[str, Any]] | None:
    """Pass exact fields through the suffix-aware exact-dict/Mapping ABI."""
    observed = _observed_callable_join_record_types(
        left,
        right,
        allow_namedtuple=False,
    )
    if observed is None:
        return None
    record_capabilities, requires_record_adapter = observed
    native_capabilities = tuple(
        row_type if mapping_mro is None else (row_type, mapping_mro)
        for row_type, mapping_mro in record_capabilities
    )
    if requires_record_adapter:
        return None
    cardinality = "many" if many else "unique"
    kernel = getattr(
        native_module,
        f"join_hashable_{cardinality}_direct_records",
        None,
    )
    if not callable(kernel):
        return None
    # Current kernels use canonical callbacks only if a snapshot callback replaces a future row
    # with a type outside the exact preflight set. Older direct kernels see the nested token tuple
    # as an unsupported shape and decline before observing either source.
    capabilities = (
        native_capabilities,
        _as_record,
        root.spec.left_key,
        root.spec.right_key,
    )
    return cast(
        list[dict[str, Any]] | None,
        kernel(
            left,
            right,
            left_field,
            right_field,
            root.spec.logical.how == "left",
            root.spec.logical.suffix,
            root.spec.shared_names,
            capabilities,
        ),
    )


def _try_native_pair_sum_rows(
    native_module: Any,
    rows: object,
    output_name: str,
) -> dict[Any, dict[str, Any]] | None:
    """Dispatch the narrow single-sum ABI before the generic lane kernel."""
    kernel = getattr(native_module, "group_sum_i64_exact_pairs", None)
    if not callable(kernel):
        return None
    materialized = kernel(rows, output_name)
    if materialized is None:
        return None
    is_final, groups = materialized
    if is_final:
        return cast(dict[Any, dict[str, Any]], groups)
    return {key: {output_name: total} for key, total in groups}


def try_native_pair_aggregations(
    plan: LogicalPlan,
    aggregations: AggregationItems,
    kinds: tuple[str, ...],
) -> dict[Any, dict[str, Any]] | None:
    """Aggregate guarded whole-value lanes without opening a direct pair source."""
    if plan.engine != "auto" or not aggregations or not isinstance(plan.root, SourceNode):
        return None

    source = plan.root.source
    capabilities = source.capabilities
    rows = source.native_data
    if not capabilities.reiterable or not capabilities.ordered or type(rows) not in (list, tuple):
        return None

    try:
        from fpstreams import _native
    except ImportError:
        return None

    if _native_execution_unsafe():
        return None

    if kinds == ("sum",) and len(aggregations) == 1:
        return _try_native_pair_sum_rows(_native, rows, aggregations[0][0])

    if len(aggregations) != len(kinds):
        return None
    lanes: list[tuple[int, int | str | None, str]] = []
    output_names: set[str] = set()
    for (output_name, _aggregation), kind in zip(aggregations, kinds, strict=True):
        if _BUILTIN_TYPE(output_name) is not str:
            return None
        lane = _encode_native_multi_group_lane(
            kind,
            None if kind == "count" else 1,
            output_name,
        )
        if lane is None:
            return None
        lanes.append(lane)
        output_names.add(output_name)

    kernel = getattr(_native, "group_multi_i64_exact_pairs", None)
    if not callable(kernel):
        return None
    key_name = "\0fpstreams_pair_key"
    while key_name in output_names:
        key_name += "\0"
    grouped = kernel(rows, key_name, tuple(lanes))
    if grouped is None:
        return None
    return {row.pop(key_name): row for row in grouped}


def try_retained_arrow_unique_join(plan: PhysicalPlan) -> list[dict[str, Any]] | None:
    """Materialize one guarded top-level retained Arrow m:1 join by column position."""
    return _try_retained_arrow_unique_join(plan, import_module)


def _record_native_join_fallback(plan: PhysicalPlan, reason: str) -> None:
    """Record an observed shortcut refusal without inspecting or replaying input rows."""
    from fpstreams.engine.runtime.report import _record_direct_strategy

    _record_direct_strategy(plan, "native_join_fallback", reason)


def try_native_record_join(plan: PhysicalPlan) -> list[dict[str, Any]] | None:
    """Materialize one guarded top-level exact-record join without opening either source."""
    root = plan.root
    if not isinstance(root, JoinPhysicalNode):
        return None
    if plan.terminal.name != "list" or plan.engine != "auto":
        _record_native_join_fallback(plan, "native join requires an automatic list terminal")
        return None
    if (
        root.native_direct_fields is None
        and not root.native_callable_unique
        and not root.native_callable_many
    ):
        _record_native_join_fallback(plan, "join plan has no eligible native record specialization")
        return None
    if (
        not isinstance(root.left, SourcePhysicalNode)
        or not isinstance(root.right, SourcePhysicalNode)
        or not root.left.source.capabilities.reiterable
        or not root.right.source.capabilities.reiterable
    ):
        _record_native_join_fallback(plan, "native join requires two reiterable leaf sources")
        return None
    left = root.left.source.native_data
    right = root.right.source.native_data
    if type(left) not in (list, tuple) or type(right) not in (list, tuple):
        _record_native_join_fallback(
            plan, "native join requires retained exact list or tuple inputs"
        )
        return None

    try:
        from fpstreams import _native
    except ImportError:
        _record_native_join_fallback(plan, "native extension could not be imported")
        return None

    direct = root.native_direct_fields
    if direct is not None:
        if (integer_join := root.native_record_i64) is not None:
            direct_rows = _try_native_i64_record_join(
                _native, root, left, right, integer_join, _RECORD_JOIN_MAX_FIELDS
            )
            if direct_rows is not None:
                return direct_rows
        direct_rows = _try_native_direct_record_join(
            _native,
            root,
            left,
            right,
            direct.left_field,
            direct.right_field,
            many=root.spec.logical.validate == "m:m",
        )
        if direct_rows is not None:
            return direct_rows
        joined = _try_native_hashable_record_join(
            _native,
            root,
            left,
            right,
            root.spec.left_key,
            root.spec.right_key,
            many=root.spec.logical.validate == "m:m",
            allow_namedtuple=False,
        )
    else:
        joined = _try_native_hashable_record_join(
            _native,
            root,
            left,
            right,
            root.spec.left_key,
            root.spec.right_key,
            many=root.native_callable_many,
            allow_namedtuple=True,
        )
    if joined is None:
        _record_native_join_fallback(
            plan,
            "native join adapters declined; the specific rejection reason is unknown",
        )
    return joined


def _try_direct_python_group_list(
    node: GroupAggregatePhysicalNode,
) -> list[dict[str, Any]] | None:
    """Materialize one canonical Python group directly from its leaf source."""
    if node.partitions is not None or not isinstance(node.input, SourcePhysicalNode):
        return None
    values = node.input.source.open()
    return list(_execute_python_group_values(values, node))


def try_direct_group_list(
    plan: PhysicalPlan,
) -> tuple[list[dict[str, Any]] | None, PhysicalPlan]:
    """Return a directly materialized group result, or a no-retry fallback plan.

    A top-level list terminal can return fixed-state Python or native materialization without
    forwarding every output row through the relational generators. If a speculative native ABI
    declines, clear its markers in the local immutable plan so the canonical fallback does not
    repeat that scan.
    """
    root = plan.root
    if plan.terminal.name != "list" or not isinstance(root, GroupAggregatePhysicalNode):
        return None, plan
    if root.adaptive_group is not None:
        supported, estimate = _adaptive_group_source_estimate(root)
        if supported:
            with QueryRuntime(plan.limits) as runtime:
                runtime.memory.refresh()
                use_adaptive = estimate is None or estimate > runtime.memory.available_bytes
            if use_adaptive:
                return None, plan
    has_backend_marker = not (
        root.composite_count_sum is None
        and root.arrow_i64_sum is None
        and root.adaptive_group is None
        and root.numpy_group is None
        and root.native_pair_i64_expr_sum is None
        and root.native_i64_sum is None
        and root.native_record_i64_sum is None
        and root.native_fixed_i64_group is None
    )
    if plan.engine != "auto" or not has_backend_marker:
        return _try_direct_python_group_list(root), plan

    from fpstreams.engine.execution.relational.arrow_group import (
        _try_arrow_float_group_aggregate,
    )

    with QueryRuntime(plan.limits) as runtime:
        float_rows = _try_arrow_float_group_aggregate(root, runtime)
    if float_rows is not None:
        from fpstreams.engine.runtime.report import _record_direct_strategy

        _record_direct_strategy(
            plan,
            "arrow_direct",
            "retained Arrow float lanes used sequential native reduction states",
        )
        return float_rows, plan

    group_rows = _try_arrow_group_sum(root)
    numpy_direct = False
    rust_direct = False
    if group_rows is None:
        group_rows = _numpy_group_aggregate(
            root,
            chunk_rows=_NUMPY_GROUP_CHUNK_ROWS,
        )
        numpy_direct = group_rows is not None
    if group_rows is None:
        group_rows = _try_native_group_sum(root)
        rust_direct = group_rows is not None
    if group_rows is not None:
        if numpy_direct or rust_direct:
            from fpstreams.engine.runtime.report import _record_direct_strategy

            _record_direct_strategy(
                plan,
                "numpy_direct" if numpy_direct else "rust_direct",
                (
                    "bounded NumPy columns supplied grouped aggregation without row boxing"
                    if numpy_direct
                    else "bounded exact records supplied grouped aggregation in Rust"
                ),
            )
        return group_rows, plan
    fallback_root = replace(
        root,
        composite_count_sum=None,
        arrow_i64_sum=None,
        native_pair_i64_expr_sum=None,
        native_i64_sum=None,
        native_record_i64_sum=None,
        native_fixed_i64_group=None,
        numpy_group=None,
    )
    group_rows = _try_direct_python_group_list(fallback_root)
    if group_rows is not None:
        return group_rows, plan
    return None, replace(plan, root=fallback_root)


def try_direct_global_list(
    plan: PhysicalPlan,
) -> tuple[list[dict[str, Any]] | None, PhysicalPlan]:
    """Materialize one guarded top-level global result without a forwarding runtime."""
    root = plan.root
    if (
        plan.terminal.name != "list"
        or plan.engine != "auto"
        or not isinstance(root, GlobalAggregatePhysicalNode)
        or (
            not isinstance(root.arrow_i64_sum, ArrowGlobalAggregateSpec)
            and root.numpy_global is None
        )
    ):
        return None, plan
    fallback_plan = plan
    if isinstance(root.arrow_i64_sum, ArrowGlobalAggregateSpec):
        input_node = root.input
        if isinstance(input_node, PipelinePhysicalNode):
            input_node = input_node.input
        if (
            isinstance(input_node, SourcePhysicalNode)
            and isinstance(input_node.source.native_data, ArrowBatchSource)
            and input_node.source.native_data.kind == "parquet"
        ):
            return None, plan
        result = _try_arrow_global_reduction(root, plan)
        if result is not None:
            return [result], plan
        root = replace(root, arrow_i64_sum=None)
        fallback_plan = replace(plan, root=root)
    if root.numpy_global is None or root.exact_count_name is not None:
        return None, fallback_plan
    result = _numpy_global_aggregate(
        root,
        chunk_rows=_NUMPY_GLOBAL_CHUNK_ROWS,
    )
    if result is not None:
        from fpstreams.engine.runtime.report import _record_direct_strategy

        _record_direct_strategy(
            plan,
            "numpy_direct",
            "bounded NumPy columns supplied global aggregation without row boxing",
        )
        return [result], plan
    return None, replace(fallback_plan, root=replace(root, numpy_global=None))


def _execute_global_aggregate(
    root: GlobalAggregatePhysicalNode,
    runtime: QueryRuntime,
    outer_plan: PhysicalPlan | None,
) -> Iterator[Any]:
    """Execute the existing global aggregate routes with their generator lifetimes."""
    exact_count = _try_exact_global_count(root)
    if exact_count is not None:
        yield exact_count
    else:
        arrow_count = _try_arrow_global_count(root)
        if arrow_count is not None:
            yield arrow_count
        else:
            columnar_reduction = _try_arrow_global_reduction(root, outer_plan)
            if columnar_reduction is not None:
                yield columnar_reduction
            else:
                numpy_reduction = _numpy_global_aggregate(
                    root,
                    chunk_rows=_NUMPY_GLOBAL_CHUNK_ROWS,
                )
                if numpy_reduction is not None:
                    from fpstreams.engine.runtime.report import _record_direct_strategy

                    _record_direct_strategy(
                        outer_plan,
                        "numpy_direct",
                        "bounded NumPy columns supplied global aggregation without row boxing",
                    )
                    yield numpy_reduction
                else:
                    native_reduction = _try_native_global_i64_aggregate(root)
                    native_reason = (
                        "one retained exact-record scan reduced multiple i64 lanes in Rust"
                    )
                    if native_reduction is None:
                        native_reduction = _try_native_record_global_sum(root)
                        native_reason = "one retained exact-record i64 field was reduced in Rust"
                    if native_reduction is not None:
                        from fpstreams.engine.runtime.report import (
                            _record_direct_strategy,
                        )

                        _record_direct_strategy(
                            outer_plan,
                            "rust_direct",
                            native_reason,
                        )
                        yield native_reduction
                    else:
                        values = execute_relational(root.input, runtime)
                        yield run_collector_program(values, root.aggregations.collectors)
    return


def _one_shot_source_ids(root: PhysicalRelNode) -> set[int]:
    """Inspect source ownership in a plan without opening any branch."""
    result: set[int] = set()
    pending = [root]
    while pending:
        node = pending.pop()
        if isinstance(node, SourcePhysicalNode):
            if not node.source.capabilities.reiterable:
                result.add(id(node.source))
        elif isinstance(
            node,
            (
                PipelinePhysicalNode,
                GroupAggregatePhysicalNode,
                SortedGroupAggregatePhysicalNode,
                GlobalAggregatePhysicalNode,
            ),
        ):
            pending.append(node.input)
        elif isinstance(node, (JoinPhysicalNode, MergeSortedPhysicalNode, SortedJoinPhysicalNode)):
            pending.extend((node.left, node.right))
        else:
            raise TypeError(f"unsupported physical relation: {type(node).__name__}")
    return result


class _SortedOwnedIterator(Iterator[Any]):
    """Keep prepared leaf ownership idempotent across nested execution scopes."""

    def __init__(self, iterator: Iterator[Any]) -> None:
        self.iterator = iterator
        self.closed = False

    def __iter__(self) -> _SortedOwnedIterator:
        return self

    def __next__(self) -> Any:
        return next(self.iterator)

    def close(self) -> None:
        if not self.closed:
            self.closed = True
            close_iterators((self.iterator,))


def _prepare_sorted_branch(
    root: PhysicalRelNode,
    owners: dict[int, _SortedOwnedIterator],
) -> PhysicalRelNode:
    """Acquire leaf iterators without pulling, only within a new sorted pair."""
    if isinstance(root, SourcePhysicalNode):
        iterator = root.source.open()
        if id(iterator) in owners:
            raise ValueError("sorted inputs opened the same iterator")
        owned = (
            iterator
            if isinstance(iterator, _SortedOwnedIterator)
            else _SortedOwnedIterator(iterator)
        )
        owners[id(iterator)] = owned
        return replace(root, source=Source.defer(lambda: owned))
    if isinstance(root, (JoinPhysicalNode, MergeSortedPhysicalNode, SortedJoinPhysicalNode)):
        return replace(
            root,
            left=_prepare_sorted_branch(root.left, owners),
            right=_prepare_sorted_branch(root.right, owners),
        )
    if isinstance(
        root,
        (
            PipelinePhysicalNode,
            GroupAggregatePhysicalNode,
            SortedGroupAggregatePhysicalNode,
            GlobalAggregatePhysicalNode,
        ),
    ):
        return replace(root, input=_prepare_sorted_branch(root.input, owners))
    raise TypeError(f"unsupported sorted branch: {type(root).__name__}")


@contextmanager
def _sorted_pair_sources(
    left: PhysicalRelNode,
    right: PhysicalRelNode,
    runtime: QueryRuntime,
) -> Generator[tuple[Source[Any], Source[Any], bool], None, None]:
    """Open both sorted branch source trees before either can pull a row."""
    shared = bool(_one_shot_source_ids(left) & _one_shot_source_ids(right))
    if shared:
        yield _pipeline_source(left, runtime), _pipeline_source(right, runtime), True
        return
    owners: dict[int, _SortedOwnedIterator] = {}
    with closing_iterators(owners.values()):
        prepared_left = _prepare_sorted_branch(left, owners)
        prepared_right = _prepare_sorted_branch(right, owners)
        yield (
            _pipeline_source(prepared_left, runtime),
            _pipeline_source(prepared_right, runtime),
            False,
        )


def execute_relational(
    root: PhysicalRelNode,
    runtime: QueryRuntime,
    outer_plan: PhysicalPlan | None = None,
) -> Iterator[Any]:
    """Lazily execute a relational root while its owning query runtime remains active."""
    if isinstance(root, SourcePhysicalNode):
        source_iterator = root.source.open()
        active_error: BaseException | None = None
        try:
            # This layer owns the iterator close.
            for item in source_iterator:  # noqa: UP028
                yield item
        except BaseException as error:
            active_error = error
            raise
        finally:
            close_iterators((source_iterator,), active_error=active_error)
        return
    if isinstance(root, PipelinePhysicalNode):
        source = _pipeline_source(root.input, runtime)
        yield from execute(
            Pipeline(source, _physical_operations(root.stages), root.engine, root.parallel),
            runtime=runtime,
        )
        return
    if isinstance(root, MergeSortedPhysicalNode):
        from fpstreams.engine.execution.pipelines.sorted_streams import (
            merge_sorted_values,
        )
        from fpstreams.engine.runtime.report import _record_direct_strategy

        _record_direct_strategy(
            outer_plan, "python_sorted_merge", "explicit sorted merge execution"
        )

        with _sorted_pair_sources(root.left, root.right, runtime) as (
            left_source,
            right_source,
            shared,
        ):
            yield from merge_sorted_values(
                left_source,
                right_source,
                root.key,
                shared_one_shot=shared,
            )
        return
    if isinstance(root, SortedJoinPhysicalNode):
        from fpstreams.engine.execution.pipelines.sorted_streams import join_sorted_rows
        from fpstreams.engine.runtime.report import _record_direct_strategy

        _record_direct_strategy(outer_plan, "python_sorted_join", "explicit sorted join execution")

        with _sorted_pair_sources(root.left, root.right, runtime) as (
            left_source,
            right_source,
            shared,
        ):
            yield from join_sorted_rows(
                left_source,
                right_source,
                left_key=root.spec.left_key,
                right_key=root.spec.right_key,
                shared_names=set(root.spec.shared_names),
                how=root.spec.logical.how,
                suffix=root.spec.logical.suffix,
                validate=root.spec.logical.validate,
                max_right_group_rows=root.max_right_group_rows,
                max_matches_per_left=root.max_matches_per_left,
                max_output_rows=root.max_output_rows,
                shared_one_shot=shared,
            )
        return
    if isinstance(root, JoinPhysicalNode):
        yield from _execute_join(root, runtime, execute_relational, outer_plan)
        return
    if isinstance(root, SortedGroupAggregatePhysicalNode):
        from fpstreams.engine.execution.pipelines.sorted_streams import (
            aggregate_sorted_rows,
        )
        from fpstreams.engine.runtime.report import _record_direct_strategy

        _record_direct_strategy(
            outer_plan, "python_sorted_group", "explicit sorted group execution"
        )

        yield from aggregate_sorted_rows(
            _pipeline_source(root.input, runtime), root.keys, root.aggregations
        )
        return
    if isinstance(root, GroupAggregatePhysicalNode):
        yield from _execute_group_aggregate(root, runtime, outer_plan)
        return
    if isinstance(root, GlobalAggregatePhysicalNode):
        yield from _execute_global_aggregate(root, runtime, outer_plan)
        return
    raise TypeError(f"unsupported physical relation: {type(root).__name__}")


def _pipeline_source(root: PhysicalRelNode, runtime: QueryRuntime) -> Source[Any]:
    """Convert a relational branch to a compatibility source without opening it early."""
    if isinstance(root, SourcePhysicalNode):
        return root.source
    return Source.defer(lambda: execute_relational(root, runtime))


def _physical_operations(nodes: tuple[PhysicalNode, ...]) -> tuple[Any, ...]:
    """Read canonical operation payloads from compiled unary stages."""
    from fpstreams.engine.execution.pipelines.physical import (
        operations_from_physical_nodes,
    )

    return operations_from_physical_nodes(nodes)


def _execute_python_group_values(
    values: Iterator[Any],
    node: GroupAggregatePhysicalNode,
) -> Iterator[dict[str, Any]]:
    """Return the lazy collector iterator for the canonical Python group path."""
    return _execute_authoritative_group(values, node)


def _adaptive_group_source_estimate(
    node: GroupAggregatePhysicalNode,
) -> tuple[bool, int | None]:
    """Admit typed primitive sources with project-owned mergeable numeric lanes."""
    spec = node.adaptive_group
    if spec is None:
        return False, None
    input_node = node.input
    if isinstance(input_node, PipelinePhysicalNode):
        if input_node.field_sources is None:
            return False, None
        field_sources = dict(input_node.field_sources)
        while isinstance(input_node, PipelinePhysicalNode):
            input_node = input_node.input
    elif isinstance(input_node, SourcePhysicalNode):
        field_sources = {}
    else:
        return False, None

    if not isinstance(input_node, SourcePhysicalNode):
        return False, None
    source = input_node.source.native_data
    schema = source.resolve_schema() if isinstance(source, ArrowBatchSource) else None
    if not field_sources:
        from fpstreams.data.tabular.adapters.numpy import NumpyRowSource

        if type(source) is NumpyRowSource:
            field_sources = {name: name for name in source.columns}
        elif schema is not None:
            field_sources = {name: name for name in schema.names}
        else:
            return False, None

    required_fields = (
        *spec.key_fields,
        *(lane.value_field for lane in spec.lanes if lane.value_field is not None),
    )
    if any(name not in field_sources for name in required_fields):
        return False, None
    if isinstance(source, ArrowBatchSource) and schema is not None:
        pa_types = import_module("pyarrow").types
        source_fields = tuple(field_sources[name] for name in required_fields)
        indexes = tuple(schema.get_field_index(name) for name in source_fields)
        if any(index < 0 for index in indexes):
            return False, None
        for field_name in spec.key_fields:
            data_type = schema.field(field_sources[field_name]).type
            if pa_types.is_dictionary(data_type):
                data_type = data_type.value_type
            if not (
                pa_types.is_null(data_type)
                or pa_types.is_boolean(data_type)
                or pa_types.is_integer(data_type)
                or pa_types.is_string(data_type)
                or pa_types.is_large_string(data_type)
                or pa_types.is_binary(data_type)
                or pa_types.is_large_binary(data_type)
            ):
                return False, None
        for lane in spec.lanes:
            if lane.kind not in {"sum", "min", "max", "mean", "variance", "std"}:
                continue
            if lane.value_field is None:
                return False, None
            field = schema.field(field_sources[lane.value_field])
            if field.nullable and source.kind == "reader":
                return False, None
            integer_lane = pa_types.is_integer(field.type)
            float_lane = pa_types.is_floating(field.type) and lane.kind in {
                "sum",
                "mean",
                "variance",
                "std",
            }
            if not (integer_lane or float_lane):
                return False, None
        row_count = input_node.source.current_exact_size()
        key_types = tuple(schema.field(field_sources[name]).type for name in spec.key_fields)
        key_types = tuple(
            data_type.value_type if pa_types.is_dictionary(data_type) else data_type
            for data_type in key_types
        )
        variable_width = any(
            pa_types.is_string(data_type)
            or pa_types.is_large_string(data_type)
            or pa_types.is_binary(data_type)
            or pa_types.is_large_binary(data_type)
            for data_type in key_types
        )
        if row_count is None or (source.materialized_data is None and variable_width):
            return True, None
        source_bytes = (
            sum(source.materialized_data.column(index).nbytes for index in set(indexes))
            if source.materialized_data is not None
            else 0
        )
        state_bytes_per_row = 512 + len(spec.key_fields) * 96 + len(spec.lanes) * 96
        return True, row_count * state_bytes_per_row + source_bytes
    from fpstreams.data.tabular.adapters.numpy import NumpyRowSource

    supported = bool(
        type(source) is NumpyRowSource
        and source.array.dtype.kind in "biu"
        and all(name in source.columns for name in field_sources.values())
    )
    if not supported:
        return False, None
    state_bytes_per_row = 512 + len(spec.key_fields) * 96 + len(spec.lanes) * 96
    return True, len(source) * state_bytes_per_row + source.array.nbytes


def _adaptive_group_required(node: GroupAggregatePhysicalNode, runtime: QueryRuntime) -> bool:
    runtime.memory.refresh()
    supported, estimate = _adaptive_group_source_estimate(node)
    return supported and (estimate is None or estimate > runtime.memory.available_bytes)


def _adaptive_arrow_group_rows(
    node: GroupAggregatePhysicalNode,
    spec: AdaptiveGroupSpec,
    runtime: QueryRuntime,
    source_node: SourcePhysicalNode,
    prefix: Any | None = None,
    operations: tuple[Any, ...] = (),
) -> Iterator[tuple[Any, ...]]:
    """Feed adaptive groups from bounded Arrow columns and structured prefixes."""
    fields = tuple(
        dict.fromkeys(
            (
                *spec.key_fields,
                *(lane.value_field for lane in spec.lanes if lane.value_field is not None),
            )
        )
    )
    source = source_node.source.open_native(ArrowBatchSource)
    if prefix is None:
        batches = source.open_batches(columns=fields)
    else:
        from fpstreams.engine.execution.arrow import (
            _projection_scan_columns,
            _scan_equality,
            _scan_range_predicate,
            execute_arrow_columnar_batch,
        )
        from fpstreams.engine.execution.pipelines.sync import execute_operations
        from fpstreams.engine.planning.backends.arrow import _projection_is_current
        from fpstreams.engine.planning.backends.arrow.source import batch_to_rows

        scan_columns = _projection_scan_columns(prefix, descriptor=source)
        batches = source.open_batches(
            columns=scan_columns,
            projection_check=lambda: _projection_is_current(prefix),
            equality=_scan_equality(prefix) if source.kind == "parquet" else None,
            range_predicate=(_scan_range_predicate(prefix) if source.kind == "parquet" else None),
        )
    with closing_iterators((batches,)):
        for batch in batches:
            if not batch.num_rows:
                continue
            if prefix is not None:
                transformed = execute_arrow_columnar_batch(batch, prefix)
                if transformed is None:
                    yield from (
                        tuple(row[name] for name in fields)
                        for row in execute_operations(
                            iter(batch_to_rows(batch)), operations, runtime=runtime
                        )
                    )
                    continue
                batch = transformed
            offset = 0
            row_bytes = max(1, batch.nbytes // batch.num_rows)
            while offset < batch.num_rows:
                runtime.memory.refresh()
                per_row = row_bytes * 2 + 64 * len(fields)
                rows = max(1, (runtime.memory.available_bytes - 4 * 1024) // per_row)
                current = batch.slice(offset, min(rows, batch.num_rows - offset))
                workspace = max(
                    1024,
                    current.nbytes * 2 + current.num_rows * 64 * len(fields),
                )
                if not runtime.memory.reserve(workspace):
                    raise BufferLimitError(
                        "adaptive Arrow group batch exceeds available query memory "
                        f"{runtime.memory.available_bytes}; estimated={workspace}"
                    )
                runtime.memory.account(workspace, reclaimable=True)
                column_values: tuple[list[Any], ...] = ()
                try:
                    indexes = tuple(current.schema.get_field_index(name) for name in fields)
                    column_values = tuple(current.column(index).to_pylist() for index in indexes)
                    yield from zip(*column_values, strict=True)
                finally:
                    column_values = ()
                    runtime.memory.release(workspace, reclaimable=True)
                    runtime.memory.return_reservation(workspace)
                offset += current.num_rows


def _adaptive_arrow_group_partials(
    node: GroupAggregatePhysicalNode,
    spec: AdaptiveGroupSpec,
    runtime: QueryRuntime,
) -> Iterator[dict[str, Any]] | None:
    """Feed the adaptive owner bounded Arrow count/sum partials for direct sources."""
    if (
        not isinstance(node.input, SourcePhysicalNode)
        or len(node.key_names) != 1
        or not isinstance(node.arrow_i64_sum, ArrowGroupAggregateSpec)
        or not spec.lanes
        or any(lane.kind not in {"count", "sum"} for lane in spec.lanes)
    ):
        return None
    source_node = node.input
    descriptor = source_node.source.native_data
    if not isinstance(descriptor, ArrowBatchSource):
        return None
    schema = descriptor.resolve_schema()
    if schema is None:
        return None
    pa = import_module("pyarrow")
    types = pa.types
    arrow_spec = node.arrow_i64_sum
    key_index = schema.get_field_index(arrow_spec.key_field)
    if key_index < 0:
        return None
    key_type = schema.field(key_index).type
    if types.is_dictionary(key_type):
        key_type = key_type.value_type
    if not (
        types.is_null(key_type)
        or types.is_boolean(key_type)
        or types.is_integer(key_type)
        or types.is_string(key_type)
        or types.is_large_string(key_type)
        or types.is_binary(key_type)
        or types.is_large_binary(key_type)
    ):
        return None
    for lane in arrow_spec.lanes:
        if lane.kind == "sum" and (
            lane.value_field is None
            or schema.get_field_index(lane.value_field) < 0
            or not types.is_int64(schema.field(lane.value_field).type)
        ):
            return None

    fields = tuple(
        dict.fromkeys(
            (
                arrow_spec.key_field,
                *(lane.value_field for lane in arrow_spec.lanes if lane.value_field is not None),
            )
        )
    )
    pa_compute = import_module("pyarrow.compute")
    from fpstreams.engine.execution.relational.arrow_group import (
        _try_arrow_retained_group_aggregate,
    )
    from fpstreams.engine.planning.backends.arrow.source import batch_to_rows

    def partial_rows() -> Iterator[dict[str, Any]]:
        batches = descriptor.open_batches(columns=fields)
        with closing_iterators((batches,)):
            for batch in batches:
                offset = 0
                while offset < batch.num_rows:
                    runtime.memory.refresh()
                    row_bytes = max(1, batch.nbytes // batch.num_rows)
                    per_row = row_bytes * 2 + 512 + 96 * len(arrow_spec.lanes)
                    rows = max(1, runtime.memory.available_bytes // (2 * per_row))
                    current = batch.slice(offset, min(rows, batch.num_rows - offset))
                    workspace = max(
                        4 * 1024,
                        current.nbytes * 2 + current.num_rows * (512 + 96 * len(arrow_spec.lanes)),
                    )
                    if not runtime.memory.reserve(workspace):
                        raise BufferLimitError(
                            "adaptive Arrow group batch exceeds available query memory "
                            f"{runtime.memory.available_bytes}; estimated={workspace}"
                        )
                    runtime.memory.account(workspace, reclaimable=True)
                    try:
                        partials = _try_arrow_retained_group_aggregate(
                            current,
                            arrow_spec,
                            node.key_names[0],
                            pa,
                            pa_compute,
                        )
                        if partials is not None:
                            yield from partials
                        else:
                            for row in batch_to_rows(current):
                                yield {
                                    node.key_names[0]: row[arrow_spec.key_field],
                                    **{
                                        lane.output_name: (
                                            1 if lane.value_field is None else row[lane.value_field]
                                        )
                                        for lane in arrow_spec.lanes
                                    },
                                }
                    finally:
                        runtime.memory.release(workspace, reclaimable=True)
                        runtime.memory.return_reservation(workspace)
                    offset += current.num_rows

    return partial_rows()


def _execute_group_aggregate(
    node: GroupAggregatePhysicalNode,
    runtime: QueryRuntime,
    outer_plan: PhysicalPlan | None = None,
) -> Iterator[dict[str, Any]]:
    """Aggregate first-seen groups directly from a physical branch iterator."""
    spec = node.adaptive_group
    from fpstreams.engine.execution.relational.arrow_group import (
        _try_arrow_float_group_aggregate,
    )

    float_rows = _try_arrow_float_group_aggregate(node, runtime)
    if float_rows is not None:
        from fpstreams.engine.runtime.report import _record_direct_strategy

        _record_direct_strategy(
            outer_plan,
            "arrow_direct",
            "retained Arrow float lanes used sequential native reduction states",
        )
        yield from float_rows
        return
    if node.partitions is None and spec is not None and _adaptive_group_required(node, runtime):
        from fpstreams.engine.runtime.report import _record_direct_strategy

        partials = _adaptive_arrow_group_partials(node, spec, runtime)
        if partials is not None:
            partial_lanes = tuple(
                (lane.output_name, "sum", itemgetter(lane.output_name), lane.ddof)
                for lane in spec.lanes
            )
            _record_direct_strategy(
                outer_plan,
                "arrow_adaptive_group",
                "bounded Arrow count/sum partials merge into QueryMemory-owned group state",
            )
            yield from adaptive_group_aggregate(
                partials,
                key_names=node.key_names,
                key_selectors=(itemgetter(node.key_names[0]),),
                lanes=partial_lanes,
                tempdir=node.tempdir,
                runtime=runtime,
            )
            return

        _record_direct_strategy(
            outer_plan,
            "python_adaptive_group",
            "typed primitive keys and built-in numeric lanes use QueryMemory and "
            "external partitions when needed",
        )
        arrow_input = node.input
        arrow_source_node = (
            arrow_input
            if isinstance(arrow_input, SourcePhysicalNode)
            else arrow_input.input
            if isinstance(arrow_input, PipelinePhysicalNode)
            and isinstance(arrow_input.input, SourcePhysicalNode)
            else None
        )
        arrow_source = None if arrow_source_node is None else arrow_source_node.source.native_data
        arrow_prefix = None
        arrow_operations: tuple[Any, ...] = ()
        if (
            isinstance(arrow_source, ArrowBatchSource)
            and isinstance(arrow_source_node, SourcePhysicalNode)
            and isinstance(arrow_input, PipelinePhysicalNode)
        ):
            from fpstreams.engine.execution.relational.arrow_source import (
                planning_operations,
            )
            from fpstreams.engine.planning.backends.arrow import (
                plan_arrow_table_prefix,
            )

            planned_operations = planning_operations(arrow_input.stages)
            if planned_operations is None:
                arrow_source = None
            else:
                arrow_operations = planned_operations
            if arrow_source is not None and arrow_operations:
                pipeline = Pipeline(
                    arrow_source_node.source,
                    arrow_operations,
                    arrow_input.engine,
                    arrow_input.parallel,
                )
                arrow_prefix = plan_arrow_table_prefix(pipeline)
                if arrow_prefix is None or arrow_prefix.operation_count != len(arrow_operations):
                    arrow_source = None
        key_selectors: tuple[Callable[[Any], Any], ...]
        lane_selectors: tuple[tuple[str, str, Callable[[Any], Any] | None, int], ...]
        if isinstance(arrow_source, ArrowBatchSource) and isinstance(
            arrow_source_node, SourcePhysicalNode
        ):
            values = _adaptive_arrow_group_rows(
                node,
                spec,
                runtime,
                arrow_source_node,
                arrow_prefix,
                arrow_operations,
            )
            indexes = {
                name: index
                for index, name in enumerate(
                    dict.fromkeys(
                        (
                            *spec.key_fields,
                            *(
                                lane.value_field
                                for lane in spec.lanes
                                if lane.value_field is not None
                            ),
                        )
                    )
                )
            }
            key_selectors = tuple(itemgetter(indexes[name]) for name in spec.key_fields)
            lane_selectors = tuple(
                (
                    lane.output_name,
                    lane.kind,
                    None if lane.value_field is None else itemgetter(indexes[lane.value_field]),
                    lane.ddof,
                )
                for lane in spec.lanes
            )
        else:
            values = execute_relational(node.input, runtime)
            key_selectors = node.keys
            lane_selectors = tuple(
                (
                    lane.output_name,
                    lane.kind,
                    None if lane.value_field is None else compile_selector(lane.value_field),
                    lane.ddof,
                )
                for lane in spec.lanes
            )
        yield from adaptive_group_aggregate(
            values,
            key_names=node.key_names,
            key_selectors=key_selectors,
            lanes=lane_selectors,
            tempdir=node.tempdir,
            runtime=runtime,
        )
        return
    if node.partitions is not None:
        # This must run in the eager executor rather than only inside the spill
        # generator: Source.open() atomically claims a one-shot input.
        require_spill_file_budget(runtime, "group_by")
    group_rows = _try_arrow_group_sum(node)
    numpy_direct = False
    rust_direct = False
    if group_rows is None:
        group_rows = _numpy_group_aggregate(
            node,
            chunk_rows=_NUMPY_GROUP_CHUNK_ROWS,
        )
        numpy_direct = group_rows is not None
    if group_rows is None:
        group_rows = _try_native_group_sum(node)
        rust_direct = group_rows is not None
    if group_rows is not None:
        if numpy_direct or rust_direct:
            from fpstreams.engine.runtime.report import _record_direct_strategy

            _record_direct_strategy(
                outer_plan,
                "numpy_direct" if numpy_direct else "rust_direct",
                (
                    "bounded NumPy columns supplied grouped aggregation without row boxing"
                    if numpy_direct
                    else "bounded exact records supplied grouped aggregation in Rust"
                ),
            )
        yield from group_rows
        return

    # Source.open() already owns claim handling. Opening a leaf
    # here removes one forwarding generator from aggregation hot loops; nested
    # relational inputs still require the recursive executor.
    values = (
        node.input.source.open()
        if isinstance(node.input, SourcePhysicalNode)
        else execute_relational(node.input, runtime)
    )
    items = tuple(
        zip(
            node.aggregations.collectors.layout.names,
            node.aggregations.collectors.layout.collectors,
            strict=True,
        )
    )
    if node.partitions is not None:
        spill_count = node.spill_count
        count_spec = (
            (spill_count.key_field, spill_count.output_name) if spill_count is not None else None
        )
        yield from spilled_group_aggregate(
            values,
            key_names=node.key_names,
            keys=node.keys,
            aggregation_items=cast(Any, items),
            partitions=node.partitions,
            tempdir=node.tempdir,
            limits=node.limits or SpillLimits(),
            runtime=runtime,
            count_spec=count_spec,
        )
        return
    yield from _execute_python_group_values(values, node)


def _try_exact_global_count(node: GlobalAggregatePhysicalNode) -> dict[str, Any] | None:
    """Return one trusted direct source size."""
    name = node.exact_count_name
    if (
        name is None
        or not isinstance(node.input, SourcePhysicalNode)
        or not node.input.source.capabilities.reiterable
    ):
        return None
    descriptor = node.input.source.native_data
    descriptor_type = _BUILTIN_TYPE(descriptor)
    if (
        descriptor_type.__module__ == "fpstreams.data.tabular.adapters.numpy"
        and descriptor_type.__name__ == "NumpyRowSource"
    ):
        from fpstreams.data.tabular.adapters.numpy import (
            NumpyRowSource,
            guarded_numpy_identity_source,
        )

        if descriptor_type is not NumpyRowSource or (
            guarded_numpy_identity_source(
                node.input.source,
                observers=False,
                exact_names=False,
            )
            is None
        ):
            return None
    if isinstance(descriptor, ArrowBatchSource):
        from fpstreams.engine.execution.arrow import observe_arrow_batch_rows

        node.input.source.open_native(ArrowBatchSource)
        batches = descriptor.open_batches()
        active_error: BaseException | None = None
        try:
            for batch in batches:
                observe_arrow_batch_rows(batch)
        except BaseException as error:
            active_error = error
            raise
        finally:
            close_iterators((batches,), active_error=active_error)
    size = node.input.source.current_exact_size()
    return None if size is None else {name: size}


def _try_native_record_global_sum(
    node: GlobalAggregatePhysicalNode,
) -> dict[str, Any] | None:
    """Reduce one retained exact-record i64 field or leave it unopened for fallback."""
    spec = node.native_record_i64_sum
    if spec is None or not isinstance(node.input, SourcePhysicalNode) or _native_execution_unsafe():
        return None
    source = node.input.source.native_data
    if type(source) not in (list, tuple):
        return None
    try:
        from fpstreams import _native
    except ImportError:
        return None
    kernel = getattr(_native, "global_sum_i64_dict_rows", None)
    if not callable(kernel):
        return None
    result = kernel(source, spec.value_field)
    return None if result is None else {spec.output_name: result}


def _try_native_global_i64_aggregate(
    node: GlobalAggregatePhysicalNode,
) -> dict[str, Any] | None:
    """Reduce ordered exact tuple/dict lanes or leave the retained source untouched."""
    spec = node.native_multi_i64
    if (
        not isinstance(spec, NativeGlobalI64AggregateSpec)
        or not isinstance(node.input, SourcePhysicalNode)
        or _native_execution_unsafe()
    ):
        return None
    source = node.input.source.native_data
    if type(source) not in (list, tuple):
        return None
    if spec.row_kind == "tuple":
        isize_min = -_SYS_MAXSIZE - 1
        if _BUILTIN_ANY(
            lane.value_selector is not None
            and (
                _BUILTIN_TYPE(lane.value_selector) is not _BUILTIN_INT
                or lane.value_selector < isize_min
                or lane.value_selector > _SYS_MAXSIZE
            )
            for lane in spec.lanes
        ):
            return None
    try:
        from fpstreams import _native
    except ImportError:
        return None
    kernel_name = (
        "global_multi_i64_rows" if spec.row_kind == "tuple" else "global_multi_i64_dict_rows"
    )
    kernel = _BUILTIN_GETATTR(_native, kernel_name, None)
    if not _BUILTIN_CALLABLE(kernel):
        return None
    lanes: list[tuple[int, int | str | None, str]] = []
    for lane in spec.lanes:
        encoded = _encode_native_multi_group_lane(
            lane.kind,
            lane.value_selector,
            lane.output_name,
        )
        if encoded is None:
            return None
        lanes.append(encoded)
    return cast(dict[str, Any] | None, kernel(source, _BUILTIN_TUPLE(lanes)))


def _try_arrow_global_count(node: GlobalAggregatePhysicalNode) -> dict[str, Any] | None:
    """Count one guarded direct Arrow source or complete table-safe prefix."""
    if node.arrow_count_name is None or _native_execution_unsafe():
        return None
    return _try_arrow_global_count_impl(node)


def _try_arrow_global_reduction(
    node: GlobalAggregatePhysicalNode,
    outer_plan: PhysicalPlan | None = None,
) -> dict[str, Any] | None:
    """Reduce proven Arrow lanes without materializing their input rows."""
    if node.arrow_i64_sum is None or _native_execution_unsafe():
        return None
    return _try_arrow_global_reduction_impl(node, outer_plan)


def _retained_native_group_source(
    node: GroupAggregatePhysicalNode,
) -> list[Any] | tuple[Any, ...] | None:
    """Recover the exact retained source only while every source proof remains live."""
    if (
        node.engine != "auto"
        or node.parallel is not None
        or node.partitions is not None
        or type(node.input) is not SourcePhysicalNode
    ):
        return None
    source_owner = node.input.source
    if (
        type(source_owner) is not Source
        or not source_owner.capabilities.reiterable
        or not source_owner.capabilities.ordered
    ):
        return None
    retained = source_owner.retained_sequence()
    if (
        _BUILTIN_TYPE(retained) is not _BUILTIN_LIST
        and _BUILTIN_TYPE(retained) is not _BUILTIN_TUPLE
    ) or retained is not source_owner.native_data:
        return None
    return cast(list[Any] | tuple[Any, ...], retained)


def _group_selector_matches_template(function: Any, template: FunctionType) -> bool:
    """Match generated code and lookup context before checking its bound indices."""
    return (
        _BUILTIN_TYPE(function) is FunctionType
        and function.__code__ is template.__code__
        and function.__globals__ is template.__globals__
        and _BUILTIN_GETATTR(function, "__builtins__", None)
        is _BUILTIN_GETATTR(template, "__builtins__", None)
        and function.__defaults__ is template.__defaults__
        and function.__kwdefaults__ is template.__kwdefaults__
    )


def _composite_group_keys_are_live(
    node: GroupAggregatePhysicalNode, spec: CompositeCountSumSpec
) -> bool:
    """Prove both generated index selectors and their query-bound composition."""
    if len(node.keys) != 2 or not _group_selector_matches_template(
        node.select_key, _CANONICAL_GROUP_PAIR_SELECTOR
    ):
        return False
    pair = cast(FunctionType, node.select_key)
    try:
        first, second, selectors = (cell.cell_contents for cell in pair.__closure__ or ())
        if (
            _BUILTIN_TYPE(first) is not _BUILTIN_INT
            or _BUILTIN_TYPE(second) is not _BUILTIN_INT
            or (first, second) != spec.key_selectors
            or selectors is not node.keys
        ):
            return False
        for function, index in zip(node.keys, spec.key_selectors, strict=True):
            if not _group_selector_matches_template(function, _CANONICAL_GROUP_INDEX_SELECTOR):
                return False
            (cell,) = cast(FunctionType, function).__closure__ or ()
            captured = cell.cell_contents
            if _BUILTIN_TYPE(captured) is not _BUILTIN_INT or captured != index:
                return False
    except ValueError:
        return False
    return True


def _execute_authoritative_group(
    values: Iterator[Any],
    node: GroupAggregatePhysicalNode,
) -> Iterator[dict[str, Any]]:
    """Enter Collector grouping with its live lifecycle and concurrency contract."""
    yield from execute_collector_group(values, node, _native_execution_unsafe)


def _try_native_group_sum(
    node: GroupAggregatePhysicalNode,
) -> list[dict[str, Any]] | None:
    """Keep native group dispatch and proof replacements visible to owner callers."""
    return _try_native_group_sum_impl(
        node,
        NativeGroupHooks(
            _native_execution_unsafe,
            _retained_native_group_source,
            _composite_group_keys_are_live,
        ),
    )
