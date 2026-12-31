"""Container terminal dispatch and direct materialization with source-owned cleanup."""

from __future__ import annotations

import builtins
from collections.abc import Callable, Generator, Iterable, Iterator
from contextlib import contextmanager
from typing import Any

from fpstreams.core.streams._terminals import structural as _flow_structural_list
from fpstreams.engine.execution.pipelines.physical import operations_from_physical_nodes
from fpstreams.engine.execution.pipelines.sync import open_operations
from fpstreams.engine.physical.plan import (
    PhysicalPlan,
)
from fpstreams.engine.planning.model.logical import Pipeline
from fpstreams.engine.planning.model.source import (
    Source,
)
from fpstreams.engine.planning.model.sync import (
    DropOp,
    Operation,
    ParallelMapOp,
    SortOp,
    TakeOp,
)
from fpstreams.engine.runtime.limits import QueryLimits
from fpstreams.engine.runtime.ownership.iterators import (
    closing_iterators,
)
from fpstreams.engine.runtime.ownership.query import QueryRuntime
from fpstreams.engine.runtime.report import _record_direct_strategy

_BUILTIN_LIST: type[list[Any]] = builtins.list
_BUILTIN_TUPLE: type[tuple[Any, ...]] = builtins.tuple
_BUILTIN_SET: type[set[Any]] = builtins.set
_SCALAR_FUSION_MIN_ROWS = 4_096


def materialize_terminal(
    owner: Any,
    physical: PhysicalPlan,
    pipeline: Pipeline | None,
    target: str,
    materializer: Callable[[Iterable[Any]], Any],
) -> Any:
    """Select and run the direct strategy for one eager container terminal."""
    from fpstreams.engine.execution.pipelines.physical import execute_physical

    if materializer is not _BUILTIN_LIST and target == "list":
        return materializer(execute_physical(physical))
    if target == "list" and physical.root is not None:
        from fpstreams.engine.execution.relational import (
            try_direct_global_list,
            try_direct_group_list,
            try_native_record_join,
            try_retained_arrow_unique_join,
        )

        records = try_retained_arrow_unique_join(physical)
        if records is not None:
            _record_direct_strategy(
                physical,
                "arrow_direct",
                "retained Arrow columns materialized the record join",
            )
            return records
        records = try_native_record_join(physical)
        if records is not None:
            _record_direct_strategy(
                physical,
                "rust_direct",
                "guarded native record-join kernel returned the result",
            )
            return records
        rows, physical = try_direct_global_list(physical)
        if rows is not None:
            return rows
        rows, physical = try_direct_group_list(physical)
        if rows is not None:
            return rows

    if target == "list":
        from fpstreams.engine.execution.arrays.numpy_prefix import try_numpy_prefix_list

        handled, result = try_numpy_prefix_list(owner, physical, pipeline)
        if handled:
            return result
        handled, result = _try_direct_numpy_list(owner, physical, pipeline)
        if handled:
            return result
        handled, result = _try_direct_arrow_list(physical, pipeline)
        if handled:
            return result
        handled, result = _flow_structural_list.try_direct_python_structural_list(
            physical, pipeline
        )
        if handled:
            return result

    elif target == "tuple":
        if (
            materializer is _BUILTIN_TUPLE
            and pipeline is not None
            and pipeline.operations
            and type(pipeline.operations[0]) in (TakeOp, DropOp)
        ):
            handled, result = _flow_structural_list.try_direct_retained_sequence_window(
                physical, pipeline, "tuple"
            )
            if handled:
                return result

    payload = physical.backend_payload
    if (
        physical.root is None
        and pipeline is not None
        and payload is not None
        and payload.arrow_prefix is None
        and payload.native_decision is not None
        and payload.native_decision.engine == "native"
    ):
        from fpstreams.engine.execution import try_native_materialize

        handled, result = try_native_materialize(pipeline, target, payload.native_decision)
        if handled:
            return result

    handled, result = _try_direct_python_materialize(
        physical,
        pipeline,
        target,
        materializer,
    )
    return result if handled else materializer(execute_physical(physical))


def _try_retained_sort(
    physical: PhysicalPlan,
    operations: tuple[Operation, ...],
    retained_source: list[Any] | tuple[Any, ...] | range | None,
    target: str,
    materializer: Callable[[Iterable[Any]], Any],
) -> tuple[bool, list[Any] | None]:
    """Sort one eligible retained sequence while its query owns workspace."""
    if (
        target != "list"
        or materializer is not _BUILTIN_LIST
        or len(operations) != 1
        or not isinstance(operations[0], SortOp)
        or operations[0].key is not None
        or operations[0].buffer_size is not None
        or not isinstance(retained_source, (list, tuple))
    ):
        return False, None
    from fpstreams.engine.execution.pipelines.sorting import sort_retained_identity

    with QueryRuntime(physical.limits) as runtime:
        sorted_values = sort_retained_identity(
            retained_source,
            reverse=operations[0].reverse,
            runtime=runtime,
        )
    if sorted_values is None:
        return False, None
    values, native = sorted_values
    _record_direct_strategy(
        physical,
        "rust_direct" if native else "python_direct",
        "retained sequence sorted under a query workspace reservation",
    )
    return True, values


def _try_direct_python_materialize(
    physical: PhysicalPlan,
    pipeline: Pipeline | None,
    target: str,
    materializer: Callable[[Iterable[Any]], Any],
) -> tuple[bool, Any | None]:
    """Drain one selected linear Python plan without executor forwarding."""
    payload = physical.backend_payload
    python_selected = payload is None or (
        payload.arrow_prefix is None
        and payload.native_decision is not None
        and payload.native_decision.engine == "python"
    )
    if (
        physical.root is not None
        or physical.parallel is not None
        or pipeline is None
        or not python_selected
        or not _canonical_python_materializer(target, materializer)
    ):
        return False, None

    retained_source = _flow_structural_list._retained_sequence(pipeline.source)
    operations = operations_from_physical_nodes(physical.nodes)
    handled, result = _try_retained_sort(
        physical,
        operations,
        retained_source,
        target,
        materializer,
    )
    if handled:
        return True, result

    if retained_source is not None:
        scalar_loop = _direct_python_scalar_loop(physical, pipeline, retained_source)
        if scalar_loop is not None:
            with _open_direct_python_scalar_values(pipeline, scalar_loop) as iterator:
                return True, materializer(iterator)
    elif target not in ("list", "tuple"):
        return False, None

    # An opaque identity iterator may expose a user-defined __length_hint__ that the
    # canonical executor's forwarding generators intentionally hide. Every planned
    # operation produces an fpstreams-owned iterator boundary, while exact retained
    # sources have only side-effect-free built-in length hints.
    if not operations and retained_source is None:
        return False, None
    if any(isinstance(operation, ParallelMapOp) for operation in operations):
        return False, None
    with _open_direct_python_materialize_values(pipeline, operations, physical.limits) as iterator:
        return True, materializer(iterator)


@contextmanager
def _open_direct_python_materialize_values(
    pipeline: Pipeline,
    operations: tuple[Operation, ...],
    limits: QueryLimits,
) -> Generator[Iterator[Any], None, None]:
    """Own one real source open and its canonical linear iterator chain."""
    runtime = QueryRuntime(limits)
    active_error: BaseException | None = None
    try:
        source_iterator = pipeline.source.open()
        with open_operations(
            source_iterator,
            operations,
            runtime=runtime,
            fuse_callable_map_filter=True,
        ) as iterator:
            yield iterator
    except BaseException as error:
        active_error = error
        runtime.close(None if isinstance(error, GeneratorExit) else error)
        raise
    finally:
        if active_error is None:
            runtime.close()


def _canonical_python_materializer(
    target: str,
    materializer: Callable[[Iterable[Any]], Any],
) -> bool:
    """Require the exact constructor whose eager source ownership the fast path models."""
    if target == "list":
        return materializer is _BUILTIN_LIST
    if target == "tuple":
        return materializer is _BUILTIN_TUPLE
    if target == "set":
        return materializer is _BUILTIN_SET
    raise RuntimeError(f"unknown materialization target {target!r}")


def _direct_python_scalar_loop(
    physical: PhysicalPlan,
    pipeline: Pipeline | None,
    retained_source: object | None,
) -> Callable[[Iterator[Any]], Iterator[Any]] | None:
    """Return a bounded scalar loop only for a Python-selected container query."""
    exact_size = None if pipeline is None else pipeline.source.current_exact_size()
    python_selected = pipeline is not None and (
        pipeline.engine == "python"
        or (pipeline.engine == "auto" and physical.decision.selected_engine == "python")
    )
    if (
        physical.root is not None
        or pipeline is None
        or not python_selected
        or retained_source is None
        or exact_size is None
        or exact_size < _SCALAR_FUSION_MIN_ROWS
        or any(isinstance(operation, SortOp) for operation in pipeline.operations)
    ):
        return None
    from fpstreams.engine.execution.pipelines._scalar_fusion import (
        compile_scalar_fusion,
    )

    return compile_scalar_fusion(physical.nodes)


@contextmanager
def _open_direct_python_scalar_values(
    pipeline: Pipeline,
    scalar_loop: Callable[[Iterator[Any]], Iterator[Any]],
) -> Generator[Iterator[Any], None, None]:
    """Open and close the exact-container source around one generated scalar loop."""
    with QueryRuntime():
        source_iterator = pipeline.source.open()
        iterator = scalar_loop(source_iterator)
        with closing_iterators((iterator, source_iterator)):
            yield iterator


def _try_direct_python_scalar_sum(
    physical: PhysicalPlan,
    pipeline: Pipeline | None,
    start: Any,
) -> tuple[bool, Any | None]:
    """Reduce one large closed scalar Python plan without per-stage callbacks."""
    retained_source = (
        None if pipeline is None else _flow_structural_list._retained_sequence(pipeline.source)
    )
    scalar_loop = _direct_python_scalar_loop(physical, pipeline, retained_source)
    if scalar_loop is None or pipeline is None:
        return False, None
    with _open_direct_python_scalar_values(pipeline, scalar_loop) as iterator:
        return True, builtins.sum(iterator, start)


def _try_direct_numpy_list(
    owner: Any,
    physical: PhysicalPlan,
    pipeline: Pipeline | None,
) -> tuple[bool, list[Any] | None]:
    """Collect exact identity NumPy rows without executor generator forwarding."""
    from fpstreams.core.streams.flow import Flow

    if (
        type(owner) is not Flow
        or physical.root is not None
        or physical.parallel is not None
        or pipeline is None
        or pipeline.engine != "auto"
        or pipeline.parallel is not None
        or pipeline.operations
        or type(pipeline.source) is not Source
    ):
        return False, None

    from fpstreams.data.tabular.adapters.numpy import (
        NumpyRowSource,
        guarded_numpy_identity_source,
        numpy_identity_rows,
    )

    descriptor = guarded_numpy_identity_source(pipeline.source)
    if descriptor is None or not 1 <= len(descriptor.columns) <= 8:
        return False, None

    opened = pipeline.source.open_native(NumpyRowSource)
    result = numpy_identity_rows(opened)
    _record_direct_strategy(
        physical,
        "numpy_direct",
        "identity NumPy rows were collected at their retained source boundary",
    )
    return True, result


def _try_direct_arrow_list(
    physical: PhysicalPlan,
    pipeline: Pipeline | None,
) -> tuple[bool, list[Any] | None]:
    """Collect replayable Arrow rows without per-row generator forwarding."""
    if (
        physical.root is not None
        or pipeline is None
        or pipeline.engine != "auto"
        or pipeline.parallel is not None
    ):
        return False, None

    from fpstreams.data.tabular.adapters import arrow as arrow_adapter
    from fpstreams.engine.planning.backends.arrow.source import ArrowBatchSource

    descriptor = pipeline.source.native_data
    if not isinstance(descriptor, ArrowBatchSource) or descriptor.kind not in {
        "table",
        "record_batch",
    }:
        return False, None
    if pipeline.operations:
        prefix = physical.backend_payload.arrow_prefix if physical.backend_payload else None
        if (
            prefix is None
            or prefix.first_only
            or prefix.operation_count != len(pipeline.operations)
        ):
            return False, None
        from fpstreams.engine.execution.arrow import (
            _arrow_modules,
            _can_materialize_table_program,
            arrow_schema_has_primitive_rows,
            execute_arrow_prefix,
        )

        trusted = arrow_adapter.guarded_arrow_mean_source(pipeline.source)
        if trusted is None or not _can_materialize_table_program(prefix):
            return False, None
        pa, _pc = _arrow_modules()
        retained = trusted.materialized_data
        if not isinstance(
            retained, (pa.Table, pa.RecordBatch)
        ) or not arrow_schema_has_primitive_rows(pa, retained.schema):
            return False, None
        collected: list[Any] = []
        values = execute_arrow_prefix(pipeline, prefix=prefix, _collect=collected)
        if values is None:
            return False, None
        with closing_iterators((values,)):
            for _ in values:
                pass
        return True, collected
    pipeline.source.open_native(ArrowBatchSource)
    batches = descriptor.open_batches()
    result: list[Any] = []
    try:
        for batch in batches:
            result.extend(arrow_adapter.batch_to_rows(batch))
    finally:
        arrow_adapter._close(batches)
    return True, result
