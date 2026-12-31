"""Global Arrow aggregation execution and materialization."""

from __future__ import annotations

import sys
from collections.abc import Iterator
from importlib import import_module
from typing import Any, Literal

from fpstreams.core.collecting.aggregation import _MISSING
from fpstreams.core.collecting.program import (
    finish_collector_program,
    run_collector_program,
)
from fpstreams.core.collecting.statistics import OnlineStatistics
from fpstreams.engine.execution.relational.arrow_source import (
    planning_operations,
    table_from_source,
)
from fpstreams.engine.physical.plan import PhysicalPlan
from fpstreams.engine.physical.relational import (
    ArrowGlobalAggregateSpec,
    ArrowGlobalSumSpec,
    GlobalAggregatePhysicalNode,
    PipelinePhysicalNode,
    SourcePhysicalNode,
)
from fpstreams.engine.planning.backends.arrow import (
    ArrowPrefixPlan,
    plan_arrow_table_prefix,
    source_arrow_field,
)
from fpstreams.engine.planning.backends.arrow.source import (
    ArrowBatchSource,
    batch_to_rows,
)
from fpstreams.engine.planning.model.logical import Pipeline
from fpstreams.engine.runtime.ownership.iterators import close_iterators


def _try_arrow_global_count_impl(
    node: GlobalAggregatePhysicalNode,
) -> dict[str, Any] | None:
    """Count one direct Arrow source or a complete table-safe Arrow prefix."""
    name = node.arrow_count_name
    if name is None:
        return None
    if isinstance(node.input, PipelinePhysicalNode):
        pipeline_input = node.input
        if not isinstance(pipeline_input.input, SourcePhysicalNode):
            return None
        source = pipeline_input.input.source
        native_data = source.native_data
        if (
            not source.capabilities.reiterable
            or not isinstance(native_data, ArrowBatchSource)
            or native_data.kind not in {"table", "record_batch"}
            or native_data.materialized_data is None
        ):
            return None
        operations = planning_operations(pipeline_input.stages)
        if operations is None:
            return None
        pipeline = Pipeline(
            source,
            operations,
            pipeline_input.engine,
            pipeline_input.parallel,
        )
        prefix = plan_arrow_table_prefix(pipeline)
        if prefix is None:
            return None
        from fpstreams.engine.execution.arrow import (
            retained_table_rows_are_canonical,
            try_arrow_count,
            try_validated_retained_arrow_table,
        )

        pa = import_module("pyarrow")
        raw_table = table_from_source(pa, native_data)
        if raw_table is None or not retained_table_rows_are_canonical(raw_table):
            return None
        whole_handled, whole_table = try_validated_retained_arrow_table(
            pipeline,
            prefix=prefix,
        )
        if whole_handled:
            if whole_table is None:
                raise RuntimeError("handled retained Arrow prefix returned no table")
            return {name: int(whole_table.num_rows)}
        handled, count = try_arrow_count(pipeline, prefix=prefix)
        return {name: count} if handled else None
    if (
        not isinstance(node.input, SourcePhysicalNode)
        or not node.input.source.capabilities.reiterable
    ):
        return None
    source = node.input.source
    native_data = source.native_data
    if not isinstance(native_data, ArrowBatchSource) or native_data.count_opener is None:
        return None
    from fpstreams.data.tabular.adapters.arrow import guarded_parquet_count_opener

    count_opener = guarded_parquet_count_opener(source)
    if count_opener is None:
        return None
    program = node.aggregations.collectors
    state = program.initialize()
    descriptor = source.open_native(ArrowBatchSource)
    if descriptor.count_opener is not count_opener:
        return finish_collector_program(source.open(), program, state)
    count = count_opener()
    if count is not None:
        return {name: count}
    return finish_collector_program(source.open(), program, state)


def _arrow_batches_first(batches: Iterator[Any], field_index: int) -> Any:
    """Return the first selected scalar, stopping before any later batch pull."""
    from fpstreams.engine.execution.arrow import observe_arrow_batch_rows

    for batch in batches:
        observe_arrow_batch_rows(batch)
        if batch.num_rows:
            return batch.column(field_index)[0].as_py()
    return None


def _arrow_batches_last(batches: Iterator[Any], field_index: int) -> Any:
    """Return the final selected scalar after exhausting all batches."""
    from fpstreams.engine.execution.arrow import observe_arrow_batch_rows

    result: Any = _MISSING
    for batch in batches:
        observe_arrow_batch_rows(batch)
        if batch.num_rows:
            result = batch.column(field_index)[batch.num_rows - 1].as_py()
    return None if result is _MISSING else result


def _reduce_arrow_batches(
    batches: Iterator[Any],
    field_index: int,
    spec: ArrowGlobalSumSpec,
    pa: Any,
    pc: Any,
) -> Any:
    """Reduce consumed Arrow batches while retaining canonical batch boundaries."""
    match spec.kind:
        case "first":
            result = _arrow_batches_first(batches, field_index)
        case "last":
            result = _arrow_batches_last(batches, field_index)
        case "min" | "max" | "sum":
            from fpstreams.engine.execution.arrow import reduce_arrow_i64_batches

            result = reduce_arrow_i64_batches(batches, field_index, spec.kind, pa, pc).value
    return result


def _try_arrow_reader_global_reduction(
    node: GlobalAggregatePhysicalNode,
    descriptor: ArrowBatchSource,
    pa: Any,
    pc: Any,
) -> dict[str, Any] | None:
    """Consume one claimed Arrow reader without constructing row dictionaries."""
    spec = node.arrow_i64_sum
    if not isinstance(spec, ArrowGlobalSumSpec) or not isinstance(node.input, SourcePhysicalNode):
        return None
    schema = descriptor.schema_hint
    if schema is None:
        return None
    from fpstreams.engine.execution.arrow import (
        arrow_i64_extreme,
        arrow_i64_sum,
        arrow_schema_has_primitive_rows,
        observe_arrow_batch_rows,
    )

    if not arrow_schema_has_primitive_rows(pa, schema):
        return None
    names = schema.names
    if spec.value_field not in names:
        return None
    field_index = names.index(spec.value_field)
    if not pa.types.is_int64(schema.field(field_index).type):
        return None

    program = node.aggregations.collectors
    state = program.initialize()
    node.input.source.open_native(ArrowBatchSource)
    batches = descriptor.open_batches()
    current = state.values[0]
    active_error: BaseException | None = None
    try:
        while True:
            try:
                batch = next(batches)
            except StopIteration:
                break
            observe_arrow_batch_rows(batch)
            row_count = int(batch.num_rows)
            if not row_count:
                continue
            values = batch.column(field_index)
            match spec.kind:
                case "sum":
                    current += arrow_i64_sum(values, row_count, pa, pc)
                case "min" | "max":
                    current = arrow_i64_extreme(
                        current,
                        values,
                        spec.kind,
                        pc,
                        missing=_MISSING,
                    )
                case "first":
                    current = values[0].as_py()
                    break
                case "last":
                    current = values[row_count - 1].as_py()
    except BaseException as error:
        active_error = error
        raise
    finally:
        close_iterators((batches,), active_error=active_error)

    result = None if current is _MISSING else current
    return {spec.output_name: result}


def _reduce_arrow_table(
    table: Any,
    spec: ArrowGlobalSumSpec,
    pa: Any,
    pc: Any,
) -> dict[str, Any] | None:
    """Reduce a retained Arrow table after its source-level guards have passed."""
    from fpstreams.engine.execution.arrow import arrow_i64_extreme, arrow_i64_sum

    if table.num_rows == 0:
        identity = 0 if spec.kind == "sum" else None
        return {spec.output_name: identity}
    names = table.schema.names
    if names.count(spec.value_field) != 1:
        return None
    values = table.column(names.index(spec.value_field))
    if not pa.types.is_int64(values.type):
        return None

    match spec.kind:
        case "first":
            result = values[0].as_py()
        case "last":
            result = values[table.num_rows - 1].as_py()
        case "min" | "max":
            if values.null_count:
                result = arrow_i64_extreme(
                    _MISSING,
                    values,
                    spec.kind,
                    pc,
                    missing=_MISSING,
                )
            else:
                try:
                    result = arrow_i64_extreme(
                        _MISSING,
                        values,
                        spec.kind,
                        pc,
                        missing=_MISSING,
                    )
                except (ArithmeticError, NotImplementedError, TypeError, ValueError):
                    return None
        case "sum":
            if values.null_count:
                return None
            try:
                result = arrow_i64_sum(values, table.num_rows, pa, pc)
            except (ArithmeticError, NotImplementedError, TypeError, ValueError):
                return None
    return {spec.output_name: result}


def _reduce_arrow_global_multi_table(
    table: Any,
    spec: ArrowGlobalAggregateSpec,
    pa: Any,
    pc: Any,
) -> dict[str, Any] | None:
    """Reduce closed lanes over retained batches without constructing Python rows."""
    if table.num_rows == 0:
        return {
            lane.output_name: 0 if lane.kind in {"count", "sum"} else None for lane in spec.lanes
        }
    from fpstreams.engine.execution import arrow as arrow_execution

    if not arrow_execution.retained_table_rows_are_valid(table):
        return None
    layout = _arrow_global_multi_fields(spec, table.schema, pa)
    if layout is None:
        return None
    field_indexes, field_types, requirements = layout
    for field_index in field_indexes.values():
        if table.column(field_index).null_count:
            return None

    endpoints = _arrow_global_multi_endpoints(spec, field_types, pa)
    if endpoints is None:
        return None
    lanes = tuple(dict.fromkeys((lane.kind, lane.value_field) for lane in spec.lanes))
    states: dict[tuple[str, str | None], Any] = {}
    for batch in table.to_batches():
        if not batch.num_rows:
            continue
        partials = _arrow_global_multi_batch_partials(
            batch,
            field_indexes,
            requirements,
            field_types,
            lanes,
            states,
            endpoints,
            pa,
            pc,
        )
        if partials is None:
            return None
        values, continued = partials
        _merge_arrow_global_multi_partials(states, values, continued)
    return _finish_arrow_global_multi(spec, states)


def _arrow_global_multi_fields(
    spec: ArrowGlobalAggregateSpec,
    schema: Any,
    pa: Any,
    prefix: ArrowPrefixPlan | None = None,
) -> tuple[dict[str, int], dict[str, Any], dict[str, set[str]]] | None:
    """Resolve the closed primitive field layout shared by Arrow tables and readers."""
    names = tuple(schema.names)
    field_indexes: dict[str, int] = {}
    field_types: dict[str, Any] = {}
    requirements: dict[str, set[str]] = {}
    for lane in spec.lanes:
        value_field = lane.value_field
        if lane.kind == "count":
            continue
        source_field = (
            value_field
            if value_field is None or prefix is None
            else source_arrow_field(value_field, prefix)
        )
        if source_field is None or names.count(source_field) != 1:
            return None
        source_index = names.index(source_field)
        value_type = schema.field(source_index).type
        if lane.kind in {"sum", "mean"}:
            if not (pa.types.is_int64(value_type) or pa.types.is_float64(value_type)):
                return None
        elif not pa.types.is_int64(value_type):
            return None
        if value_field is None:
            return None
        field_index = (
            source_index
            if prefix is None or prefix.projection is None
            else next(
                (
                    index
                    for index, (output, _source) in enumerate(prefix.projection.selectors)
                    if output == value_field
                ),
                -1,
            )
        )
        if field_index < 0:
            return None
        field_indexes[value_field] = field_index
        field_types[value_field] = value_type
        requirements.setdefault(value_field, set()).add(lane.kind)
    return field_indexes, field_types, requirements


def _finish_arrow_global_multi(
    spec: ArrowGlobalAggregateSpec,
    states: dict[tuple[str, str | None], Any],
) -> dict[str, Any]:
    """Finalize shared global states without changing their batch continuation order."""
    result: dict[str, Any] = {}
    for lane in spec.lanes:
        state = states.get((lane.kind, lane.value_field), _MISSING)
        if state is _MISSING:
            result[lane.output_name] = 0 if lane.kind in {"count", "sum"} else None
        elif lane.kind == "mean":
            if isinstance(state, OnlineStatistics):
                result[lane.output_name] = state.snapshot()[1]
            else:
                count, total, compensation = state
                result[lane.output_name] = (total + compensation) / count
        else:
            result[lane.output_name] = state
    return result


def _arrow_global_multi_endpoints(
    spec: ArrowGlobalAggregateSpec,
    field_types: dict[str, Any],
    pa: Any,
) -> dict[str, Any] | None:
    """Resolve existing native continuations before an Arrow reader is claimed."""
    needed: set[str] = set()
    for lane in spec.lanes:
        if lane.kind == "mean":
            value_field = lane.value_field
            if value_field is None:
                return None
            needed.add(
                "update_mean_i64_buffer"
                if pa.types.is_int64(field_types[value_field])
                else "update_mean_f64_buffer"
            )
        elif lane.kind == "sum":
            value_field = lane.value_field
            if value_field is None:
                return None
            if pa.types.is_float64(field_types[value_field]):
                needed.add("update_sum_f64_buffer")
    if not needed:
        return {}
    if sys.byteorder != "little":
        return None
    try:
        from fpstreams import _native
    except ImportError:
        return None
    endpoints = {name: getattr(_native, name, None) for name in needed}
    return endpoints if all(callable(endpoint) for endpoint in endpoints.values()) else None


def _fold_arrow_global_multi_rows(
    columns: dict[str, list[Any]],
    row_count: int,
    lanes: tuple[tuple[str, str | None], ...],
    states: dict[tuple[str, str | None], Any],
) -> None:
    """Fold one nullable reader batch in canonical row-major lane order."""
    for position in range(row_count):
        _step_arrow_global_multi_row(columns, lanes, states, position=position)


def _step_arrow_global_multi_row(
    row: dict[str, Any],
    lanes: tuple[tuple[str, str | None], ...],
    states: dict[tuple[str, str | None], Any],
    *,
    position: int | None = None,
) -> None:
    for lane in lanes:
        kind, value_field = lane
        current = states.get(lane, _MISSING)
        if value_field is None:
            states[lane] = 1 if current is _MISSING else current + 1
            continue
        selected = row[value_field] if position is None else row[value_field][position]
        if kind == "sum":
            states[lane] = (0 if current is _MISSING else current) + selected
        elif kind == "mean":
            if current is _MISSING:
                current = OnlineStatistics()
            elif isinstance(current, tuple):
                current = OnlineStatistics(*current)
            current.accept(selected)
            states[lane] = current
        elif kind == "min":
            if current is _MISSING or selected < current:
                states[lane] = selected
        elif current is _MISSING or selected > current:
            states[lane] = selected


def _arrow_global_multi_batch_partials(
    batch: Any,
    field_indexes: dict[str, int],
    requirements: dict[str, set[str]],
    field_types: dict[str, Any],
    lanes: tuple[tuple[str, str | None], ...],
    states: dict[tuple[str, str | None], Any],
    endpoints: dict[str, Any],
    pa: Any,
    pc: Any,
) -> tuple[dict[tuple[str, str | None], Any], set[tuple[str, str | None]]] | None:
    """Compute one non-null batch transactionally, declining to its row loop on failure."""
    from fpstreams.engine.execution.arrow import arrow_i64_sum
    from fpstreams.engine.execution.arrow.numeric import _arrow_numeric_buffer

    row_count = int(batch.num_rows)
    partials: dict[tuple[str, str | None], Any] = {}
    continued: set[tuple[str, str | None]] = set()
    try:
        for kind, value_field in lanes:
            if kind == "count":
                partials[(kind, value_field)] = row_count
        for value_field, kinds in requirements.items():
            values = batch.column(field_indexes[value_field])
            needs_bounds = bool(kinds & {"min", "max"}) or (
                "sum" in kinds and pa.types.is_int64(field_types[value_field])
            )
            bounds = pc.min_max(values).as_py() if needs_bounds else {}
            if "sum" in kinds:
                if pa.types.is_int64(field_types[value_field]):
                    partials[("sum", value_field)] = arrow_i64_sum(
                        values,
                        row_count,
                        pa,
                        pc,
                        bounds=bounds,
                    )
                else:
                    lane = ("sum", value_field)
                    view = _arrow_numeric_buffer(values, "d")
                    try:
                        partials[lane] = endpoints["update_sum_f64_buffer"](
                            view,
                            states.get(lane, 0.0),
                        )
                    finally:
                        view.release()
                    continued.add(lane)
            if "min" in kinds:
                partials[("min", value_field)] = bounds["min"]
            if "max" in kinds:
                partials[("max", value_field)] = bounds["max"]
            if "mean" in kinds:
                lane = ("mean", value_field)
                current = states.get(lane, (0, 0.0, 0.0))
                if isinstance(current, OnlineStatistics):
                    current = (current.count, current.total, current.compensation)
                format_code: Literal["q", "d"]
                if pa.types.is_int64(field_types[value_field]):
                    format_code = "q"
                    endpoint_name = "update_mean_i64_buffer"
                else:
                    format_code = "d"
                    endpoint_name = "update_mean_f64_buffer"
                view = _arrow_numeric_buffer(values, format_code)
                try:
                    partials[lane] = endpoints[endpoint_name](view, *current)
                finally:
                    view.release()
                continued.add(lane)
    except MemoryError:
        raise
    except (ArithmeticError, NotImplementedError, TypeError, ValueError):
        return None
    return partials, continued


def _merge_arrow_global_multi_partials(
    states: dict[tuple[str, str | None], Any],
    partials: dict[tuple[str, str | None], Any],
    continued: set[tuple[str, str | None]],
) -> None:
    """Commit one Arrow batch while preserving sequential float-state continuations."""
    for lane, value in partials.items():
        kind = lane[0]
        current = states.get(lane, _MISSING)
        if lane in continued:
            states[lane] = value
        elif kind in {"count", "sum"}:
            states[lane] = value if current is _MISSING else current + value
        elif kind == "min":
            states[lane] = value if current is _MISSING or value < current else current
        else:
            states[lane] = value if current is _MISSING or value > current else current


def _try_arrow_batch_global_multi_aggregate(
    node: GlobalAggregatePhysicalNode,
    descriptor: ArrowBatchSource,
    spec: ArrowGlobalAggregateSpec,
    outer_plan: PhysicalPlan | None,
    pa: Any,
    pc: Any,
) -> dict[str, Any] | None:
    """Reduce incremental Arrow batches without constructing row dictionaries."""
    if not isinstance(node.input, SourcePhysicalNode) or descriptor.kind not in {
        "reader",
        "parquet",
    }:
        return None
    schema = descriptor.resolve_schema()
    if schema is None:
        return None
    from fpstreams.engine.execution.arrow import (
        arrow_schema_has_primitive_rows,
        observe_arrow_batch_rows,
    )

    if not arrow_schema_has_primitive_rows(pa, schema):
        return None
    layout = _arrow_global_multi_fields(spec, schema, pa)
    if layout is None:
        return None
    field_indexes, field_types, requirements = layout

    endpoints = _arrow_global_multi_endpoints(spec, field_types, pa)
    if endpoints is None:
        return None
    unique_lanes = tuple(dict.fromkeys((lane.kind, lane.value_field) for lane in spec.lanes))
    states: dict[tuple[str, str | None], Any] = {}
    node.input.source.open_native(ArrowBatchSource)
    batches = descriptor.open_batches()
    active_error: BaseException | None = None
    try:
        while True:
            try:
                batch = next(batches)
            except StopIteration:
                break
            observe_arrow_batch_rows(batch)
            row_count = int(batch.num_rows)
            if not row_count:
                continue
            selected = {field: batch.column(index) for field, index in field_indexes.items()}
            if any(values.null_count for values in selected.values()):
                _fold_arrow_global_multi_rows(
                    {field: values.to_pylist() for field, values in selected.items()},
                    row_count,
                    unique_lanes,
                    states,
                )
                continue
            partials = _arrow_global_multi_batch_partials(
                batch,
                field_indexes,
                requirements,
                field_types,
                unique_lanes,
                states,
                endpoints,
                pa,
                pc,
            )
            if partials is None:
                _fold_arrow_global_multi_rows(
                    {field: values.to_pylist() for field, values in selected.items()},
                    row_count,
                    unique_lanes,
                    states,
                )
            else:
                values, continued = partials
                _merge_arrow_global_multi_partials(states, values, continued)
    except BaseException as error:
        active_error = error
        raise
    finally:
        close_iterators((batches,), active_error=active_error)

    result = _finish_arrow_global_multi(spec, states)
    from fpstreams.engine.runtime.report import _record_direct_strategy

    _record_direct_strategy(
        outer_plan,
        "arrow_direct",
        "incremental Arrow batches supplied global aggregation without row boxing",
    )
    return result


def _try_arrow_global_multi_aggregate_impl(
    node: GlobalAggregatePhysicalNode,
    spec: ArrowGlobalAggregateSpec,
    outer_plan: PhysicalPlan | None,
) -> dict[str, Any] | None:
    """Open one reusable table or one-shot reader and reduce all closed global lanes."""
    if isinstance(node.input, PipelinePhysicalNode):
        return _try_arrow_filtered_global_multi_aggregate(node, spec, outer_plan)
    if not isinstance(node.input, SourcePhysicalNode):
        return None
    native_data = node.input.source.native_data
    if not isinstance(native_data, ArrowBatchSource):
        return None
    pa = import_module("pyarrow")
    pc = import_module("pyarrow.compute")
    if native_data.kind in {"reader", "parquet"}:
        return _try_arrow_batch_global_multi_aggregate(
            node,
            native_data,
            spec,
            outer_plan,
            pa,
            pc,
        )
    if not node.input.source.capabilities.reiterable:
        return None
    retained = native_data.kind in {"table", "record_batch"}
    reopened_columnar = native_data.kind in {"dataframe", "polars"} and (
        native_data.columnar_opener is not None
    )
    if not retained and not reopened_columnar:
        return None

    descriptor = node.input.source.open_native(ArrowBatchSource)
    table = table_from_source(pa, descriptor)
    if table is None:
        return None
    result = _reduce_arrow_global_multi_table(table, spec, pa, pc)
    if result is not None:
        from fpstreams.engine.runtime.report import _record_direct_strategy

        _record_direct_strategy(
            outer_plan,
            "arrow_direct",
            "retained Arrow columns supplied global aggregation without row boxing",
        )
        return result
    fields = tuple(lane.value_field for lane in spec.lanes if lane.value_field is not None)
    return _reduce_eager_global_table(table, node, fields, descriptor)


def _try_arrow_filtered_global_multi_aggregate(
    node: GlobalAggregatePhysicalNode,
    spec: ArrowGlobalAggregateSpec,
    outer_plan: PhysicalPlan | None,
) -> dict[str, Any] | None:
    """Reduce a proven structured filter and closed lanes over one Arrow batch stream."""
    from fpstreams.engine.execution.arrow import (
        _projection_scan_columns,
        _scan_equality,
        _scan_range_predicate,
        arrow_schema_has_primitive_rows,
        execute_arrow_columnar_batch,
        observe_arrow_batch_rows,
    )
    from fpstreams.engine.execution.pipelines.sync import execute_operations

    pipeline_input = node.input
    if not isinstance(pipeline_input, PipelinePhysicalNode) or not isinstance(
        pipeline_input.input, SourcePhysicalNode
    ):
        return None
    prefix = spec.prefix
    if prefix is None:
        return None
    source_node = pipeline_input.input
    descriptor = source_node.source.native_data
    if not isinstance(descriptor, ArrowBatchSource):
        return None
    schema = descriptor.resolve_schema()
    if schema is None:
        return None
    pa = import_module("pyarrow")
    pc = import_module("pyarrow.compute")
    if not arrow_schema_has_primitive_rows(pa, schema):
        return None
    layout = _arrow_global_multi_fields(spec, schema, pa, prefix)
    if layout is None:
        return None
    field_indexes, field_types, requirements = layout
    endpoints = _arrow_global_multi_endpoints(spec, field_types, pa)
    if endpoints is None:
        return None

    unique_lanes = tuple(dict.fromkeys((lane.kind, lane.value_field) for lane in spec.lanes))
    states: dict[tuple[str, str | None], Any] = {}
    source_node.source.open_native(ArrowBatchSource)
    batches = descriptor.open_batches(
        columns=_projection_scan_columns(prefix, descriptor=descriptor),
        equality=_scan_equality(prefix) if descriptor.kind == "parquet" else None,
        range_predicate=(_scan_range_predicate(prefix) if descriptor.kind == "parquet" else None),
    )
    active_error: BaseException | None = None
    boxed_batches = 0
    try:
        for batch in batches:
            source_rows = observe_arrow_batch_rows(batch)
            transformed = (
                execute_arrow_columnar_batch(batch, prefix) if source_rows is None else None
            )
            if transformed is None:
                if source_rows is None:
                    source_rows = batch_to_rows(batch)
                boxed_batches += 1
                for row in execute_operations(iter(source_rows), prefix.operations):
                    _step_arrow_global_multi_row(row, unique_lanes, states)
                continue
            else:
                if not transformed.num_rows:
                    continue
                selected = {
                    field: transformed.column(index) for field, index in field_indexes.items()
                }
                partials = None
                if not any(values.null_count for values in selected.values()):
                    partials = _arrow_global_multi_batch_partials(
                        transformed,
                        field_indexes,
                        requirements,
                        field_types,
                        unique_lanes,
                        states,
                        endpoints,
                        pa,
                        pc,
                    )
                if partials is not None:
                    values, continued = partials
                    _merge_arrow_global_multi_partials(states, values, continued)
                    continue
                columns = {field: values.to_pylist() for field, values in selected.items()}
                rows_count = transformed.num_rows
            if rows_count:
                boxed_batches += 1
                _fold_arrow_global_multi_rows(columns, rows_count, unique_lanes, states)
    except BaseException as error:
        active_error = error
        raise
    finally:
        close_iterators((batches,), active_error=active_error)

    from fpstreams.engine.runtime.report import _record_direct_strategy

    _record_direct_strategy(
        outer_plan,
        "arrow_direct",
        "structured Arrow filters and global lanes ran in batches; "
        f"Python row fallback batches={boxed_batches}",
    )
    return _finish_arrow_global_multi(spec, states)


def _reduce_eager_global_table(
    table: Any,
    node: GlobalAggregatePhysicalNode,
    fields: tuple[str, ...],
    descriptor: ArrowBatchSource,
) -> dict[str, Any] | None:
    """Reuse one eager conversion for a canonical collector fallback."""
    if descriptor.kind not in {"dataframe", "polars"} or descriptor.columnar_opener is None:
        return None
    names = tuple(table.schema.names)
    from fpstreams.engine.execution.arrow import retained_table_rows_are_valid

    selected_fields = tuple(dict.fromkeys(fields))
    if any(names.count(field) != 1 for field in selected_fields):
        if descriptor.kind != "dataframe":
            return None
        collector_table = table
    elif retained_table_rows_are_valid(table):
        collector_table = table.select(selected_fields)
    elif descriptor.kind == "dataframe":
        # The pandas adapter's canonical path is this same Arrow conversion followed by
        # bounded full-row boxing. Reuse it even for nested schemas or conversion errors.
        collector_table = table
    else:
        # Polars owns distinct to_dicts semantics for nonprimitive and invalid values.
        return None
    from fpstreams.data.tabular.adapters.arrow import (
        batch_to_rows as canonical_batch_to_rows,
    )

    def rows() -> Iterator[dict[str, Any]]:
        for batch in collector_table.to_batches(max_chunksize=descriptor.batch_size):
            yield from canonical_batch_to_rows(batch)

    return run_collector_program(rows(), node.aggregations.collectors)


def _reduce_eager_selected_table(
    table: Any,
    node: GlobalAggregatePhysicalNode,
    spec: ArrowGlobalSumSpec,
    descriptor: ArrowBatchSource,
) -> dict[str, Any] | None:
    """Reuse one eager conversion for the existing single-lane fallback."""
    return _reduce_eager_global_table(
        table,
        node,
        (spec.value_field,),
        descriptor,
    )


def _arrow_pipeline_reduction_is_total(
    table: Any,
    spec: ArrowGlobalSumSpec,
    prefix: ArrowPrefixPlan,
    pa: Any,
) -> bool:
    """Prove a full prefix cannot overtake an earlier scalar-reduction error."""
    if table.num_rows == 0:
        return True
    source_field = source_arrow_field(spec.value_field, prefix)
    if source_field is None:
        return False
    names = tuple(table.schema.names)
    if names.count(source_field) != 1:
        return False
    values = table.column(names.index(source_field))
    return bool(pa.types.is_int64(values.type) and values.null_count == 0)


def _try_arrow_global_reduction_impl(  # noqa: C901 - guarded source/backend dispatch
    node: GlobalAggregatePhysicalNode,
    outer_plan: PhysicalPlan | None,
) -> dict[str, Any] | None:
    """Reduce proven Arrow lanes without materializing their input rows."""
    spec = node.arrow_i64_sum
    if spec is None:
        return None
    if isinstance(spec, ArrowGlobalAggregateSpec):
        return _try_arrow_global_multi_aggregate_impl(node, spec, outer_plan)
    if isinstance(node.input, PipelinePhysicalNode):
        pipeline_input = node.input
        if spec.kind == "first" or not isinstance(pipeline_input.input, SourcePhysicalNode):
            return None
        source = pipeline_input.input.source
        native_data = source.native_data
        if (
            not source.capabilities.reiterable
            or not isinstance(native_data, ArrowBatchSource)
            or native_data.kind not in {"table", "record_batch"}
            or native_data.materialized_data is None
        ):
            return None
        operations = planning_operations(pipeline_input.stages)
        if operations is None:
            return None
        pipeline = Pipeline(
            source,
            operations,
            pipeline_input.engine,
            pipeline_input.parallel,
        )
        prefix = plan_arrow_table_prefix(pipeline)
        if prefix is None:
            return None
        pa = import_module("pyarrow")
        pc = import_module("pyarrow.compute")
        raw_table = table_from_source(pa, native_data)
        if raw_table is None or not _arrow_pipeline_reduction_is_total(raw_table, spec, prefix, pa):
            return None
        from fpstreams.engine.execution.arrow import (
            retained_table_rows_are_canonical,
            try_arrow_table,
            try_validated_retained_arrow_table,
        )

        if not retained_table_rows_are_canonical(raw_table):
            return None
        handled, table = try_validated_retained_arrow_table(
            pipeline,
            prefix=prefix,
        )
        if not handled:
            handled, table = try_arrow_table(
                pipeline,
                batch_size=native_data.batch_size,
                preserve_source_schema=True,
            )
        if not handled:
            return None
        if table is None:
            raise RuntimeError("handled Arrow table materialization returned no table")
        reduced = _reduce_arrow_table(table, spec, pa, pc)
        if reduced is not None:
            return reduced
        return run_collector_program(iter(batch_to_rows(table)), node.aggregations.collectors)
    if not isinstance(node.input, SourcePhysicalNode):
        return None
    native_data = node.input.source.native_data
    if not isinstance(native_data, ArrowBatchSource) or native_data.kind not in {
        "table",
        "record_batch",
        "reader",
        "dataframe",
        "polars",
    }:
        return None

    pa = import_module("pyarrow")
    pc = import_module("pyarrow.compute")
    if native_data.kind == "reader":
        return _try_arrow_reader_global_reduction(node, native_data, pa, pc)
    if not node.input.source.capabilities.reiterable:
        return None
    descriptor = node.input.source.open_native(ArrowBatchSource)
    table = table_from_source(pa, descriptor)
    if table is None:
        return None
    if table.num_rows == 0:
        identity = 0 if spec.kind == "sum" else None
        return {spec.output_name: identity}
    names = tuple(table.schema.names)
    if names.count(spec.value_field) != 1:
        return _reduce_eager_selected_table(table, node, spec, descriptor)
    field_index = names.index(spec.value_field)
    from fpstreams.engine.execution.arrow import arrow_schema_has_primitive_rows

    if arrow_schema_has_primitive_rows(pa, table.schema) and pa.types.is_int64(
        table.schema.field(field_index).type
    ):
        batches = iter(table.to_batches(max_chunksize=native_data.batch_size))
        values = table.column(field_index)
        if values.null_count and spec.kind in {"sum", "min", "max"}:
            result = _reduce_arrow_batches(batches, field_index, spec, pa, pc)
            return {spec.output_name: result}
        try:
            result = _reduce_arrow_batches(batches, field_index, spec, pa, pc)
        except (ArithmeticError, NotImplementedError, TypeError, ValueError):
            pass
        else:
            return {spec.output_name: result}
    return _reduce_eager_selected_table(table, node, spec, descriptor)
