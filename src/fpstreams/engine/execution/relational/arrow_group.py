"""Arrow group aggregation execution across retained and streaming sources."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import replace
from importlib import import_module
from itertools import chain
from typing import Any

from fpstreams.core.collecting.aggregation import _MISSING
from fpstreams.engine.execution.pipelines.sync_ops import close_iterators
from fpstreams.engine.execution.relational.arrow_group_rows import (
    _arrow_group_lane_columns,
    _materialize_arrow_group_rows,
)
from fpstreams.engine.execution.relational.arrow_source import (
    planning_operations,
    table_from_source,
)
from fpstreams.engine.physical.relational import (
    ArrowGroupAggregateSpec,
    ArrowGroupSumSpec,
    GroupAggregatePhysicalNode,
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
from fpstreams.engine.runtime._distinct import reraise_key_type_error
from fpstreams.engine.runtime.ownership.query import QueryRuntime

_BATCH_SCALAR_MAX_ROWS = 128
_FILE_MIN_ROWS = 1_024
_READER_MULTI_MIN_ROWS = 384
_CARDINALITY_SAMPLE_ROWS = 384
_READER_MAX_DISTINCT_RATIO = 0.5
_CSV_MIN_BYTES = 32 * 1_024


def _is_supported_arrow_group_key_type(types: Any, key_type: Any) -> bool:
    """Return whether Arrow keys have the same scalar equality as Python grouping."""
    logical_key_type = key_type.value_type if types.is_dictionary(key_type) else key_type
    return bool(
        types.is_null(logical_key_type)
        or types.is_boolean(logical_key_type)
        or types.is_integer(logical_key_type)
        or types.is_string(logical_key_type)
        or types.is_large_string(logical_key_type)
        or types.is_binary(logical_key_type)
        or types.is_large_binary(logical_key_type)
    )


def _prepare_arrow_group_keys(
    key_values: Any,
    types: Any,
    pc: Any,
) -> tuple[Any, Any] | None:
    """Canonicalize dictionary keys and retain first-seen order as an Arrow array."""
    if not types.is_dictionary(key_values.type):
        return key_values, pc.unique(key_values)
    key_values = key_values.unify_dictionaries()
    if key_values.num_chunks == 0:
        return None
    dictionary = key_values.chunk(0).dictionary
    if dictionary.null_count or pc.count_distinct(dictionary, mode="all").as_py() != len(
        dictionary
    ):
        # Arrow groups dictionary indices. Duplicate or null dictionary values can
        # therefore split values that Python regards as one logical key.
        return None
    return key_values, pc.unique(key_values)


def _merge_arrow_group_totals(
    groups: dict[Any, int],
    keys: list[Any],
    totals: list[Any],
) -> None:
    """Merge one complete batch result into insertion-ordered Python integer state."""
    for key, subtotal in zip(keys, totals, strict=True):
        value = int(subtotal)
        if key in groups:
            groups[key] += value
        else:
            groups[key] = 0 + value


def _consume_arrow_group_batch_as_scalars(
    groups: dict[Any, int],
    key_values: Any,
    sum_values: Any,
) -> None:
    """Continue a claimed reader through canonical scalar selection and addition."""
    keys = key_values.to_pylist()
    values = sum_values.to_pylist()
    for key, selected in zip(keys, values, strict=True):
        if key in groups:
            groups[key] = groups[key] + selected
        else:
            groups[key] = 0 + selected


def _arrow_group_batch_totals(
    key_values: Any,
    sum_values: Any,
    row_count: int,
    pa: Any,
    pc: Any,
) -> tuple[list[Any], list[Any]]:
    """Compute one all-or-nothing stable batch partial for incremental reader merge."""
    # Arrow's unique kernel explicitly preserves original order.  Keep that first-seen
    # oracle separate: a single-thread group is stable but can still expose hash order.
    encounter_order = pc.unique(key_values).to_pylist()
    bounds = pc.min_max(sum_values).as_py()
    maximum_absolute = max(abs(bounds["min"]), abs(bounds["max"]))
    wide_totals = maximum_absolute * row_count > 2**63 - 1
    if wide_totals:
        sum_values = pc.cast(sum_values, pa.decimal128(38, 0))
    grouped = (
        pa.table(
            {
                "__fpstreams_group_key": key_values,
                "__fpstreams_group_value": sum_values,
            }
        )
        .group_by(
            "__fpstreams_group_key",
            use_threads=row_count >= _READER_MULTI_MIN_ROWS,
        )
        .aggregate([("__fpstreams_group_value", "sum")])
    )
    totals_by_key = dict(
        zip(grouped.column(0).to_pylist(), grouped.column(1).to_pylist(), strict=True)
    )
    return encounter_order, [totals_by_key[key] for key in encounter_order]


def _consume_arrow_group_batches(
    batches: Iterator[Any],
    *,
    key_index: int,
    value_index: int,
    pa: Any,
    pc: Any,
    groups: dict[Any, int] | None = None,
) -> dict[Any, int]:
    """Merge stable Arrow partials, switching a claimed stream to scalar folding on decline."""
    from fpstreams.engine.execution.arrow import observe_arrow_batch_rows

    if groups is None:
        groups = {}
    use_arrow = True
    for batch in batches:
        observe_arrow_batch_rows(batch)
        row_count = int(batch.num_rows)
        if row_count == 0:
            continue
        key_values = batch.column(key_index)
        sum_values = batch.column(value_index)
        if row_count <= _BATCH_SCALAR_MAX_ROWS or sum_values.null_count or not use_arrow:
            _consume_arrow_group_batch_as_scalars(groups, key_values, sum_values)
            continue
        try:
            keys, totals = _arrow_group_batch_totals(
                key_values,
                sum_values,
                row_count,
                pa,
                pc,
            )
        except (ArithmeticError, NotImplementedError, TypeError, ValueError):
            use_arrow = False
            _consume_arrow_group_batch_as_scalars(groups, key_values, sum_values)
        else:
            _merge_arrow_group_totals(groups, keys, totals)
    return groups


def _consume_arrow_file_group_batches(
    first: Any,
    batches: Iterator[Any],
    *,
    key_index: int,
    value_index: int,
    pa: Any,
    pc: Any,
) -> dict[Any, int]:
    """Fold a measured small-file prefix scalarly, then switch the same stream to Arrow."""
    groups: dict[Any, int] = {}
    scalar_rows_left = _FILE_MIN_ROWS
    current = first
    while True:
        row_count = int(current.num_rows)
        scalar_count = min(row_count, scalar_rows_left)
        if scalar_count:
            _consume_arrow_group_batch_as_scalars(
                groups,
                current.column(key_index).slice(0, scalar_count),
                current.column(value_index).slice(0, scalar_count),
            )
            scalar_rows_left -= scalar_count
        if scalar_count < row_count:
            remainder = current.slice(scalar_count)
            return _consume_arrow_group_batches(
                chain((remainder,), batches),
                key_index=key_index,
                value_index=value_index,
                pa=pa,
                pc=pc,
                groups=groups,
            )
        try:
            current = next(batches)
        except StopIteration:
            return groups
        if current.num_rows == 0:
            continue


def _try_arrow_reader_group_sum(
    node: GroupAggregatePhysicalNode,
    descriptor: ArrowBatchSource,
    pa: Any,
    pc: Any,
) -> list[dict[str, Any]] | None:
    """Incrementally aggregate one proven one-shot reader without row dictionaries."""
    spec = node.arrow_i64_sum
    if (
        not isinstance(spec, ArrowGroupSumSpec)
        or not isinstance(node.input, SourcePhysicalNode)
        or descriptor.kind != "reader"
        or descriptor.reiterable
        or node.input.source.capabilities.reiterable
    ):
        return None
    schema = descriptor.schema_hint
    if schema is None:
        return None
    from fpstreams.engine.execution.arrow import arrow_schema_has_primitive_rows

    if not arrow_schema_has_primitive_rows(pa, schema):
        return None
    names = tuple(schema.names)
    if names.count(spec.key_field) != 1 or names.count(spec.value_field) != 1:
        return None
    key_index = names.index(spec.key_field)
    value_index = names.index(spec.value_field)
    key_type = schema.field(key_index).type
    types = pa.types
    if types.is_dictionary(key_type) or not _is_supported_arrow_group_key_type(types, key_type):
        return None
    if not types.is_int64(schema.field(value_index).type):
        return None

    # Every rejection above is deliberately pre-claim.  From this point onward the reader
    # cannot be reopened, so recoverable compute declines continue from the current batch.
    node.input.source.open_native(ArrowBatchSource)
    batches = descriptor.open_batches()
    active_error: BaseException | None = None
    try:
        groups = _consume_arrow_group_batches(
            batches,
            key_index=key_index,
            value_index=value_index,
            pa=pa,
            pc=pc,
        )
    except BaseException as error:
        active_error = error
        raise
    finally:
        close_iterators((batches,), active_error=active_error)

    key_name = node.key_names[0]
    return [{key_name: key, spec.output_name: total} for key, total in groups.items()]


def _new_arrow_group_multi_state(spec: ArrowGroupAggregateSpec) -> list[Any]:
    """Allocate one canonical count/sum/min/max state for a newly encountered key."""
    return [0 if lane.kind in {"count", "sum"} else _MISSING for lane in spec.lanes]


def _merge_arrow_group_multi_values(
    state: list[Any],
    values: Iterator[Any],
    spec: ArrowGroupAggregateSpec,
) -> None:
    """Merge one row or one batch partial in declared aggregate-lane order."""
    for position, (lane, value) in enumerate(zip(spec.lanes, values, strict=True)):
        current = state[position]
        if lane.kind in {"count", "sum"}:
            state[position] = current + value
        elif lane.kind == "min":
            if current is _MISSING or value < current:
                state[position] = value
        elif current is _MISSING or value > current:
            state[position] = value


def _merge_arrow_group_multi_partials(
    groups: dict[Any, list[Any]],
    rows: list[dict[str, Any]],
    spec: ArrowGroupAggregateSpec,
    key_name: str,
) -> None:
    """Merge stable per-batch Arrow rows into insertion-ordered Python states."""
    output_names = tuple(lane.output_name for lane in spec.lanes)
    for row in rows:
        key = row[key_name]
        if key in groups:
            state = groups[key]
        else:
            state = _new_arrow_group_multi_state(spec)
            groups[key] = state
        for position, (lane, output_name) in enumerate(zip(spec.lanes, output_names, strict=True)):
            value = row[output_name]
            current = state[position]
            if lane.kind in {"count", "sum"}:
                state[position] = current + value
            elif lane.kind == "min":
                if current is _MISSING or value < current:
                    state[position] = value
            elif current is _MISSING or value > current:
                state[position] = value


def _consume_arrow_group_multi_batch_as_scalars(
    groups: dict[Any, list[Any]],
    batch: Any,
    key_index: int,
    lane_indexes: tuple[int | None, ...],
    spec: ArrowGroupAggregateSpec,
) -> None:
    """Fold one claimed nullable batch in canonical row-major aggregate order."""
    keys = batch.column(key_index).to_pylist()
    materialized: dict[int, list[Any]] = {}
    lanes: list[list[Any] | None] = []
    for field_index in lane_indexes:
        if field_index is None:
            lanes.append(None)
            continue
        values = materialized.get(field_index)
        if values is None:
            values = batch.column(field_index).to_pylist()
            materialized[field_index] = values
        lanes.append(values)

    for row_position, key in enumerate(keys):
        try:
            hash(key)
            state = groups.get(key)
        except TypeError:
            reraise_key_type_error(key, "group_by keys must be hashable")
        if state is None:
            state = _new_arrow_group_multi_state(spec)
            groups[key] = state
        _merge_arrow_group_multi_values(
            state,
            (1 if values is None else values[row_position] for values in lanes),
            spec,
        )


def _arrow_reader_group_multi_layout(
    schema: Any,
    spec: ArrowGroupAggregateSpec,
    pa: Any,
) -> tuple[int, tuple[int | None, ...]] | None:
    """Resolve a fully proven reader schema without claiming its one-shot source."""
    from fpstreams.engine.execution.arrow import arrow_schema_has_primitive_rows

    if not arrow_schema_has_primitive_rows(pa, schema):
        return None
    names = tuple(schema.names)
    if names.count(spec.key_field) != 1:
        return None
    key_index = names.index(spec.key_field)
    key_type = schema.field(key_index).type
    types = pa.types
    if types.is_dictionary(key_type) or not _is_supported_arrow_group_key_type(types, key_type):
        return None
    lane_indexes: list[int | None] = []
    for lane in spec.lanes:
        if lane.kind == "mean":
            return None
        value_field = lane.value_field
        if lane.kind == "count":
            lane_indexes.append(None)
            continue
        if value_field is None or names.count(value_field) != 1:
            return None
        field_index = names.index(value_field)
        if not types.is_int64(schema.field(field_index).type):
            return None
        lane_indexes.append(field_index)
    return key_index, tuple(lane_indexes)


def _arrow_reader_group_prefers_rows(
    key_values: Any,
    row_count: int,
    pc: Any,
) -> bool:
    """Reject batch partials when their merge cardinality is predictably more expensive."""
    if row_count < _CARDINALITY_SAMPLE_ROWS:
        return False
    try:
        distinct = int(pc.count_distinct(key_values, mode="all").as_py())
    except MemoryError:
        raise
    except (ArithmeticError, NotImplementedError, TypeError, ValueError):
        return True
    return distinct > row_count * _READER_MAX_DISTINCT_RATIO


def _execute_claimed_arrow_reader_group_rows(
    first: Any,
    batches: Iterator[Any],
    node: GroupAggregatePhysicalNode,
) -> list[dict[str, Any]]:
    """Resume canonical grouping from a reader batch already claimed for cardinality probing."""
    spec = node.closed_group
    if spec is None:
        raise RuntimeError("claimed Arrow reader group is missing its canonical fallback")
    from fpstreams.data.tabular.adapters.arrow import (
        batch_to_rows as canonical_batch_to_rows,
    )

    def rows() -> Iterator[dict[str, Any]]:
        yield from canonical_batch_to_rows(first)
        for later in batches:
            yield from canonical_batch_to_rows(later)

    from fpstreams.engine.execution.relational import _execute_authoritative_group

    return list(_execute_authoritative_group(rows(), node))


def _try_arrow_reader_group_aggregate(
    node: GroupAggregatePhysicalNode,
    descriptor: ArrowBatchSource,
    spec: ArrowGroupAggregateSpec,
    pa: Any,
    pc: Any,
) -> list[dict[str, Any]] | None:
    """Incrementally reduce closed lanes from one proven one-shot Arrow reader."""
    from fpstreams.engine.execution.arrow import observe_arrow_batch_rows

    if (
        not isinstance(node.input, SourcePhysicalNode)
        or descriptor.kind != "reader"
        or descriptor.reiterable
        or node.input.source.capabilities.reiterable
    ):
        return None
    schema = descriptor.schema_hint
    if schema is None:
        return None
    layout = _arrow_reader_group_multi_layout(schema, spec, pa)
    if layout is None:
        return None
    key_index, lane_indexes = layout

    # Every rejection above happens before the one-shot source is claimed. Recoverable
    # per-batch kernel declines below continue scalarly from that exact claimed batch.
    node.input.source.open_native(ArrowBatchSource)
    batches = descriptor.open_batches()
    groups: dict[Any, list[Any]] = {}
    key_name = node.key_names[0]
    use_arrow = True
    active_error: BaseException | None = None
    try:
        for batch in batches:
            observe_arrow_batch_rows(batch)
            row_count = int(batch.num_rows)
            if row_count == 0:
                continue
            if not groups:
                if row_count <= _READER_MULTI_MIN_ROWS:
                    return _execute_claimed_arrow_reader_group_rows(
                        batch,
                        batches,
                        node,
                    )
                if _arrow_reader_group_prefers_rows(
                    batch.column(key_index),
                    row_count,
                    pc,
                ):
                    return _execute_claimed_arrow_reader_group_rows(
                        batch,
                        batches,
                        node,
                    )
            nullable = any(
                field_index is not None and batch.column(field_index).null_count
                for field_index in lane_indexes
            )
            if nullable or not use_arrow:
                _consume_arrow_group_multi_batch_as_scalars(
                    groups,
                    batch,
                    key_index,
                    lane_indexes,
                    spec,
                )
                continue
            partials = _try_arrow_retained_group_aggregate(
                batch,
                spec,
                key_name,
                pa,
                pc,
            )
            if partials is None:
                use_arrow = False
                _consume_arrow_group_multi_batch_as_scalars(
                    groups,
                    batch,
                    key_index,
                    lane_indexes,
                    spec,
                )
            else:
                _merge_arrow_group_multi_partials(groups, partials, spec, key_name)
    except BaseException as error:
        active_error = error
        raise
    finally:
        close_iterators((batches,), active_error=active_error)

    result: list[dict[str, Any]] = []
    for key, state in groups.items():
        row: dict[str, Any] = {key_name: key}
        for lane, value in zip(spec.lanes, state, strict=True):
            row[lane.output_name] = None if value is _MISSING else value
        result.append(row)
    return result


def _try_arrow_file_group_sum(
    node: GroupAggregatePhysicalNode,
    descriptor: ArrowBatchSource,
    pa: Any,
    pc: Any,
) -> list[dict[str, Any]] | None:
    """Incrementally aggregate direct CSV/Parquet fields without retaining a whole table."""
    spec = node.arrow_i64_sum
    if (
        not isinstance(spec, ArrowGroupSumSpec)
        or not isinstance(node.input, SourcePhysicalNode)
        or descriptor.kind not in {"csv", "parquet"}
        or not descriptor.reiterable
        or not node.input.source.capabilities.reiterable
    ):
        return None

    node.input.source.open_native(ArrowBatchSource)
    columns = tuple(dict.fromkeys((spec.key_field, spec.value_field)))
    # Default CSV projection is admitted only with large-file evidence before this function.
    # Custom parse/callback sources have no projection opener and retain their one base stream.
    use_projection = descriptor.kind == "parquet" or descriptor.projection_opener is not None
    batches = descriptor.open_batches(columns=columns if use_projection else None)

    def canonical_from(first: Any) -> list[dict[str, Any]]:
        """Resume the exact row grouping loop from an already-opened file batch stream."""
        simple_sum = node.simple_sum
        if simple_sum is None:
            raise RuntimeError("Arrow file group sum is missing its canonical fallback")

        def rows() -> Iterator[dict[str, Any]]:
            yield from first.to_pylist()
            for later in batches:
                yield from later.to_pylist()

        from fpstreams.engine.execution.relational import _execute_authoritative_group

        return list(_execute_authoritative_group(rows(), node))

    active_error: BaseException | None = None
    try:
        for first in batches:
            if first.num_rows == 0:
                continue
            names = tuple(first.schema.names)
            if names.count(spec.key_field) != 1 or names.count(spec.value_field) != 1:
                return canonical_from(first)
            key_index = names.index(spec.key_field)
            value_index = names.index(spec.value_field)
            types = pa.types
            key_type = first.schema.field(key_index).type
            if types.is_dictionary(key_type) or not _is_supported_arrow_group_key_type(
                types, key_type
            ):
                return canonical_from(first)
            if not types.is_int64(first.schema.field(value_index).type):
                return canonical_from(first)
            groups = _consume_arrow_file_group_batches(
                first,
                batches,
                key_index=key_index,
                value_index=value_index,
                pa=pa,
                pc=pc,
            )
            key_name = node.key_names[0]
            return [{key_name: key, spec.output_name: total} for key, total in groups.items()]
        return []
    except BaseException as error:
        active_error = error
        raise
    finally:
        close_iterators((batches,), active_error=active_error)


def _try_arrow_retained_group_aggregate(
    table: Any,
    spec: ArrowGroupAggregateSpec,
    key_name: str,
    pa: Any,
    pc: Any,
) -> list[dict[str, Any]] | None:
    """Run closed int64 lanes on one reusable Arrow table without boxing input rows."""
    # Empty Python grouping never evaluates selectors, even when their fields are absent.
    if table.num_rows == 0:
        return []
    names = tuple(table.schema.names)
    if names.count(spec.key_field) != 1:
        return None
    key_values = table.column(names.index(spec.key_field))
    types = pa.types
    if not _is_supported_arrow_group_key_type(types, key_values.type):
        return None
    lane_columns = _arrow_group_lane_columns(table, names, spec, types)
    if lane_columns is None:
        return None

    try:
        prepared_keys = _prepare_arrow_group_keys(key_values, types, pc)
        if prepared_keys is None:
            return None
        prepared_key_values, encounter_order = prepared_keys
        compact_columns: dict[str, Any] = {
            "__fpstreams_group_key": prepared_key_values,
        }
        aggregate_requests: list[tuple[Any, str]] = []
        aggregate_fields: list[str] = []
        wide_sums: list[bool] = []
        count_requested = False
        for position, (lane, values) in enumerate(zip(spec.lanes, lane_columns, strict=True)):
            if values is None:
                if not count_requested:
                    aggregate_requests.append(([], "count_all"))
                    count_requested = True
                aggregate_fields.append("count_all")
                wide_sums.append(False)
                continue
            wide_sum = False
            if lane.kind == "sum":
                bounds = pc.min_max(values).as_py()
                maximum_absolute = max(abs(bounds["min"]), abs(bounds["max"]))
                wide_sum = maximum_absolute * table.num_rows > 2**63 - 1
                if wide_sum:
                    values = pc.cast(values, pa.decimal128(38, 0))
            internal_name = f"__fpstreams_group_value_{position}"
            compact_columns[internal_name] = values
            aggregate_requests.append((internal_name, lane.kind))
            aggregate_fields.append(f"{internal_name}_{lane.kind}")
            wide_sums.append(wide_sum)
        grouped = (
            pa.table(compact_columns)
            .group_by(
                "__fpstreams_group_key",
                use_threads=table.num_rows >= _READER_MULTI_MIN_ROWS,
            )
            .aggregate(aggregate_requests)
        )
        grouped_names = tuple(grouped.schema.names)
        key_field = "__fpstreams_group_key"
        if grouped_names.count(key_field) != 1 or any(
            grouped_names.count(field) != 1 for field in aggregate_fields
        ):
            return None
        return _materialize_arrow_group_rows(
            grouped,
            grouped_names,
            aggregate_fields,
            encounter_order,
            spec,
            key_name,
            wide_sums,
            pa,
            types,
            pc,
        )
    except (ArithmeticError, NotImplementedError, TypeError, ValueError):
        return None


def _try_arrow_float_group_aggregate(
    node: GroupAggregatePhysicalNode,
    runtime: QueryRuntime,
) -> list[dict[str, Any]] | None:
    """Group retained primitive keys with sequential native float reduction states."""
    spec = node.adaptive_group
    source_node = node.input
    if (
        spec is None
        or not isinstance(source_node, SourcePhysicalNode)
        or not spec.key_fields
        or not spec.lanes
        or any(lane.kind not in {"count", "sum", "mean"} for lane in spec.lanes)
    ):
        return None
    descriptor = source_node.source.native_data
    if not isinstance(descriptor, ArrowBatchSource) or descriptor.kind not in {
        "table",
        "record_batch",
    }:
        return None

    pa = import_module("pyarrow")
    table = descriptor.materialized_data
    if table is None:
        return None
    if table.num_rows == 0:
        return []
    from fpstreams.engine.execution.arrow import retained_table_rows_are_valid

    if isinstance(table, pa.RecordBatch):
        table = pa.Table.from_batches([table])
    names = tuple(table.schema.names)
    has_float_lane = any(
        lane.kind in {"sum", "mean"}
        and lane.value_field is not None
        and names.count(lane.value_field) == 1
        and pa.types.is_float64(table.schema.field(lane.value_field).type)
        for lane in spec.lanes
    )
    if not has_float_lane:
        if len(spec.key_fields) != 1 or any(
            lane.kind not in {"count", "sum"} for lane in spec.lanes
        ):
            return None
        pc = import_module("pyarrow.compute")
        workspace = table.num_rows * (192 + 32 * len(spec.key_fields)) + 4096
        memory = runtime.memory
        memory.refresh()
        if not memory.reserve(workspace):
            return None
        memory.account(workspace, reclaimable=True)
        try:
            arrow_spec = node.arrow_i64_sum
            if not isinstance(arrow_spec, ArrowGroupAggregateSpec):
                return None
            return _try_arrow_retained_group_aggregate(
                table,
                arrow_spec,
                node.key_names[0],
                pa,
                pc,
            )
        finally:
            memory.release(workspace, reclaimable=True)
            memory.return_reservation(workspace)
    if not retained_table_rows_are_valid(table):
        return None
    pc = import_module("pyarrow.compute")
    if any(names.count(field) != 1 for field in spec.key_fields):
        return None
    key_values = tuple(table.column(names.index(field)) for field in spec.key_fields)
    for values in key_values:
        key_type = values.type
        if values.null_count or not (
            pa.types.is_boolean(key_type)
            or pa.types.is_integer(key_type)
            or pa.types.is_string(key_type)
            or pa.types.is_large_string(key_type)
            or pa.types.is_binary(key_type)
            or pa.types.is_large_binary(key_type)
        ):
            return None

    fields = tuple(
        dict.fromkeys(lane.value_field for lane in spec.lanes if lane.value_field is not None)
    )
    indexes: dict[str, int] = {}
    integer_fields: set[str] = set()
    for field in fields:
        if names.count(field) != 1:
            return None
        idx = names.index(field)
        values = table.column(idx)
        if values.null_count:
            return None
        if pa.types.is_int64(values.type):
            integer_fields.add(field)
        elif not pa.types.is_float64(values.type):
            return None
        indexes[field] = idx
    for lane in spec.lanes:
        if lane.value_field is None:
            continue
        if lane.value_field in integer_fields:
            if lane.kind != "sum":
                return None
        elif lane.kind not in {"sum", "mean"}:
            return None

    nrows = table.num_rows
    workspace = nrows * (192 + 32 * len(key_values)) + 4096
    memory = runtime.memory
    memory.refresh()
    if not memory.reserve(workspace):
        return None
    memory.account(workspace, reclaimable=True)
    try:
        np = import_module("numpy")
        encoded = tuple(pc.dictionary_encode(values.combine_chunks()) for values in key_values)
        dense_codes = False
        if len(encoded) == 1:
            codes = encoded[0].indices.to_numpy(zero_copy_only=False)
            group_count = len(encoded[0].dictionary)
        else:
            key_codes = tuple(item.indices.to_numpy(zero_copy_only=False) for item in encoded)
            group_space = 1
            for item in encoded:
                group_space *= len(item.dictionary)
            dense_codes = group_space <= min(nrows, 2**63 - 1)
            if dense_codes:
                codes = key_codes[0].copy()
                for item, values in zip(encoded[1:], key_codes[1:], strict=True):
                    codes *= len(item.dictionary)
                    codes += values
                group_count = group_space
            else:
                dtype = [(f"key_{idx}", "int64") for idx in range(len(key_codes))]
                composite = np.empty(nrows, dtype=dtype)
                for idx, values in enumerate(key_codes):
                    composite[f"key_{idx}"] = values
                _unique, codes = np.unique(composite, return_inverse=True)
                group_count = len(_unique)
        first = np.full(group_count, nrows, dtype="int64")
        np.minimum.at(first, codes, np.arange(nrows, dtype="int64"))
        code_order = np.argsort(first, kind="stable")
        if dense_codes:
            code_order = code_order[first[code_order] < nrows]
            first[first == nrows] = 0
        row_order = np.argsort(codes, kind="stable")
        boundaries = np.flatnonzero(np.diff(codes[row_order])) + 1
        starts = np.concatenate((np.array([0]), boundaries))
        stops = np.concatenate((boundaries, np.array([nrows])))
        groups = {
            int(codes[row_order[start]]): (int(start), int(stop))
            for start, stop in zip(starts, stops, strict=True)
        }
        ordered_codes = [int(code) for code in code_order]
        first_idx = pa.array(first, type=pa.int64())
        keys = tuple(values.combine_chunks().take(first_idx).to_pylist() for values in key_values)

        try:
            from fpstreams import _native
        except ImportError:
            return None

        columns = {
            field: table.column(idx).combine_chunks().to_numpy(zero_copy_only=False)
            for field, idx in indexes.items()
            if field not in integer_fields
        }
        integer_totals: dict[str, dict[tuple[Any, ...], int]] = {}
        if integer_fields:
            group_columns = {
                field: values.combine_chunks()
                for field, values in zip(spec.key_fields, key_values, strict=True)
            }
            requests: list[tuple[str, str]] = []
            aggregate_names: dict[str, str] = {}
            for idx, field in enumerate(sorted(integer_fields)):
                values = table.column(indexes[field]).combine_chunks()
                bounds = pc.min_max(values).as_py()
                wide = max(abs(bounds["min"]), abs(bounds["max"])) * nrows > 2**63 - 1
                if wide:
                    values = pc.cast(values, pa.decimal128(38, 0))
                aggregate_name = f"__fpstreams_value_{idx}"
                group_columns[aggregate_name] = values
                requests.append((aggregate_name, "sum"))
                aggregate_names[field] = f"{aggregate_name}_sum"
            grouped = (
                pa.table(group_columns)
                .group_by(
                    list(spec.key_fields),
                    use_threads=table.num_rows >= _READER_MULTI_MIN_ROWS,
                )
                .aggregate(requests)
            )
            grouped_rows = grouped.to_pylist()
            for field, aggregate_name in aggregate_names.items():
                integer_totals[field] = {
                    tuple(row[name] for name in spec.key_fields): int(row[aggregate_name])
                    for row in grouped_rows
                }
        output: list[dict[str, Any]] = []
        for code in ordered_codes:
            start, stop = groups[code]
            row_idx = row_order[start:stop]
            group_key = tuple(values[code] for values in keys)
            row: dict[str, Any] = (
                {node.key_names[0]: group_key[0]}
                if len(node.key_names) == 1
                else {name: group_key[idx] for idx, name in enumerate(node.key_names)}
            )
            for lane in spec.lanes:
                count = stop - start
                if lane.kind == "count":
                    row[lane.output_name] = count
                    continue
                if lane.value_field is None:
                    return None
                if lane.value_field in integer_fields:
                    row[lane.output_name] = integer_totals[lane.value_field][group_key]
                    continue
                selected = columns[lane.value_field][row_idx]
                if lane.kind == "sum":
                    row[lane.output_name] = _native.update_sum_f64_buffer(selected, 0.0)
                else:
                    accepted, total, compensation = _native.update_mean_f64_buffer(
                        selected, 0, 0.0, 0.0
                    )
                    row[lane.output_name] = (total + compensation) / accepted if accepted else None
            output.append(row)
        return output
    except (ArithmeticError, NotImplementedError, TypeError, ValueError):
        return None
    finally:
        memory.release(workspace, reclaimable=True)
        memory.return_reservation(workspace)


def _source_arrow_group_spec(
    spec: ArrowGroupAggregateSpec,
    prefix: ArrowPrefixPlan,
) -> ArrowGroupAggregateSpec | None:
    """Map projected group fields back to the retained source table."""
    key_field = source_arrow_field(spec.key_field, prefix)
    if key_field is None:
        return None
    lanes: list[Any] = []
    for lane in spec.lanes:
        if lane.value_field is None:
            lanes.append(lane)
            continue
        value_field = source_arrow_field(lane.value_field, prefix)
        if value_field is None:
            return None
        lanes.append(replace(lane, value_field=value_field))
    return ArrowGroupAggregateSpec(key_field, tuple(lanes))


def _arrow_pipeline_group_is_total(
    table: Any,
    spec: ArrowGroupAggregateSpec,
    prefix: ArrowPrefixPlan,
    pa: Any,
) -> bool:
    """Prove grouping cannot fail before a later prefix row is evaluated."""
    if table.num_rows == 0:
        return True
    source_spec = _source_arrow_group_spec(spec, prefix)
    if source_spec is None:
        return False
    names = tuple(table.schema.names)
    if names.count(source_spec.key_field) != 1:
        return False
    key_values = table.column(names.index(source_spec.key_field))
    if not _is_supported_arrow_group_key_type(pa.types, key_values.type):
        return False
    return _arrow_group_lane_columns(table, names, source_spec, pa.types) is not None


def _reuse_eager_pandas_group_table(
    table: Any,
    node: GroupAggregatePhysicalNode,
    descriptor: ArrowBatchSource,
) -> list[dict[str, Any]] | None:
    """Continue a pandas group decline from its already-converted table snapshot."""
    if descriptor.kind != "dataframe" or descriptor.columnar_opener is None:
        return None
    from fpstreams.data.tabular.adapters.arrow import (
        batch_to_rows as canonical_batch_to_rows,
    )

    def rows() -> Iterator[dict[str, Any]]:
        for batch in table.to_batches(max_chunksize=descriptor.batch_size):
            yield from canonical_batch_to_rows(batch)

    values = rows()
    if node.simple_sum is not None or node.closed_group is not None:
        from fpstreams.engine.execution.relational import _execute_authoritative_group

        return list(_execute_authoritative_group(values, node))
    return None


def _try_arrow_group_sum(  # noqa: C901 - guarded source/backend dispatch
    node: GroupAggregatePhysicalNode,
) -> list[dict[str, Any]] | None:
    """Aggregate a proven direct Arrow i64 field sum without boxing its input rows."""
    spec = node.arrow_i64_sum
    if spec is None:
        return None
    if isinstance(node.input, PipelinePhysicalNode):
        pipeline_input = node.input
        if not isinstance(spec, ArrowGroupAggregateSpec) or not isinstance(
            pipeline_input.input, SourcePhysicalNode
        ):
            return None
        source = pipeline_input.input.source
        native_data = source.native_data
        if not isinstance(native_data, ArrowBatchSource):
            return None
        from fpstreams.engine.execution.arrow import (
            retained_table_rows_are_canonical,
            try_arrow_table,
            try_validated_retained_arrow_table,
        )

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
        if (
            raw_table is None
            or not retained_table_rows_are_canonical(raw_table)
            or not _arrow_pipeline_group_is_total(raw_table, spec, prefix, pa)
        ):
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

        group_rows = _try_arrow_retained_group_aggregate(
            table,
            spec,
            node.key_names[0],
            pa,
            pc,
        )
        if group_rows is not None:
            return group_rows

        values = iter(batch_to_rows(table))
        if node.simple_sum is not None or node.closed_group is not None:
            from fpstreams.engine.execution.relational import _execute_authoritative_group

            return list(_execute_authoritative_group(values, node))
        raise RuntimeError("claimed Arrow group input has no canonical aggregate fallback")

    if not isinstance(node.input, SourcePhysicalNode):
        return None
    native_data = node.input.source.native_data
    if not isinstance(native_data, ArrowBatchSource):
        return None

    pa = import_module("pyarrow")
    pc = import_module("pyarrow.compute")
    if isinstance(spec, ArrowGroupAggregateSpec):
        if native_data.kind == "reader":
            return _try_arrow_reader_group_aggregate(
                node,
                native_data,
                spec,
                pa,
                pc,
            )
        if not node.input.source.capabilities.reiterable or native_data.kind not in {
            "table",
            "record_batch",
            "dataframe",
            "polars",
        }:
            return None
        descriptor = node.input.source.open_native(ArrowBatchSource)
        table = table_from_source(pa, descriptor)
        if table is None:
            return None
        from fpstreams.engine.execution import arrow as arrow_execution

        if not arrow_execution.retained_table_rows_are_valid(table):
            return _reuse_eager_pandas_group_table(table, node, native_data)
        group_rows = _try_arrow_retained_group_aggregate(
            table,
            spec,
            node.key_names[0],
            pa,
            pc,
        )
        if group_rows is not None:
            return group_rows
        if (
            not arrow_execution.retained_table_rows_are_canonical(table)
            or node.closed_group is None
        ):
            return _reuse_eager_pandas_group_table(table, node, native_data)
        from fpstreams.data.tabular.adapters.arrow import (
            batch_to_rows as canonical_batch_to_rows,
        )
        from fpstreams.engine.execution.relational import _execute_authoritative_group

        return list(_execute_authoritative_group(iter(canonical_batch_to_rows(table)), node))
    if native_data.kind == "csv" and (
        native_data.projection_opener is not None or native_data.projection_safe
    ):
        size_opener = native_data.byte_size_opener
        if size_opener is None:
            return None
        size_bytes = size_opener()
        if type(size_bytes) is not int or size_bytes < _CSV_MIN_BYTES:
            return None

    if native_data.kind == "reader":
        return _try_arrow_reader_group_sum(node, native_data, pa, pc)
    if native_data.kind in {"csv", "parquet"}:
        return _try_arrow_file_group_sum(node, native_data, pa, pc)
    if not node.input.source.capabilities.reiterable or native_data.kind not in {
        "table",
        "record_batch",
        "dataframe",
        "polars",
    }:
        return None
    descriptor = node.input.source.open_native(ArrowBatchSource)
    table = table_from_source(pa, descriptor)
    if table is None:
        return None

    # Empty row execution never evaluates selectors, even if the retained schema does
    # not contain them. Preserve that timing before consulting field metadata.
    if table.num_rows == 0:
        return []
    from fpstreams.engine.execution import arrow as arrow_execution

    if not arrow_execution.retained_table_rows_are_valid(table):
        return _reuse_eager_pandas_group_table(table, node, native_data)
    names = table.schema.names
    if names.count(spec.key_field) != 1 or names.count(spec.value_field) != 1:
        return _reuse_eager_pandas_group_table(table, node, native_data)
    key_values = table.column(names.index(spec.key_field))
    sum_values = table.column(names.index(spec.value_field))
    types = pa.types
    if not _is_supported_arrow_group_key_type(types, key_values.type):
        return _reuse_eager_pandas_group_table(table, node, native_data)
    if not types.is_int64(sum_values.type) or sum_values.null_count:
        return _reuse_eager_pandas_group_table(table, node, native_data)

    try:
        prepared_keys = _prepare_arrow_group_keys(key_values, types, pc)
        if prepared_keys is None:
            return _reuse_eager_pandas_group_table(table, node, native_data)
        key_values, encounter_order_values = prepared_keys
        bounds = pc.min_max(sum_values).as_py()
        maximum_absolute = max(abs(bounds["min"]), abs(bounds["max"]))
        wide_totals = maximum_absolute * table.num_rows > 2**63 - 1
        if wide_totals:
            sum_values = pc.cast(sum_values, pa.decimal128(38, 0))
        compact = pa.table(
            {
                "__fpstreams_group_key": key_values,
                "__fpstreams_group_value": sum_values,
            }
        )
        grouped = compact.group_by(
            "__fpstreams_group_key",
            use_threads=table.num_rows >= _READER_MULTI_MIN_ROWS,
        ).aggregate([("__fpstreams_group_value", "sum")])
        grouped_names = tuple(grouped.schema.names)
        key_field = "__fpstreams_group_key"
        total_field = "__fpstreams_group_value_sum"
        if grouped_names.count(key_field) != 1 or grouped_names.count(total_field) != 1:
            return _reuse_eager_pandas_group_table(table, node, native_data)
        keys = grouped.column(grouped_names.index(key_field)).to_pylist()
        totals = grouped.column(grouped_names.index(total_field)).to_pylist()
        encounter_order = encounter_order_values.to_pylist()
    except (ArithmeticError, NotImplementedError, TypeError, ValueError):
        return _reuse_eager_pandas_group_table(table, node, native_data)

    totals_by_key = dict(zip(keys, totals, strict=True))
    keys = encounter_order
    totals = [totals_by_key[key] for key in keys]
    key_name = node.key_names[0]
    if not wide_totals:
        return [
            {key_name: key, spec.output_name: total}
            for key, total in zip(keys, totals, strict=True)
        ]
    result: list[dict[str, Any]] = []
    for key, total in zip(keys, totals, strict=True):
        row = {key_name: key}
        row[spec.output_name] = int(total)
        result.append(row)
    return result
