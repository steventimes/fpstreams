"""Guarded retained Arrow sorting and canonical result conversion."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

from fpstreams.engine.planning.backends.arrow.source import (
    ArrowBatchSource as _ArrowBatchSource,
)
from fpstreams.engine.execution.arrow import (
    ArrowBatchSource,
    _EXPECTED_ARROW_ERRORS,
    _arrow_modules,
    _has_primitive_builtin_schema,
    batch_to_rows,
)


def _retained_stable_sort_result(plan: Any) -> tuple[Any, _ArrowBatchSource] | None:
    """Return one guarded stable Arrow sort result before Python row conversion."""
    from fpstreams.core.expressions.selectors import _direct_field
    from fpstreams.engine.physical.plan import SortPhysicalNode, SortStrategy

    if (
        plan.root is not None
        or plan.engine != "auto"
        or plan.parallel is not None
        or len(plan.nodes) != 1
        or not isinstance(node := plan.nodes[0], SortPhysicalNode)
        or node.strategy is not SortStrategy.ARROW_STABLE
        or node.operation.buffer_size is not None
        or type(node.operation.reverse) is not bool
        or (field := _direct_field(node.operation.key)) is None
        or not plan.source.capabilities.reiterable
    ):
        return None
    descriptor = plan.source.native_data
    if (
        not isinstance(descriptor, ArrowBatchSource)
        or descriptor.kind not in {"table", "record_batch"}
        or descriptor.materialized_data is None
    ):
        return None

    pa, pc = _arrow_modules()
    retained = descriptor.materialized_data
    if descriptor.kind == "table":
        if not isinstance(retained, pa.Table):
            return None
    elif not isinstance(retained, pa.RecordBatch):
        return None
    schema = retained.schema
    names = tuple(schema.names)
    if names.count(field) != 1 or not _has_primitive_builtin_schema(pa, schema):
        return None
    field_index = names.index(field)
    key_values = retained.column(field_index)
    types = pa.types
    if key_values.null_count or not (
        types.is_boolean(key_values.type)
        or types.is_integer(key_values.type)
        or types.is_string(key_values.type)
        or types.is_large_string(key_values.type)
        or types.is_binary(key_values.type)
        or types.is_large_binary(key_values.type)
        or types.is_fixed_size_binary(key_values.type)
    ):
        return None

    try:
        retained.validate(full=True)
    except _EXPECTED_ARROW_ERRORS:
        return None

    plan.source.open_native(ArrowBatchSource)
    order = "descending" if node.operation.reverse else "ascending"
    try:
        indices = pc.sort_indices(retained, sort_keys=[(field, order)])
        ordered = pc.take(retained, indices)
    except _EXPECTED_ARROW_ERRORS:
        return None
    return ordered, descriptor


def _retained_sorted_batches(
    ordered: Any, descriptor: _ArrowBatchSource
) -> Iterator[Any]:
    """Yield one ordered retained result in the adapter's canonical batch bounds."""
    if descriptor.kind == "table":
        yield from ordered.to_batches(max_chunksize=descriptor.batch_size)
        return
    for offset in range(0, ordered.num_rows, descriptor.batch_size):
        yield ordered.slice(offset, descriptor.batch_size)


def materialize_retained_stable_sort(
    plan: Any,
) -> list[Any] | None:
    """Collect a guarded retained Arrow sort without per-row generator forwarding."""
    result = _retained_stable_sort_result(plan)
    if result is None:
        return None
    ordered, descriptor = result
    rows: list[Any] = []
    for batch in _retained_sorted_batches(ordered, descriptor):
        rows.extend(batch_to_rows(batch))
    return rows


def try_retained_stable_sort(
    plan: Any,
) -> Iterator[Any] | None:
    """Sort one proven retained Arrow source without first constructing row dictionaries."""
    result = _retained_stable_sort_result(plan)
    if result is None:
        return None
    ordered, descriptor = result

    def rows() -> Iterator[Any]:
        """Convert the already ordered primitive Arrow values in canonical batch bounds."""
        for batch in _retained_sorted_batches(ordered, descriptor):
            yield from batch_to_rows(batch)

    return rows()
