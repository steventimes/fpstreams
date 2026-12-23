"""Arrow table acquisition and operation recovery shared by relational aggregates."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

from fpstreams.engine.physical.plan import (
    CompiledExpressionPhysicalNode,
    PhysicalNode,
    RowPhysicalNode,
    SortPhysicalNode,
)
from fpstreams.engine.planning.backends.arrow.source import ArrowBatchSource
from fpstreams.engine.runtime.ownership.iterators import close_iterators


def table_from_source(pa: Any, source: ArrowBatchSource) -> Any | None:
    """Return a source-owned table, draining and closing reader batches when needed."""
    retained = source.materialized_data
    if source.kind == "table" and isinstance(retained, pa.Table):
        return retained
    if source.kind == "record_batch" and isinstance(retained, pa.RecordBatch):
        try:
            return pa.Table.from_batches([retained], schema=source.schema_hint)
        except (TypeError, ValueError):
            return None
    if source.columnar_opener is not None:
        table = source.columnar_opener()
        return table if isinstance(table, pa.Table) else None

    batches = source.open_batches()
    active_error: BaseException | None = None
    try:
        materialized = list(batches)
    except BaseException as error:
        active_error = error
        raise
    finally:
        close_iterators((batches,), active_error=active_error)
    try:
        return pa.Table.from_batches(materialized, schema=source.schema_hint)
    except (TypeError, ValueError):
        return None


def planning_operations(
    nodes: tuple[PhysicalNode, ...],
) -> tuple[Any, ...] | None:
    """Recover original operations from the supported Arrow pipeline stages."""
    operations: list[Any] = []
    for node in nodes:
        if not isinstance(
            node,
            (RowPhysicalNode, CompiledExpressionPhysicalNode, SortPhysicalNode),
        ):
            return None
        operations.append(node.operation)
    return tuple(operations)
