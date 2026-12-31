"""Track direct primitive record fields through the row operations that preserve them."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from fpstreams.engine.planning.model.sync import FilterOp, MapOp, Operation


def source_row_fields(source: Any) -> dict[str, str] | None:
    """Map fields from supported typed row sources to their original source columns."""
    from fpstreams.data.tabular.adapters.numpy import NumpyRowSource
    from fpstreams.engine.planning.backends.arrow.source import ArrowBatchSource

    if type(source) is NumpyRowSource:
        return {name: name for name in source.columns}
    if isinstance(source, ArrowBatchSource):
        schema = source.resolve_schema()
        if schema is None:
            return None
        names = tuple(schema.names)
        if len(set(names)) != len(names):
            return None
        return {name: name for name in names}
    return None


def track_row_fields(
    fields: dict[str, str], operations: Iterable[Operation]
) -> dict[str, str] | None:
    """Retain source-field bindings through structured filters, direct selects, and renames."""
    from fpstreams.data.tabular.rows import (
        _materialized_rename_spec,
        _materialized_select_spec,
    )
    from fpstreams.engine.planning.backends.arrow import (
        _direct_primitive_filter,
        _row_stage_descriptor,
    )

    for operation in operations:
        if isinstance(operation, FilterOp) and _direct_primitive_filter(operation):
            continue
        if not isinstance(operation, MapOp):
            return None
        descriptor = _row_stage_descriptor(operation.function)
        if descriptor is None:
            return None
        if descriptor.kind == "select":
            selectors = _materialized_select_spec(operation.function)
            if selectors != descriptor.selectors:
                return None
            projected: dict[str, str] = {}
            for output, field in selectors:
                if type(output) is not str or type(field) is not str:
                    return None
                if field not in fields:
                    return None
                projected[output] = fields[field]
            fields = projected
            continue
        if descriptor.kind == "rename":
            renames = _materialized_rename_spec(operation.function)
            if renames != descriptor.selectors:
                return None
            rename_map = dict(renames)
            output_names = tuple(rename_map.get(name, name) for name in fields)
            if len(set(output_names)) != len(fields):
                return None
            fields = dict(zip(output_names, fields.values(), strict=True))
            continue
        return None
    return fields
