"""Exact Arrow numeric reductions and borrowed-buffer mean execution."""

from __future__ import annotations

import sys
from collections.abc import Iterator
from typing import Any, Literal as TypeLiteral

from fpstreams.core.expressions.row_ir import Field
from fpstreams.engine.execution.arrow import (
    _ARROW_PYTHON_EXTREME_MAX_ROWS,
    _ARROW_REDUCTION_MISSING,
    _EXPECTED_ARROW_ERRORS,
    ArrowI64Reduction as _ArrowI64Reduction,
    _arrow_modules,
    _expr_of,
    arrow_schema_has_primitive_rows,
    observe_arrow_batch_rows,
)
from fpstreams.engine.planning.backends.arrow import ArrowPrefixPlan
from fpstreams.engine.planning.backends.arrow.source import (
    ArrowBatchSource as _ArrowBatchSource,
)
from fpstreams.engine.planning.model.logical import Pipeline
from fpstreams.engine.planning.model.sync import MapOp
from fpstreams.engine.runtime.ownership.iterators import closing_iterators


def arrow_i64_sum(
    values: Any,
    row_count: int,
    pa: Any,
    pc: Any,
    *,
    bounds: Any | None = None,
) -> int:
    """Return an exact Python integer sum for one nonempty int64 Arrow array."""
    if values.null_count:
        raise TypeError("unsupported operand type(s) for +: 'int' and 'NoneType'")
    if bounds is None:
        bounds = pc.min_max(values).as_py()
    maximum_absolute = max(abs(bounds["min"]), abs(bounds["max"]))
    if maximum_absolute * row_count > 2**63 - 1:
        values = pc.cast(values, pa.decimal128(38, 0))
    subtotal = pc.sum(values).as_py()
    return 0 if subtotal is None else int(subtotal)


def arrow_i64_extreme(
    current: Any,
    values: Any,
    kind: TypeLiteral["min", "max"],
    pc: Any,
    *,
    missing: object,
) -> Any:
    """Fold one Arrow array while retaining Python's ordered null comparisons."""
    candidates = (
        values.to_pylist()
        if values.null_count or len(values) <= _ARROW_PYTHON_EXTREME_MAX_ROWS
        else (pc.min_max(values).as_py()[kind],)
    )
    for candidate in candidates:
        if (
            current is missing
            or (kind == "min" and candidate < current)
            or (kind == "max" and candidate > current)
        ):
            current = candidate
    return current


def _reduce_arrow_i64_extreme_batches(
    iterator: Iterator[Any],
    field_index: int,
    kind: TypeLiteral["min", "max"],
    pc: Any,
    *,
    capture_source_error: bool,
) -> _ArrowI64Reduction:
    """Reduce one exact int64 extreme while keeping source failures distinct."""
    seen = False
    current: Any = _ARROW_REDUCTION_MISSING
    while True:
        try:
            batch = next(iterator)
        except StopIteration:
            break
        except ValueError as error:
            if capture_source_error:
                value = None if current is _ARROW_REDUCTION_MISSING else current
                return _ArrowI64Reduction(seen, value, error)
            raise
        try:
            observe_arrow_batch_rows(batch)
        except ValueError as error:
            if capture_source_error:
                value = None if current is _ARROW_REDUCTION_MISSING else current
                return _ArrowI64Reduction(seen, value, error)
            raise
        if batch.num_rows:
            seen = True
            current = arrow_i64_extreme(
                current,
                batch.column(field_index),
                kind,
                pc,
                missing=_ARROW_REDUCTION_MISSING,
            )
    return _ArrowI64Reduction(
        seen,
        None if current is _ARROW_REDUCTION_MISSING else current,
    )


def reduce_arrow_i64_batches(
    batches: Iterator[Any],
    field_index: int,
    kind: TypeLiteral["sum", "min", "max"],
    pa: Any,
    pc: Any,
    *,
    capture_source_error: bool = False,
) -> _ArrowI64Reduction:
    """Reduce exact int64 columns without losing empty or ordered-null semantics."""
    seen = False
    try:
        iterator = iter(batches)
    except ValueError as error:
        if capture_source_error:
            identity = 0 if kind == "sum" else None
            return _ArrowI64Reduction(False, identity, error)
        raise
    if kind == "sum":
        total = 0
        while True:
            try:
                batch = next(iterator)
            except StopIteration:
                break
            except ValueError as error:
                if capture_source_error:
                    return _ArrowI64Reduction(seen, total, error)
                raise
            try:
                observe_arrow_batch_rows(batch)
            except ValueError as error:
                if capture_source_error:
                    return _ArrowI64Reduction(seen, total, error)
                raise
            row_count = int(batch.num_rows)
            if row_count:
                seen = True
                total += arrow_i64_sum(batch.column(field_index), row_count, pa, pc)
        return _ArrowI64Reduction(seen, total)

    return _reduce_arrow_i64_extreme_batches(
        iterator,
        field_index,
        kind,
        pc,
        capture_source_error=capture_source_error,
    )


def try_arrow_i64_field_reduction(
    plan: Pipeline,
    prefix: ArrowPrefixPlan,
    kind: TypeLiteral["sum", "min", "max"],
) -> _ArrowI64Reduction | None:
    """Reduce one complete direct-field Arrow plan or decline before unsafe consumption."""
    direct = _guarded_arrow_direct_field(plan, prefix)
    if direct is None:
        return None
    descriptor, field_index, field_type, pa, pc = direct
    if not pa.types.is_int64(field_type):
        return None

    retained = descriptor.materialized_data
    selected_has_nulls = bool(
        descriptor.kind in {"table", "record_batch"}
        and retained is not None
        and retained.column(field_index).null_count
    )
    plan.source.open_native(_ArrowBatchSource)
    try:
        batches = descriptor.open_batches()
    except ValueError as error:
        identity = 0 if kind == "sum" else None
        return _ArrowI64Reduction(False, identity, error)
    with closing_iterators((batches,)):
        if descriptor.kind == "reader" or selected_has_nulls:
            return reduce_arrow_i64_batches(
                batches,
                field_index,
                kind,
                pa,
                pc,
                capture_source_error=True,
            )
        try:
            return reduce_arrow_i64_batches(
                batches,
                field_index,
                kind,
                pa,
                pc,
                capture_source_error=True,
            )
        except _EXPECTED_ARROW_ERRORS:
            return None


def _guarded_arrow_direct_field(
    plan: Pipeline, prefix: ArrowPrefixPlan
) -> tuple[_ArrowBatchSource, int, Any, Any, Any] | None:
    """Resolve one closed direct field without claiming or opening its Arrow source."""
    if (
        plan.engine != "auto"
        or plan.parallel is not None
        or prefix.operation_count != len(plan.operations)
        or len(prefix.operations) != 1
        or not isinstance(operation := prefix.operations[0], MapOp)
        or type(root := _expr_of(operation)) is not Field
        or type(root.name) is not str
        or "." in root.name
    ):
        return None
    descriptor = plan.source.native_data
    if not isinstance(descriptor, _ArrowBatchSource) or descriptor.kind not in {
        "table",
        "record_batch",
        "reader",
    }:
        return None
    if descriptor.kind != "reader" and not plan.source.capabilities.reiterable:
        return None
    schema = descriptor.schema_hint
    if schema is None:
        return None
    pa, pc = _arrow_modules()
    names = tuple(schema.names)
    if names.count(root.name) != 1 or not arrow_schema_has_primitive_rows(pa, schema):
        return None
    field_index = names.index(root.name)
    return descriptor, field_index, schema.field(field_index).type, pa, pc


def _arrow_numeric_buffer(
    values: Any, format_code: TypeLiteral["q", "d"]
) -> memoryview[int] | memoryview[float]:
    """Borrow one nonempty primitive Arrow value buffer at its logical array offset."""
    data = values.buffers()[1]
    if data is None:
        raise TypeError("nonempty numeric Arrow array is missing its value buffer")
    width = 8
    sliced = data.slice(int(values.offset) * width, len(values) * width)
    return memoryview(sliced).cast(format_code)


def try_arrow_numeric_field_mean(
    plan: Pipeline, prefix: ArrowPrefixPlan
) -> tuple[bool, float | None]:
    """Compute a Python-compatible compensated mean over one direct Arrow field."""
    if sys.byteorder != "little":
        return False, None
    direct = _guarded_arrow_direct_field(plan, prefix)
    if direct is None:
        return False, None
    descriptor, field_index, field_type, pa, _pc = direct
    if pa.types.is_int64(field_type):
        endpoint_name = "update_mean_i64_buffer"
        format_code: TypeLiteral["q", "d"] = "q"
    elif pa.types.is_float64(field_type):
        endpoint_name = "update_mean_f64_buffer"
        format_code = "d"
    else:
        return False, None

    try:
        from fpstreams import _native
    except ImportError:
        return False, None
    endpoint = getattr(_native, endpoint_name, None)
    if not callable(endpoint):
        return False, None

    plan.source.open_native(_ArrowBatchSource)
    batches = descriptor.open_batches()
    state: tuple[int, float, float] = (0, 0.0, 0.0)
    with closing_iterators((batches,)):
        for batch in batches:
            observe_arrow_batch_rows(batch)
            values = batch.column(field_index)
            if values.null_count:
                raise TypeError("statistics require real numeric values")
            if not len(values):
                continue
            view = _arrow_numeric_buffer(values, format_code)
            try:
                state = endpoint(view, *state)
            finally:
                view.release()
    count, total, compensation = state
    return True, None if not count else (total + compensation) / count
