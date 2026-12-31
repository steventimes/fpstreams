"""Record join execution and guarded materialization adapters."""

from __future__ import annotations

import os
import sys
from collections.abc import Callable, Iterator
from importlib import import_module
from types import MappingProxyType
from typing import Any, cast

from fpstreams.core.expressions.selectors import _direct_field
from fpstreams.data.tabular.external.spill import spilled_join
from fpstreams.data.tabular.external.spill_limits import SpillLimits
from fpstreams.data.tabular.join import (
    _check_unique_key,
    _direct_mapping_mro,
    _fill_unmatched_join_plan,
    _join_targets,
    _JoinTargetCache,
    _merge_join_plan_snapshot,
    _merge_join_records,
    _merge_join_snapshot,
    _requires_unique_left,
    _select_direct_mapping_field,
    _semi_or_anti_join,
    _semi_or_anti_join_from_keys,
    execute_left_join,
    execute_right_or_full_join,
)
from fpstreams.data.tabular.records import _as_record, _remember_columns
from fpstreams.engine.physical.plan import PhysicalPlan
from fpstreams.engine.physical.relational import (
    JoinPhysicalNode,
    JoinStrategy,
    NativeRecordJoinSpec,
    PhysicalRelNode,
    PipelinePhysicalNode,
    SourcePhysicalNode,
)
from fpstreams.engine.planning.backends.arrow.source import ArrowBatchSource
from fpstreams.engine.runtime._distinct import (
    dict_get,
    dict_set,
    reraise_key_type_error,
)
from fpstreams.engine.runtime.ownership.iterators import close_iterators, closing_iterators
from fpstreams.engine.runtime.ownership.query import QueryRuntime
from fpstreams.errors import BufferLimitError, DuplicateKeyError

_ARROW_UNIQUE_JOIN_MIN_ROWS = 128
_ARROW_MANY_JOIN_BATCH_ROWS = 1_024
_EXPECTED_ARROW_JOIN_ERRORS = (
    ArithmeticError,
    NotImplementedError,
    TypeError,
    ValueError,
)

RelationalExecutor = Callable[[PhysicalRelNode, QueryRuntime], Iterator[Any]]


def _adaptive_join_sources_are_typed(node: JoinPhysicalNode) -> bool:
    """Admit primitive record sources and direct-field row pipelines."""
    left_field = _direct_field(node.spec.left_key)
    right_field = _direct_field(node.spec.right_key)
    if left_field is None or right_field is None:
        return False
    from fpstreams.data.tabular.adapters.numpy import NumpyRowSource

    def source_fields(
        root: PhysicalRelNode,
    ) -> tuple[SourcePhysicalNode, dict[str, str]] | None:
        if isinstance(root, SourcePhysicalNode):
            source = root.source.native_data
            if type(source) is NumpyRowSource:
                return root, {name: name for name in source.columns}
            if isinstance(source, ArrowBatchSource):
                schema = source.resolve_schema()
                if schema is not None:
                    return root, {name: name for name in schema.names}
            return None
        if isinstance(root, PipelinePhysicalNode) and root.field_sources is not None:
            source = source_fields(root.input)
            if source is not None:
                return source[0], dict(root.field_sources)
        return None

    def supported(root: PhysicalRelNode, key_field: str) -> bool:
        fields = source_fields(root)
        if fields is None:
            return False
        source_node, mapping = fields
        if key_field not in mapping:
            return False
        source = source_node.source.native_data
        source_names = tuple(mapping.values())
        if type(source) is NumpyRowSource:
            return bool(
                all(name in source.columns for name in source_names)
                and source.array.dtype.kind in "biu"
            )
        if not isinstance(source, ArrowBatchSource):
            return False
        schema = source.resolve_schema()
        if schema is None:
            return False
        pa_types = import_module("pyarrow").types
        if any(schema.get_field_index(name) < 0 for name in source_names):
            return False
        for name in source_names:
            data_type = schema.field(name).type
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
                return False
        return True

    return supported(node.left, left_field) and supported(node.right, right_field)


def _adaptive_semi_or_anti_join(
    left_source: Iterator[Any],
    right_source: Iterator[Any],
    *,
    left_key: Callable[[Any], Any],
    right_key: Callable[[Any], Any],
    how: str,
    validate: str,
    runtime: QueryRuntime,
    tempdir: str | os.PathLike[str] | None,
) -> Iterator[dict[str, Any]]:
    """Transfer an oversized right membership set into the existing partitioned join."""
    memory = runtime.memory
    memory.refresh()
    workspace = min(64 * 1024, max(4 * 1024, memory.available_bytes // 8))
    if workspace < 4 * 1024 or not memory.reserve(workspace):
        raise BufferLimitError("adaptive semi/anti join requires at least 4 KiB of spill workspace")
    memory.account(workspace, reclaimable=True)
    writer_buffer = max(2 * 1024, workspace // 2)
    keys: set[Any] = set()
    state_bytes = 0
    state_reserved = 0
    right_iterator = iter(right_source)
    row = key = None
    cached_mapping_type: type[Any] | None = None
    cached_mapping_mro: tuple[type[Any], ...] | None = None
    active_error: BaseException | None = None
    try:
        for position, row in enumerate(right_iterator):
            if position and position % 4096 == 0:
                memory.refresh()
            row_type = type(row)
            if row_type is MappingProxyType:
                dict(row)
            elif row_type is not dict:
                if row_type is cached_mapping_type and row_type.__mro__ is cached_mapping_mro:
                    dict(row)
                else:
                    _as_record(row)
                    mapping_mro = _direct_mapping_mro(row_type)
                    if mapping_mro is not None:
                        cached_mapping_type = row_type
                        cached_mapping_mro = mapping_mro
            key = right_key(row)
            unique_right = validate in {"1:1", "m:1"}
            if unique_right:
                if key in keys:
                    raise ValueError(
                        f"join validate={validate!r} requires unique right keys; "
                        f"found duplicate {key!r}"
                    )
            else:
                previous_size = len(keys)
                keys.add(key)
                if len(keys) == previous_size:
                    continue
            key_bytes = 96 + sys.getsizeof(key)
            needed = state_bytes + key_bytes
            while needed > state_reserved:
                claim = max(
                    64 * 1024,
                    ((needed - state_reserved + 65535) // 65536) * 65536,
                )
                if not memory.reserve(claim):
                    if unique_right:
                        keys.add(key)
                    state_bytes += key_bytes
                    memory.account(key_bytes, reclaimable=True)

                    def transfer_keys() -> Iterator[tuple[int, Any, None]]:
                        nonlocal key, keys, row, state_bytes, state_reserved
                        for prefix_position, prefix_key in enumerate(keys):
                            yield prefix_position, prefix_key, None
                        del prefix_key
                        keys = set()
                        key = None
                        row = None
                        memory.release(state_bytes, reclaimable=True)
                        state_bytes = 0
                        if state_reserved:
                            memory.return_reservation(state_reserved)
                            state_reserved = 0

                    memory.refresh()
                    available = max(
                        0,
                        memory.budget_bytes - memory.reserved_bytes + state_reserved,
                    )
                    limits = SpillLimits(
                        max_partition_rows=max(1, min(100_000, available // 1024)),
                        max_partition_bytes=max(1, min(64 * 1024 * 1024, available // 16)),
                        max_output_rows=sys.maxsize,
                    )
                    yield from spilled_join(
                        left_source,
                        right_iterator,
                        left_key=left_key,
                        right_key=right_key,
                        how=how,
                        shared_names=set(),
                        suffix="_right",
                        validate=validate,
                        partitions=32,
                        tempdir=tempdir,
                        limits=limits,
                        as_record=_as_record,
                        remember_columns=_remember_columns,
                        join_targets=_join_targets,
                        merge_records=_merge_join_records,
                        runtime=runtime,
                        validate_right_before_left=True,
                        right_prefix=transfer_keys(),
                        right_start_position=position + 1,
                        writer_buffer_bytes=writer_buffer,
                    )
                    return
                state_reserved += claim
                needed = state_bytes + key_bytes
            if unique_right:
                keys.add(key)
            state_bytes += key_bytes
            memory.account(key_bytes, reclaimable=True)

        yield from _semi_or_anti_join_from_keys(
            left_source, keys, left_key=left_key, how=how, validate=validate
        )
    except BaseException as error:
        active_error = error
        raise
    finally:
        keys = set()
        row = key = None
        memory.release(state_bytes, reclaimable=True)
        if state_reserved:
            memory.return_reservation(state_reserved)
        memory.release(workspace, reclaimable=True)
        memory.return_reservation(workspace)
        close_iterators((right_iterator,), active_error=active_error)


def _adaptive_regular_join_required(node: JoinPhysicalNode, runtime: QueryRuntime) -> bool:
    """Select a budgeted right build when its typed upper estimate can exceed capacity."""
    memory = runtime.memory
    memory.refresh()
    if not _adaptive_join_sources_are_typed(node):
        return False
    estimate = _adaptive_join_source_estimate(node.right)
    return estimate is None or estimate > memory.available_bytes


def _adaptive_right_full_join_required(node: JoinPhysicalNode, runtime: QueryRuntime) -> bool:
    """Select partitioned right/full execution when both retained sides exceed budget."""
    if not _adaptive_join_sources_are_typed(node):
        return False
    runtime.memory.refresh()
    left = _adaptive_join_source_estimate(node.left)
    right = _adaptive_join_source_estimate(node.right)
    return left is None or right is None or left + right > runtime.memory.available_bytes


def _adaptive_left_validation_requires_spill(node: JoinPhysicalNode, runtime: QueryRuntime) -> bool:
    """Keep large left uniqueness state in the existing partition validator."""
    if node.spec.logical.validate not in {"1:1", "1:m"}:
        return False
    if not _adaptive_join_sources_are_typed(node):
        return False
    runtime.memory.refresh()
    left_estimate = _adaptive_join_source_estimate(node.left)
    right_estimate = _adaptive_join_source_estimate(node.right)
    return (
        left_estimate is None
        or right_estimate is None
        or left_estimate + right_estimate > runtime.memory.available_bytes
    )


def _adaptive_join_source_estimate(node: PhysicalRelNode) -> int | None:
    if isinstance(node, PipelinePhysicalNode):
        if node.field_sources is None:
            return None
        field_count = len(node.field_sources)
        source_names = tuple(field for _output, field in node.field_sources)
        while isinstance(node, PipelinePhysicalNode):
            node = node.input
    else:
        field_count = None
        source_names = ()
    if not isinstance(node, SourcePhysicalNode):
        return None
    source = node.source.native_data
    if isinstance(source, ArrowBatchSource):
        rows = node.source.current_exact_size()
        if rows is None:
            return None
        schema = source.resolve_schema()
        if schema is None:
            return None
        pa_types = import_module("pyarrow").types
        field_types = tuple(schema.field(name).type for name in (source_names or schema.names))
        field_types = tuple(
            data_type.value_type if pa_types.is_dictionary(data_type) else data_type
            for data_type in field_types
        )
        variable_width = any(
            pa_types.is_string(data_type)
            or pa_types.is_large_string(data_type)
            or pa_types.is_binary(data_type)
            or pa_types.is_large_binary(data_type)
            for data_type in field_types
        )
        if source.materialized_data is None and variable_width:
            return None
        estimate = rows * (512 + (field_count or len(schema.names)) * 96)
        if source.materialized_data is not None:
            estimate += source.materialized_data.nbytes
        return estimate
    from fpstreams.data.tabular.adapters.numpy import NumpyRowSource

    if type(source) is NumpyRowSource:
        return len(source) * (512 + (field_count or len(source.columns)) * 96) + int(
            source.array.nbytes
        )
    return None


def _adaptive_inner_left_join(
    left_source: Iterator[Any],
    right_source: Iterator[Any],
    *,
    left_key: Callable[[Any], Any],
    right_key: Callable[[Any], Any],
    how: str,
    shared_names: set[str],
    suffix: str,
    validate: str,
    runtime: QueryRuntime,
    tempdir: str | os.PathLike[str] | None,
) -> Iterator[dict[str, Any]]:
    """Build the right index once, transferring cached keyed records on pressure."""
    memory = runtime.memory
    memory.refresh()
    workspace = min(64 * 1024, max(4 * 1024, memory.available_bytes // 8))
    if workspace < 4 * 1024 or not memory.reserve(workspace):
        raise BufferLimitError("adaptive join requires at least 4 KiB of spill workspace")
    memory.account(workspace, reclaimable=True)
    writer_buffer = max(2 * 1024, workspace // 2)
    records: list[dict[str, Any]] = []
    keys: list[Any] = []
    index: dict[Any, list[int]] = {}
    columns: list[str] = []
    seen_columns: set[str] = set()
    state_bytes = 0
    state_reserved = 0
    right_iterator = iter(right_source)
    row = record = key = positions = None
    active_error: BaseException | None = None
    try:
        for position, row in enumerate(right_iterator):
            if position and position % 4096 == 0:
                memory.refresh()
            record = _as_record(row)
            key = right_key(row)
            right_unique = validate in {"1:1", "m:1"}
            positions = index.get(key)
            if positions is not None and right_unique:
                raise ValueError(
                    f"join validate={validate!r} requires unique right keys; "
                    f"found duplicate {key!r}"
                )
            entry_bytes = (
                160
                + sys.getsizeof(record)
                + sum(sys.getsizeof(value) for value in record.values())
                + sys.getsizeof(key)
            )
            if positions is None:
                entry_bytes += 72
            needed = state_bytes + entry_bytes
            while needed > state_reserved:
                claim = max(
                    64 * 1024,
                    ((needed - state_reserved + 65535) // 65536) * 65536,
                )
                if not memory.reserve(claim):
                    records.append(record)
                    keys.append(key)
                    if positions is None:
                        index[key] = [position]
                    else:
                        positions.append(position)
                    _remember_columns(record, columns, seen_columns)
                    state_bytes += entry_bytes
                    memory.account(entry_bytes, reclaimable=True)

                    def transfer_build() -> Iterator[tuple[int, Any, dict[str, Any]]]:
                        nonlocal key, positions, record, records
                        nonlocal row, keys, index, state_bytes, state_reserved
                        for right_position, (right_key_value, right_record) in enumerate(
                            zip(keys, records, strict=True)
                        ):
                            yield right_position, right_key_value, right_record
                        del right_position, right_key_value, right_record
                        records = []
                        keys = []
                        index = {}
                        key = None
                        positions = None
                        record = {}
                        row = None
                        memory.release(state_bytes, reclaimable=True)
                        state_bytes = 0
                        if state_reserved:
                            memory.return_reservation(state_reserved)
                            state_reserved = 0

                    available = max(0, memory.available_bytes)
                    limits = SpillLimits(
                        max_partition_rows=max(1, min(100_000, available // 1024)),
                        max_partition_bytes=max(64 * 1024, available // 8),
                        max_matches_per_key=sys.maxsize,
                        max_output_rows=sys.maxsize,
                    )
                    yield from spilled_join(
                        left_source,
                        right_iterator,
                        left_key=left_key,
                        right_key=right_key,
                        how=how,
                        shared_names=shared_names,
                        suffix=suffix,
                        validate=validate,
                        partitions=32,
                        tempdir=tempdir,
                        limits=limits,
                        as_record=_as_record,
                        remember_columns=_remember_columns,
                        join_targets=_join_targets,
                        merge_records=_merge_join_records,
                        runtime=runtime,
                        allow_skew_blocks=True,
                        validate_right_before_left=True,
                        right_prefix=transfer_build(),
                        right_prefix_columns=tuple(columns),
                        right_start_position=position + 1,
                        writer_buffer_bytes=writer_buffer,
                        reserved_writer_buffer_bytes=writer_buffer,
                    )
                    return
                state_reserved += claim
            if positions is None:
                index[key] = [position]
            else:
                positions.append(position)
            records.append(record)
            keys.append(key)
            _remember_columns(record, columns, seen_columns)
            state_bytes += entry_bytes
            memory.account(entry_bytes, reclaimable=True)

        seen_left: set[Any] | None = set() if _requires_unique_left(validate) else None
        left_iterator = iter(left_source)
        left_position = 0
        left_error: BaseException | None = None
        try:
            for row in left_iterator:
                left_position += 1
                if left_position % 4096 == 0:
                    memory.refresh()
                left = _as_record(row)
                key = left_key(row)
                if seen_left is not None:
                    _check_unique_key(seen_left, key, validate=validate, side="left")
                matches = index.get(key)
                if matches is None:
                    if how == "left":
                        targets = _join_targets(
                            left, tuple(columns), shared_names=shared_names, suffix=suffix
                        )
                        merged = dict(left)
                        for name, target in targets:
                            if name not in shared_names:
                                merged[target] = None
                        yield merged
                    continue
                targets = _join_targets(
                    left, tuple(columns), shared_names=shared_names, suffix=suffix
                )
                for right_position in matches:
                    yield _merge_join_records(left, records[right_position], targets, shared_names)
        except BaseException as error:
            left_error = error
            raise
        finally:
            close_iterators((left_iterator,), active_error=left_error)
    except BaseException as error:
        active_error = error
        raise
    finally:
        records = []
        keys = []
        index = {}
        row = record = key = positions = None
        memory.release(state_bytes, reclaimable=True)
        if state_reserved:
            memory.return_reservation(state_reserved)
        memory.release(workspace, reclaimable=True)
        memory.return_reservation(workspace)
        close_iterators((right_iterator,), active_error=active_error)


def _try_native_i64_record_join(
    native_module: Any,
    root: JoinPhysicalNode,
    left: list[Any] | tuple[Any, ...],
    right: list[Any] | tuple[Any, ...],
    native: NativeRecordJoinSpec,
    max_supported_fields: int,
) -> list[dict[str, Any]] | None:
    """Try the narrow exact-dict integer-key ABI before broader guarded kernels."""
    max_fields = getattr(native_module, "record_join_max_fields", None)
    if type(max_fields) is not int or max_fields != max_supported_fields:
        return None
    left_join = root.spec.logical.how == "left"
    if root.spec.logical.validate == "m:m":
        kernel = getattr(native_module, "join_i64_many_dict_rows", None)
    else:
        kernel = getattr(native_module, "join_i64_unique_dict_rows", None)
    if not callable(kernel):
        return None

    arguments = (
        left,
        right,
        native.left_field,
        native.right_field,
        left_join,
    )
    return cast(list[dict[str, Any]] | None, kernel(*arguments))


def _execute_join(
    node: JoinPhysicalNode,
    runtime: QueryRuntime,
    execute_relational: RelationalExecutor,
    outer_plan: PhysicalPlan | None = None,
) -> Iterator[dict[str, Any]]:
    """Execute the selected stable hash-compatible join strategy."""
    if outer_plan is not None:
        from fpstreams.engine.runtime.report import _record_direct_strategy

        _record_direct_strategy(
            outer_plan,
            "python_join",
            "Python record executor handles the join, including configured spill storage",
        )
    left = execute_relational(node.left, runtime)
    right = execute_relational(node.right, runtime)
    spec = node.spec
    logical = spec.logical
    left_field = _direct_field(spec.left_key)
    right_field = _direct_field(spec.right_key)
    if node.strategy is JoinStrategy.GRACE_HASH:
        primitive_keys = _adaptive_join_sources_are_typed(node)
        yield from spilled_join(
            left,
            right,
            left_key=spec.left_key,
            right_key=spec.right_key,
            how=logical.how,
            shared_names=set(spec.shared_names),
            suffix=logical.suffix,
            validate=logical.validate,
            partitions=logical.partitions or 2,
            tempdir=logical.tempdir,
            limits=logical.limits or SpillLimits(),
            as_record=_as_record,
            remember_columns=_remember_columns,
            join_targets=_join_targets,
            merge_records=_merge_join_records,
            runtime=runtime,
            validate_right_before_left=primitive_keys,
        )
    elif (arrow_rows := _try_retained_arrow_many_join(node, runtime, import_module)) is not None:
        from fpstreams.engine.runtime.report import _record_direct_strategy

        _record_direct_strategy(
            outer_plan,
            "arrow_direct",
            "retained Arrow primitive key-position index streams stable m:m matches",
        )
        yield from arrow_rows
    elif logical.how in {"inner", "left"} and (
        (left_validation_spill := _adaptive_left_validation_requires_spill(node, runtime))
        or _adaptive_regular_join_required(node, runtime)
    ):
        from fpstreams.engine.runtime.report import _record_direct_strategy

        _record_direct_strategy(
            outer_plan,
            "python_adaptive_join",
            "typed primitive join state transfers to partitioned execution when its "
            "working set exceeds QueryMemory",
        )
        if left_validation_spill:
            available = runtime.memory.available_bytes
            yield from spilled_join(
                left,
                right,
                left_key=spec.left_key,
                right_key=spec.right_key,
                how=logical.how,
                shared_names=set(spec.shared_names),
                suffix=logical.suffix,
                validate=logical.validate,
                partitions=32,
                tempdir=logical.tempdir,
                limits=SpillLimits(
                    max_partition_rows=max(1, min(100_000, available // 1024)),
                    max_partition_bytes=max(64 * 1024, available // 8),
                    max_matches_per_key=sys.maxsize,
                    max_output_rows=sys.maxsize,
                ),
                as_record=_as_record,
                remember_columns=_remember_columns,
                join_targets=_join_targets,
                merge_records=_merge_join_records,
                runtime=runtime,
                validate_right_before_left=True,
            )
        else:
            yield from _adaptive_inner_left_join(
                left,
                right,
                left_key=spec.left_key,
                right_key=spec.right_key,
                how=logical.how,
                shared_names=set(spec.shared_names),
                suffix=logical.suffix,
                validate=logical.validate,
                runtime=runtime,
                tempdir=logical.tempdir,
            )
    elif node.strategy is JoinStrategy.UNIQUE_RIGHT:
        yield from _unique_right_join(
            left,
            right,
            left_key=spec.left_key,
            right_key=spec.right_key,
            how=logical.how,
            shared_names=set(spec.shared_names),
            suffix=logical.suffix,
            validate=logical.validate,
            left_field=left_field,
            right_field=right_field,
        )
    elif logical.how in {"semi", "anti"}:
        if _adaptive_join_sources_are_typed(node):
            yield from _adaptive_semi_or_anti_join(
                left,
                right,
                left_key=spec.left_key,
                right_key=spec.right_key,
                how=logical.how,
                validate=logical.validate,
                runtime=runtime,
                tempdir=logical.tempdir,
            )
        else:
            yield from _semi_or_anti_join(
                left,
                right,
                left_key=spec.left_key,
                right_key=spec.right_key,
                how=logical.how,
                validate=logical.validate,
            )
    elif logical.how in {"right", "full"} and _adaptive_right_full_join_required(node, runtime):
        from fpstreams.engine.runtime.report import _record_direct_strategy

        _record_direct_strategy(
            outer_plan,
            "python_external_join",
            "typed right/full join inputs exceed the in-memory working-set estimate",
        )
        available = runtime.memory.available_bytes
        yield from spilled_join(
            left,
            right,
            left_key=spec.left_key,
            right_key=spec.right_key,
            how=logical.how,
            shared_names=set(spec.shared_names),
            suffix=logical.suffix,
            validate=logical.validate,
            partitions=32,
            tempdir=logical.tempdir,
            limits=SpillLimits(
                max_partition_rows=max(1, min(100_000, available // 1024)),
                max_partition_bytes=max(64 * 1024, available // 8),
                max_matches_per_key=sys.maxsize,
                max_output_rows=sys.maxsize,
            ),
            as_record=_as_record,
            remember_columns=_remember_columns,
            join_targets=_join_targets,
            merge_records=_merge_join_records,
            runtime=runtime,
            validate_right_before_left=True,
            allow_skew_blocks=True,
        )
    elif logical.how in {"inner", "left"}:
        yield from execute_left_join(
            left,
            right,
            left_key=spec.left_key,
            right_key=spec.right_key,
            how=logical.how,
            shared_names=set(spec.shared_names),
            suffix=logical.suffix,
            validate=logical.validate,
            left_field=left_field,
            right_field=right_field,
        )
    else:
        yield from execute_right_or_full_join(
            left,
            right,
            left_key=spec.left_key,
            right_key=spec.right_key,
            how=logical.how,
            shared_names=set(spec.shared_names),
            suffix=logical.suffix,
            validate=logical.validate,
        )


def _unique_right_join(  # noqa: C901 - keep guarded mapping snapshots inline in this hot loop
    left_source: Iterator[Any],
    right_source: Iterator[Any],
    *,
    left_key: Any,
    right_key: Any,
    how: str,
    shared_names: set[str],
    suffix: str,
    validate: str,
    left_field: str | None,
    right_field: str | None,
) -> Iterator[dict[str, Any]]:
    """Join against a one-record-per-key right index after enforcing that contract."""
    columns: list[str] = []
    seen_columns: set[str] = set()
    index: dict[Any, dict[str, Any]] = {}
    cached_mapping_type: type[Any] | None = None
    cached_mapping_mro: tuple[type[Any], ...] | None = None
    right_iterator = iter(right_source)
    with closing_iterators((right_iterator,)):
        for row in right_iterator:
            row_type = type(row)
            if row_type is dict:
                record = row.copy()
                direct_mapping = True
            elif row_type is MappingProxyType or (
                row_type is cached_mapping_type and row_type.__mro__ is cached_mapping_mro
            ):
                record = dict(row)
                direct_mapping = row_type is MappingProxyType or (
                    row_type.__mro__ is cached_mapping_mro
                )
            else:
                record = _as_record(row)
                mapping_mro = _direct_mapping_mro(row_type)
                if mapping_mro is not None:
                    cached_mapping_type = row_type
                    cached_mapping_mro = mapping_mro
                direct_mapping = mapping_mro is not None and row_type.__mro__ is mapping_mro
            key = (
                _select_direct_mapping_field(row, right_field)
                if right_field is not None and direct_mapping
                else right_key(row)
            )
            _remember_columns(record, columns, seen_columns)
            try:
                existing = dict_get(index, key, None)
            except TypeError:
                reraise_key_type_error(key, "join keys must be hashable")
            if existing is not None:
                raise ValueError(
                    f"join validate={validate!r} requires unique right keys; "
                    f"found duplicate {key!r}"
                )
            try:
                dict_set(index, key, record)
            except TypeError:
                reraise_key_type_error(key, "join keys must be hashable")

    seen_left: set[Any] | None = set() if validate == "1:1" else None
    target_cache = _JoinTargetCache()
    cached_mapping_type = None
    cached_mapping_mro = None
    left_iterator = iter(left_source)
    with closing_iterators((left_iterator,)):
        for row in left_iterator:
            row_type = type(row)
            if row_type is dict:
                left = row.copy()
                direct_mapping = True
            elif row_type is MappingProxyType or (
                row_type is cached_mapping_type and row_type.__mro__ is cached_mapping_mro
            ):
                left = dict(row)
                direct_mapping = row_type is MappingProxyType or (
                    row_type.__mro__ is cached_mapping_mro
                )
            else:
                left = _as_record(row)
                mapping_mro = _direct_mapping_mro(row_type)
                if mapping_mro is not None:
                    cached_mapping_type = row_type
                    cached_mapping_mro = mapping_mro
                direct_mapping = mapping_mro is not None and row_type.__mro__ is mapping_mro
            key = (
                _select_direct_mapping_field(row, left_field)
                if left_field is not None and direct_mapping
                else left_key(row)
            )
            if seen_left is not None:
                _check_unique_key(seen_left, key, validate=validate, side="left")
            try:
                right = dict_get(index, key, None)
            except TypeError:
                reraise_key_type_error(key, "join keys must be hashable")
            if right is None and how != "left":
                continue
            plan = (
                target_cache.target_plan(
                    left,
                    columns,
                    shared_names=shared_names,
                    suffix=suffix,
                )
                if target_cache.enabled
                else None
            )
            if plan is None:
                targets = _join_targets(left, columns, shared_names=shared_names, suffix=suffix)
                if right is not None:
                    yield _merge_join_snapshot(left, right, targets, shared_names)
                else:
                    for name, target in targets:
                        if name not in shared_names:
                            left[target] = None
                    yield left
            elif right is not None:
                yield _merge_join_plan_snapshot(left, right, plan, shared_names, suffix)
            else:
                yield _fill_unmatched_join_plan(left, plan, shared_names, suffix)


def _retained_arrow_join_table(pa: Any, descriptor: ArrowBatchSource) -> Any | None:
    """Normalize one retained Table or RecordBatch without opening its row adapter."""
    retained = descriptor.materialized_data
    if descriptor.kind == "table" and isinstance(retained, pa.Table):
        return retained
    if descriptor.kind == "record_batch" and isinstance(retained, pa.RecordBatch):
        try:
            return pa.Table.from_batches([retained], schema=descriptor.schema_hint)
        except _EXPECTED_ARROW_JOIN_ERRORS:
            return None
    return None


def _arrow_join_primitive_schema(pa: Any, schema: Any) -> bool:
    """Accept only fields whose Arrow conversion yields immutable Python primitives."""
    checks = tuple(
        predicate
        for name in (
            "is_null",
            "is_boolean",
            "is_integer",
            "is_floating",
            "is_string",
            "is_large_string",
            "is_binary",
            "is_large_binary",
            "is_fixed_size_binary",
        )
        if callable(predicate := getattr(pa.types, name, None))
    )
    return all(any(check(field.type) for check in checks) for field in schema)


def _arrow_join_key_type(pa: Any, key_type: Any) -> bool:
    """Recognize key scalars whose Arrow lookup equality matches Python equality."""
    types = pa.types
    return bool(
        types.is_boolean(key_type)
        or types.is_integer(key_type)
        or types.is_string(key_type)
        or types.is_large_string(key_type)
        or types.is_binary(key_type)
        or types.is_large_binary(key_type)
    )


def _retained_arrow_left_batches(retained: Any, descriptor: ArrowBatchSource) -> Iterator[Any]:
    """Yield the same left batch boundaries used by the canonical Arrow row adapter."""
    if descriptor.kind == "table":
        yield from retained.to_batches(max_chunksize=descriptor.batch_size)
        return
    for offset in range(0, retained.num_rows, descriptor.batch_size):
        yield retained.slice(offset, descriptor.batch_size)


def _arrow_unique_join_batch_rows(
    pa: Any,
    pc: Any,
    left_batch: Any,
    positions: Any,
    *,
    how: str,
    suffix: str,
    right_outputs: tuple[tuple[int, str, str], ...],
    right_payloads: tuple[list[Any], ...],
) -> list[dict[str, Any]]:
    """Join one original left batch and preserve its dictionary-key identity boundary."""
    left = pa.Table.from_batches([left_batch], schema=left_batch.schema)
    if how == "inner":
        matched = pc.is_valid(positions)
        left = left.filter(matched)
        positions = pc.filter(positions, matched)
    rows = left.to_pylist()
    if not right_outputs:
        return cast(list[dict[str, Any]], rows)

    right_positions = positions.to_pylist()
    for row, right_position in zip(rows, right_positions, strict=True):
        for (_field_index, name, target), payload in zip(
            right_outputs, right_payloads, strict=True
        ):
            # Canonical target caching intentionally defers only generated suffix
            # strings, minting one fresh key per output row.
            output_target = target if target is name else f"{name}{suffix}"
            row[output_target] = None if right_position is None else payload[right_position]
    return cast(list[dict[str, Any]], rows)


def _arrow_many_join_output(
    pa: Any,
    payload: Any,
    targets: tuple[tuple[str, str], ...],
    shared_names: set[str],
    left_rows: list[dict[str, Any]],
    left_positions: list[int],
    right_positions: list[int | None],
) -> list[dict[str, Any]]:
    right_rows = (
        payload.take(pa.array(right_positions, type=pa.int64())).to_pylist()
        if payload.num_columns
        else [{} for _ in right_positions]
    )
    return [
        _merge_join_records(left_rows[left_idx], right, targets, shared_names)
        for left_idx, right in zip(left_positions, right_rows, strict=True)
    ]


def _try_retained_arrow_many_join(
    root: JoinPhysicalNode,
    runtime: QueryRuntime,
    import_module: Callable[[str], Any],
) -> Iterator[dict[str, Any]] | None:
    """Stream a retained primitive Arrow m:m join in left/right encounter order."""
    logical = root.spec.logical
    if (
        logical.how not in {"inner", "left"}
        or logical.validate != "m:m"
        or not isinstance(root.left, SourcePhysicalNode)
        or not isinstance(root.right, SourcePhysicalNode)
        or not root.left.source.capabilities.reiterable
        or not root.right.source.capabilities.reiterable
    ):
        return None
    left_descriptor = root.left.source.native_data
    right_descriptor = root.right.source.native_data
    if not isinstance(left_descriptor, ArrowBatchSource) or not isinstance(
        right_descriptor, ArrowBatchSource
    ):
        return None
    if left_descriptor.kind not in {"table", "record_batch"} or right_descriptor.kind not in {
        "table",
        "record_batch",
    }:
        return None

    try:
        pa = import_module("pyarrow")
        pc = import_module("pyarrow.compute")
    except ImportError:
        return None
    left = _retained_arrow_join_table(pa, left_descriptor)
    right = _retained_arrow_join_table(pa, right_descriptor)
    if left is None or right is None:
        return None
    left_names = tuple(left.schema.names)
    right_names = tuple(right.schema.names)
    left_field = _direct_field(root.spec.left_key)
    right_field = _direct_field(root.spec.right_key)
    if (
        left_field is None
        or right_field is None
        or left_names.count(left_field) != 1
        or right_names.count(right_field) != 1
        or not _arrow_join_primitive_schema(pa, left.schema)
        or not _arrow_join_primitive_schema(pa, right.schema)
    ):
        return None
    left_key = left.column(left_names.index(left_field))
    right_key = right.column(right_names.index(right_field))
    if (
        left_key.type != right_key.type
        or not _arrow_join_key_type(pa, left_key.type)
        or left_key.null_count
        or right_key.null_count
    ):
        return None
    try:
        left.validate(full=True)
        right.validate(full=True)
    except _EXPECTED_ARROW_JOIN_ERRORS:
        return None

    shared_names = set(root.spec.shared_names)
    targets = _join_targets(
        left_names,
        right_names,
        shared_names=shared_names,
        suffix=logical.suffix,
    )
    right_outputs = tuple(
        (field_index, name, target)
        for field_index, (name, target) in enumerate(targets)
        if name not in shared_names
    )
    memory = runtime.memory
    memory.refresh()
    left_key_bytes = left_key.nbytes
    workspace = (
        left.nbytes
        + right.nbytes
        + left_key_bytes
        + (left.num_rows + right.num_rows) * 8
        + right.num_rows * 24
        + 4 * 1024
    )
    if not memory.reserve(workspace):
        return None
    memory.account(workspace, reclaimable=True)
    try:
        dictionary = pc.dictionary_encode(right_key.combine_chunks())
        right_codes = dictionary.indices.to_numpy(zero_copy_only=False)
        right_order = import_module("numpy").argsort(right_codes, kind="stable")
        counts = import_module("numpy").bincount(
            right_codes,
            minlength=len(dictionary.dictionary),
        )
        ends = counts.cumsum()
        starts = ends - counts
        left_codes = pc.index_in(left_key.combine_chunks(), value_set=dictionary.dictionary)
        right_payload = right.select([name for _idx, name, _target in right_outputs])
    except _EXPECTED_ARROW_JOIN_ERRORS:
        memory.release(workspace, reclaimable=True)
        memory.return_reservation(workspace)
        return None
    except BaseException:
        memory.release(workspace, reclaimable=True)
        memory.return_reservation(workspace)
        raise

    def joined_rows() -> Iterator[dict[str, Any]]:
        try:
            row_offset = 0
            for batch in _retained_arrow_left_batches(
                left_descriptor.materialized_data,
                left_descriptor,
            ):
                for offset in range(0, batch.num_rows, _ARROW_MANY_JOIN_BATCH_ROWS):
                    left_rows = batch.slice(offset, _ARROW_MANY_JOIN_BATCH_ROWS).to_pylist()
                    batch_codes = left_codes.slice(row_offset + offset, len(left_rows)).to_pylist()
                    left_positions: list[int] = []
                    right_positions: list[int | None] = []
                    for row_idx, code in enumerate(batch_codes):
                        if code is None:
                            if logical.how == "left":
                                left_positions.append(row_idx)
                                right_positions.append(None)
                                if len(left_positions) == _ARROW_MANY_JOIN_BATCH_ROWS:
                                    yield from _arrow_many_join_output(
                                        pa,
                                        right_payload,
                                        targets,
                                        shared_names,
                                        left_rows,
                                        left_positions,
                                        right_positions,
                                    )
                                    left_positions = []
                                    right_positions = []
                            continue
                        for right_idx in range(int(starts[code]), int(ends[code])):
                            left_positions.append(row_idx)
                            right_positions.append(int(right_order[right_idx]))
                            if len(left_positions) == _ARROW_MANY_JOIN_BATCH_ROWS:
                                yield from _arrow_many_join_output(
                                    pa,
                                    right_payload,
                                    targets,
                                    shared_names,
                                    left_rows,
                                    left_positions,
                                    right_positions,
                                )
                                left_positions = []
                                right_positions = []
                    if left_positions:
                        yield from _arrow_many_join_output(
                            pa,
                            right_payload,
                            targets,
                            shared_names,
                            left_rows,
                            left_positions,
                            right_positions,
                        )
                row_offset += batch.num_rows
        finally:
            memory.release(workspace, reclaimable=True)
            memory.return_reservation(workspace)

    return joined_rows()


def _try_retained_arrow_unique_join(
    plan: PhysicalPlan,
    import_module: Callable[[str], Any],
) -> list[dict[str, Any]] | None:
    """Materialize one guarded top-level retained Arrow m:1 join by column position."""
    root = plan.root
    if (
        plan.terminal.name != "list"
        or plan.engine != "auto"
        or plan.parallel is not None
        or not isinstance(root, JoinPhysicalNode)
        or root.arrow_unique is None
        or not isinstance(root.left, SourcePhysicalNode)
        or not isinstance(root.right, SourcePhysicalNode)
    ):
        return None
    left_descriptor = root.left.source.native_data
    right_descriptor = root.right.source.native_data
    if not isinstance(left_descriptor, ArrowBatchSource) or not isinstance(
        right_descriptor, ArrowBatchSource
    ):
        return None

    try:
        pa = import_module("pyarrow")
        pc = import_module("pyarrow.compute")
    except ImportError:
        return None
    left = _retained_arrow_join_table(pa, left_descriptor)
    right = _retained_arrow_join_table(pa, right_descriptor)
    if (
        left is None
        or right is None
        or right.num_rows == 0
        or left.num_rows + right.num_rows < _ARROW_UNIQUE_JOIN_MIN_ROWS
    ):
        return None

    marker = root.arrow_unique
    left_names = tuple(left.schema.names)
    right_names = tuple(right.schema.names)
    if (
        left_names.count(marker.left_field) != 1
        or right_names.count(marker.right_field) != 1
        or not _arrow_join_primitive_schema(pa, left.schema)
        or not _arrow_join_primitive_schema(pa, right.schema)
    ):
        return None
    left_key = left[marker.left_field]
    right_key = right[marker.right_field]
    if (
        left_key.type != right_key.type
        or not _arrow_join_key_type(pa, left_key.type)
        or left_key.null_count
        or right_key.null_count
    ):
        return None

    try:
        right.validate(full=True)
        distinct = pc.count_distinct(right_key, mode="all").as_py()
    except _EXPECTED_ARROW_JOIN_ERRORS:
        return None
    if distinct != right.num_rows:
        return None

    logical = root.spec.logical
    shared_names = set(root.spec.shared_names)
    right_field_indices = tuple(
        field_index for field_index, name in enumerate(right_names) if name not in shared_names
    )
    try:
        right_payloads = tuple(
            cast(list[Any], right.column(field_index).to_pylist())
            for field_index in right_field_indices
        )
    except _EXPECTED_ARROW_JOIN_ERRORS:
        return None
    try:
        left.validate(full=True)
    except _EXPECTED_ARROW_JOIN_ERRORS:
        return None
    try:
        targets = _join_targets(
            left_names,
            right_names,
            shared_names=shared_names,
            suffix=logical.suffix,
        )
        positions = pc.index_in(left_key, value_set=right_key)
    except (DuplicateKeyError, *_EXPECTED_ARROW_JOIN_ERRORS):
        return None
    right_outputs = tuple(
        (field_index, name, target)
        for field_index, (name, target) in enumerate(targets)
        if name not in shared_names
    )

    root.right.source.open_native(ArrowBatchSource)
    root.left.source.open_native(ArrowBatchSource)
    rows: list[dict[str, Any]] = []
    left_offset = 0
    try:
        for left_batch in _retained_arrow_left_batches(
            left_descriptor.materialized_data, left_descriptor
        ):
            batch_positions = positions.slice(left_offset, left_batch.num_rows)
            left_offset += left_batch.num_rows
            rows.extend(
                _arrow_unique_join_batch_rows(
                    pa,
                    pc,
                    left_batch,
                    batch_positions,
                    how=logical.how,
                    suffix=logical.suffix,
                    right_outputs=right_outputs,
                    right_payloads=right_payloads,
                )
            )
    except _EXPECTED_ARROW_JOIN_ERRORS:
        return None
    return rows
