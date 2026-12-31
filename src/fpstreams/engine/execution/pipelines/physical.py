"""Execute compiled synchronous physical plans without plan reconstruction."""

from __future__ import annotations

import sys
from collections.abc import Callable, Generator, Iterator
from importlib import import_module
from types import FunctionType
from typing import Any, Literal, TypeVar, cast

from fpstreams.core.expressions.lowering import ExpressionSource
from fpstreams.engine.execution import execute
from fpstreams.engine.execution.pairs.dictionary import (
    PairDictConsumer,
    consume_filter_to_dict,
    consume_map_to_dict,
    consume_side_filter_to_dict,
    is_canonical_pair_dict_consumer,
)
from fpstreams.engine.execution.pipelines.sync import (
    _NonClosingIterator,
    execute_operations,
    open_operations,
)
from fpstreams.engine.execution.pipelines.sync_ops import adaptive_unique_values
from fpstreams.engine.physical.plan import (
    CompiledExpressionPhysicalNode,
    PhysicalNode,
    PhysicalPlan,
    RowPhysicalNode,
    SortPhysicalNode,
)
from fpstreams.engine.planning.backends.arrow import (
    RowStageDescriptor,
    _register_row_stage,
)
from fpstreams.engine.planning.model.logical import Pipeline
from fpstreams.engine.planning.model.sync import FilterOp, MapOp, Operation, UniqueOp
from fpstreams.engine.planning.row_fields import source_row_fields, track_row_fields
from fpstreams.engine.runtime.memory import query_memory_scope
from fpstreams.engine.runtime.ownership.iterators import closing_iterators
from fpstreams.engine.runtime.ownership.query import QueryRuntime

R = TypeVar("R")


class PhysicalExecutionError(RuntimeError):
    """Raised when a physical node has no safe canonical executor."""


_RUNTIME_READY = object()


def _iterate_runtime_values(
    values: Callable[[], Iterator[Any]],
    runtime: QueryRuntime,
) -> Generator[Any, None, None]:
    """Enter runtime ownership before opening values and preserve the primary error."""
    active_error: BaseException | None = None
    try:
        # The factory consumes this private handshake immediately.  It activates the
        # generator's cleanup scope without calling ``values`` or pulling the source.
        yield _RUNTIME_READY
        with query_memory_scope(runtime.memory):
            iterator = values()
            with closing_iterators((iterator,)):
                for index, value in enumerate(iterator):
                    if index and index % 4_096 == 0:
                        runtime.memory.refresh()
                    yield value
    except BaseException as error:
        active_error = error
        runtime.close(None if isinstance(error, GeneratorExit) else error)
        raise
    finally:
        if active_error is None:
            runtime.close()


def _close_runtime_with_values(
    values: Callable[[], Iterator[Any]],
    runtime: QueryRuntime,
) -> Iterator[Any]:
    """Activate cleanup ownership without opening or pulling the physical value source."""
    iterator = _iterate_runtime_values(values, runtime)
    ready = next(iterator)
    if ready is not _RUNTIME_READY:  # pragma: no cover - closed internal invariant
        raise RuntimeError("runtime iterator failed to enter its cleanup scope")
    return iterator


def operations_from_physical_nodes(
    nodes: tuple[PhysicalNode, ...],
) -> tuple[Operation, ...]:
    """Materialize row-operation payloads from compiled physical stages."""
    operations: list[Operation] = []
    for node in nodes:
        if isinstance(node, RowPhysicalNode):
            operations.append(node.operation)
        elif isinstance(node, CompiledExpressionPhysicalNode):
            evaluator = node.program.evaluator()
            if isinstance(node.operation, MapOp):
                operations.append(MapOp(evaluator, node.operation.name))
            elif isinstance(node.operation, FilterOp):
                predicate = (
                    _register_row_stage(
                        evaluator,
                        RowStageDescriptor("where", predicate=node.expression.root),
                    )
                    if node.expression.source is ExpressionSource.ROW
                    and type(evaluator) is FunctionType
                    else evaluator
                )
                operations.append(FilterOp(predicate, node.operation.negate, node.operation.name))
            else:
                raise PhysicalExecutionError(
                    f"unsupported compiled operation {type(node.operation).__name__}"
                )
        elif isinstance(node, SortPhysicalNode):
            operations.append(node.operation)
        else:
            raise PhysicalExecutionError(f"unknown physical node {type(node).__name__}")
    return tuple(operations)


def _is_direct_streaming_python_plan(plan: PhysicalPlan) -> bool:
    """Return whether a compiled iteration plan can be consumed in the caller's stack."""
    payload = plan.backend_payload
    return (
        plan.terminal.name == "iterate"
        and plan.root is None
        and plan.engine == "python"
        and plan.decision.selected_engine == "python"
        and payload is not None
        and payload.arrow_prefix is None
        and payload.native_decision is not None
        and payload.native_decision.engine == "python"
        and all(
            type(node) is RowPhysicalNode and node.engine == "python-row" for node in plan.nodes
        )
    )


def _adaptive_unique_required(
    plan: PhysicalPlan, runtime: QueryRuntime
) -> tuple[int, Callable[[Any], Any] | None] | None:
    """Find one typed unique stage whose membership may exceed the runtime budget."""
    operations = operations_from_physical_nodes(plan.nodes)
    from fpstreams.core.expressions.selectors import _direct_field
    from fpstreams.data.tabular.adapters.numpy import NumpyRowSource
    from fpstreams.engine.planning.backends.arrow.source import ArrowBatchSource

    source_info = plan.source.native_data
    for index, operation in enumerate(operations):
        if type(operation) is not UniqueOp:
            continue
        source = plan.source.retained_sequence()
        if index == 0 and operation.key is None and source is not None:
            if type(source) is not range and not all(
                type(item) in (bool, int, str, bytes, type(None)) for item in source
            ):
                continue
            runtime.memory.refresh()
            if type(source) is range:
                size = plan.source.current_exact_size()
                if size is None:
                    continue
                estimate = size * 192
            else:
                estimate = sum(128 + sys.getsizeof(item) for item in source)
            if estimate > runtime.memory.available_bytes:
                return index, None
            continue

        fields = source_row_fields(source_info)
        if fields is None or operation.key is None:
            continue
        fields = track_row_fields(fields, operations[:index])
        key_field = _direct_field(operation.key)
        if fields is None or key_field is None or key_field not in fields:
            continue
        schema = source_info.resolve_schema() if isinstance(source_info, ArrowBatchSource) else None
        if schema is not None:
            types = import_module("pyarrow").types
            key_type = schema.field(fields[key_field]).type
            if types.is_dictionary(key_type):
                key_type = key_type.value_type
            supported = (
                types.is_null(key_type)
                or types.is_boolean(key_type)
                or types.is_integer(key_type)
                or types.is_string(key_type)
                or types.is_large_string(key_type)
                or types.is_binary(key_type)
                or types.is_large_binary(key_type)
            )
            row_count = plan.source.current_exact_size()
            source_bytes = (
                source_info.materialized_data.nbytes
                if source_info.materialized_data is not None
                else 0
            )
        elif type(source_info) is NumpyRowSource:
            supported = source_info.array.dtype.kind in "biu"
            row_count = len(source_info)
            source_bytes = source_info.array.nbytes
        else:
            continue
        if not supported:
            continue
        runtime.memory.refresh()
        working_set = None if row_count is None else row_count * 192 + source_bytes
        if working_set is None or working_set > runtime.memory.available_bytes:
            return index, operation.key
    return None


def consume_physical(  # noqa: C901 - terminal fast paths share one ownership stack
    plan: PhysicalPlan,
    consumer: Callable[[Iterator[Any]], R],
    pipeline: Pipeline | None = None,
) -> R:
    """Consume a physical plan while keeping sink and iterator cleanup in one stack."""
    pair_consumer = consumer if type(consumer) is PairDictConsumer else None
    if pair_consumer is not None and pipeline is not None and plan.root is None:
        from fpstreams.engine.execution.pairs.dictionary import (
            try_consume_unique_to_dict,
            try_consume_value_filter_to_dict,
        )
        from fpstreams.engine.execution.pairs.row_filter import (
            try_consume_row_filter_to_dict,
        )

        operations = operations_from_physical_nodes(plan.nodes)
        handled, result = try_consume_unique_to_dict(
            plan,
            pipeline,
            operations,
            pair_consumer,
        )
        if handled:
            return cast(R, result)
        handled, result = try_consume_row_filter_to_dict(
            plan,
            pipeline,
            operations,
            pair_consumer,
        )
        if handled:
            return cast(R, result)
        handled, result = try_consume_value_filter_to_dict(
            plan,
            pipeline,
            operations,
            pair_consumer,
        )
        if handled:
            return cast(R, result)
    if _is_direct_streaming_python_plan(plan):
        runtime = QueryRuntime(plan.limits)
        active_error: BaseException | None = None
        try:
            operations = operations_from_physical_nodes(plan.nodes)
            from fpstreams.engine.execution.pairs.dictionary import (
                prepare_value_map_to_dict,
            )

            value_map_snapshot = prepare_value_map_to_dict(
                plan,
                pipeline,
                operations,
                pair_consumer,
            )
            try:
                source_iterator = plan.source.open()
            except StopIteration as error:
                raise RuntimeError("generator raised StopIteration") from error
            pair_filter = None
            pair_map = None
            if (
                pair_consumer is not None
                and operations
                and is_canonical_pair_dict_consumer(pair_consumer)
            ):
                from fpstreams.engine.planning.backends.pairs import (
                    PairFilterDescriptor,
                    PairMapDescriptor,
                )

                tail = operations[-1]
                if (
                    type(tail) is MapOp
                    and type(tail.function) is PairMapDescriptor
                    and (
                        tail.function.side in {"key", "value"}
                        or (
                            tail.function.side == "pair"
                            and pair_consumer.policy in {"first", "last"}
                        )
                    )
                ):
                    pair_map = tail.function
                elif (
                    type(tail) is FilterOp
                    and type(tail.predicate) is PairFilterDescriptor
                    and (
                        tail.predicate.target in {"pair", "row"}
                        or (
                            tail.predicate.target in {"key", "value"}
                            and pair_consumer.policy in {"first", "last"}
                        )
                    )
                    and tail.negate is False
                ):
                    pair_filter = tail.predicate
            prefix = (
                operations[:-1] if pair_map is not None or pair_filter is not None else operations
            )
            with (
                query_memory_scope(runtime.memory),
                open_operations(source_iterator, prefix, runtime=runtime) as iterator,
            ):
                if pair_map is not None and pair_consumer is not None:
                    from fpstreams.engine.execution.pairs.dictionary import (
                        try_consume_value_map_to_dict_opened,
                    )

                    handled, mapped = try_consume_value_map_to_dict_opened(
                        iterator,
                        value_map_snapshot,
                    )
                    if handled:
                        return cast(R, mapped)
                    return cast(
                        R,
                        consume_map_to_dict(iterator, pair_map, pair_consumer.policy),
                    )
                if pair_filter is not None and pair_consumer is not None:
                    if pair_filter.target == "row":
                        from fpstreams.engine.execution.pairs.row_filter import (
                            consume_row_filter_to_dict,
                        )

                        return cast(
                            R,
                            consume_row_filter_to_dict(
                                iterator,
                                pair_filter,
                                pair_consumer.policy,
                            ),
                        )
                    return cast(
                        R,
                        (
                            consume_filter_to_dict(
                                iterator,
                                pair_filter,
                                pair_consumer.policy,
                            )
                            if pair_filter.target == "pair"
                            else consume_side_filter_to_dict(
                                iterator,
                                pair_filter,
                                cast(Literal["first", "last"], pair_consumer.policy),
                            )
                        ),
                    )
                return consumer(_NonClosingIterator(iterator))
        except BaseException as error:
            active_error = error
            runtime.close(None if isinstance(error, GeneratorExit) else error)
            raise
        finally:
            if active_error is None:
                runtime.close()

    runtime = QueryRuntime(plan.limits)
    iterator = execute_physical(plan, runtime)
    with closing_iterators((iterator,)), query_memory_scope(runtime.memory):
        return consumer(_NonClosingIterator(iterator))


def execute_physical(plan: PhysicalPlan, runtime: QueryRuntime | None = None) -> Iterator[Any]:
    """Execute one already-selected physical plan and close its query runtime."""
    active_runtime = runtime or QueryRuntime(plan.limits)
    relation_values: Callable[[], Iterator[Any]] | None = None
    operations: tuple[Operation, ...] = ()
    try:
        payload = plan.backend_payload
        if plan.root is not None:
            from fpstreams.engine.execution.relational import execute_relational

            def open_relation_values() -> Iterator[Any]:
                """Open the selected relational executor under runtime ownership."""
                return execute_relational(cast(Any, plan.root), active_runtime, plan)

            relation_values = open_relation_values
        else:
            operations = operations_from_physical_nodes(plan.nodes)
    except BaseException as error:
        active_runtime.close(error)
        raise
    if relation_values is not None:
        return _close_runtime_with_values(relation_values, active_runtime)

    def values() -> Iterator[Any]:
        """Execute the selected linear backend."""
        adaptive_unique = _adaptive_unique_required(plan, active_runtime)
        if adaptive_unique is not None:
            unique_index, unique_key = adaptive_unique
            source = execute_operations(
                plan.source.open(),
                operations[:unique_index],
                runtime=active_runtime,
            )
            unique = adaptive_unique_values(
                source,
                active_runtime,
                key=unique_key,
            )
            yield from execute_operations(
                unique,
                operations[unique_index + 1 :],
                runtime=active_runtime,
            )
        elif payload is None or (
            payload.native_decision is not None
            and payload.native_decision.engine == "python"
            and payload.arrow_prefix is None
        ):
            yield from execute_operations(
                plan.source.open(),
                operations,
                runtime=active_runtime,
            )
        else:
            yield from execute(
                Pipeline(plan.source, operations, plan.engine, plan.parallel),
                decision=payload.native_decision,
                arrow_prefix=payload.arrow_prefix,
                runtime=active_runtime,
            )

    return _close_runtime_with_values(values, active_runtime)
