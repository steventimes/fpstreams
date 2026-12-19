"""Compose source-safe async physical nodes under one query runtime."""

from __future__ import annotations

import inspect
from collections.abc import AsyncIterator, Awaitable
from typing import Any

from fpstreams.engine.execution.asynchronous.concurrent import (
    execute_async_map,
    execute_async_prefetch,
)
from fpstreams.engine.execution.asynchronous.merge import (
    execute_combine_latest,
    execute_merge,
    execute_merge_map,
    execute_switch_map,
)
from fpstreams.engine.execution.asynchronous.operators import apply_async_operation
from fpstreams.engine.execution.asynchronous.timers import execute_async_timer
from fpstreams.engine.physical.async_plan import (
    AsyncCombineLatestNode,
    AsyncMapNode,
    AsyncMergeMapNode,
    AsyncMergeNode,
    AsyncPhysicalPlan,
    AsyncPrefetchNode,
    AsyncSerialOperationNode,
    AsyncSerialStage,
    AsyncSwitchMapNode,
    AsyncTimerNode,
)
from fpstreams.engine.planning.async_utils import (
    close_async_iterators,
    closing_async_iterators,
)
from fpstreams.engine.planning.model.async_ import (
    AsyncOperation,
    _Concat,
    _Filter,
    _FilterMap,
    _MapAsync,
    _SyncAsyncIterator,
    _Tap,
)
from fpstreams.engine.runtime.ownership.iterators import _IteratorIdentities
from fpstreams.engine.runtime.ownership.query import QueryRuntime
from fpstreams.engine.runtime.ownership.resources import (
    ResourceRegistry,
    _add_cleanup_failure,
)


async def _execute_serial_stage(
    source: AsyncIterator[Any], operations: tuple[AsyncOperation, ...]
) -> AsyncIterator[Any]:
    """Fuse adjacent serial map, filter, filter_map, and tap operations in order."""
    async with closing_async_iterators((source,)):
        async for item in source:
            current = item
            emit = True
            for operation in operations:
                if isinstance(operation, _MapAsync):
                    mapped = operation.function(current)
                    if inspect.isawaitable(mapped):
                        mapped = await mapped
                    current = mapped
                    del mapped
                elif isinstance(operation, _Filter):
                    accepted = operation.predicate(current)
                    if inspect.isawaitable(accepted):
                        accepted = await accepted
                    try:
                        if not accepted:
                            emit = False
                            break
                    finally:
                        del accepted
                elif isinstance(operation, _FilterMap):
                    mapped = operation.function(current)
                    if inspect.isawaitable(mapped):
                        mapped = await mapped
                    current = mapped
                    del mapped
                    if current is None:
                        emit = False
                        break
                elif isinstance(operation, _Tap):
                    action_result = operation.action(current)
                    if inspect.isawaitable(action_result):
                        action_result = await action_result
                    del action_result
            if emit:
                yield current


async def _close_async_execution(
    iterator: AsyncIterator[Any] | None,
    runtime: QueryRuntime,
    active_error: BaseException | None,
) -> None:
    """Close the opened stage chain and runtime without masking an active failure."""
    # Explicit ``aclose()`` reaches async-generator finally blocks as
    # GeneratorExit. Cleanup failures must remain observable to the caller.
    if isinstance(active_error, GeneratorExit):
        active_error = None

    cleanup_error: BaseException | None = None
    if iterator is not None:
        try:
            # Every physical stage closes its direct upstream in turn. Closing
            # only the outermost iterator therefore walks the ownership chain
            # once; closing the root again would duplicate that walk.
            await close_async_iterators((iterator,), active_error=active_error)
        except BaseException as error:
            cleanup_error = error

    cleanup_primary = active_error if active_error is not None else cleanup_error
    try:
        # Runtime ownership is independent and must close even when the physical
        # iterator failed to open or its ``aclose`` has already failed.
        await runtime.aclose(cleanup_primary)
    except BaseException as error:
        if cleanup_primary is None:
            cleanup_error = error
        else:
            _add_cleanup_failure(cleanup_primary, [error])

    if active_error is None and cleanup_error is not None:
        raise cleanup_error


class _OwnedAsyncSourceIterator(AsyncIterator[Any]):
    """Keep the acquired root reachable when downstream generators never start."""

    __slots__ = ("_active", "_resources", "_source")

    def __init__(self, source: AsyncIterator[Any], resources: ResourceRegistry) -> None:
        self._source: AsyncIterator[Any] | None = source
        self._active: AsyncIterator[Any] | None = source
        self._resources = resources

    def __aiter__(self) -> _OwnedAsyncSourceIterator:
        if self._source is not None:
            self._active = aiter(self._source)
        return self

    def __anext__(self) -> Awaitable[Any]:
        source = self._active
        if source is None:
            raise StopAsyncIteration
        return anext(source)

    async def aclose(self) -> None:
        if self._source is None:
            return
        await self._resources.arelease(self, cleanup_boundary=False)
        await self._close_owned()

    async def _close_owned(self) -> None:
        source = self._source
        if source is None:
            return
        self._source = None
        self._active = None
        await close_async_iterators((source,))


async def _iterate_async_physical(
    plan: AsyncPhysicalPlan,
    query_runtime: QueryRuntime,
) -> AsyncIterator[Any]:
    """Open and execute a compiled plan after the first downstream pull."""
    iterator: AsyncIterator[Any] | None = None
    active_error: BaseException | None = None
    owned_cursors = _IteratorIdentities()
    try:
        iterator = plan.source.open()
        original = plan.source.one_shot_value()
        owned_value = (
            original
            if iterator is original
            or (
                isinstance(iterator, _SyncAsyncIterator)
                and iterator._iterator is original
            )
            else None
        )
        owned_source = _OwnedAsyncSourceIterator(iterator, query_runtime.resources)
        iterator = owned_source
        if any(
            isinstance(node, AsyncSerialOperationNode)
            and isinstance(node.operation, _Concat)
            for node in plan.nodes
        ):
            root = owned_source._source
            owned_cursors.add(
                root._iterator if isinstance(root, _SyncAsyncIterator) else root
            )
            del root
        await query_runtime.resources.aown(
            owned_source, lambda owned: owned._close_owned()
        )
        for node in plan.nodes:
            if isinstance(node, AsyncSerialStage):
                iterator = _execute_serial_stage(iterator, node.operations)
            elif isinstance(node, AsyncMapNode):
                iterator = execute_async_map(iterator, node, query_runtime)
            elif isinstance(node, AsyncMergeNode):
                iterator = execute_merge(iterator, node, query_runtime)
            elif isinstance(node, AsyncCombineLatestNode):
                iterator = execute_combine_latest(iterator, node, query_runtime)
            elif isinstance(node, AsyncMergeMapNode):
                iterator = execute_merge_map(iterator, node, query_runtime)
            elif isinstance(node, AsyncSwitchMapNode):
                iterator = execute_switch_map(iterator, node, query_runtime)
            elif isinstance(node, AsyncTimerNode):
                iterator = execute_async_timer(iterator, node, query_runtime)
            elif isinstance(node, AsyncPrefetchNode):
                iterator = execute_async_prefetch(iterator, node, query_runtime)
            elif isinstance(node, AsyncSerialOperationNode):
                iterator = apply_async_operation(
                    iterator,
                    node.operation,
                    owned_value=owned_value,
                    owned_cursors=owned_cursors,
                )
            else:
                raise TypeError(
                    f"unsupported async physical node: {type(node).__name__}"
                )
        async for item in iterator:
            yield item
    except BaseException as error:
        active_error = error
        raise
    finally:
        try:
            await _close_async_execution(iterator, query_runtime, active_error)
        finally:
            owned_cursors.clear()


class _RuntimeOwnedAsyncIterator:
    """Keep runtime cleanup reachable before the lazy executor has started."""

    __slots__ = ("_closed", "_inner", "_plan", "_runtime")

    def __init__(self, plan: AsyncPhysicalPlan, runtime: QueryRuntime) -> None:
        self._plan = plan
        self._runtime = runtime
        self._inner: AsyncIterator[Any] | None = None
        self._closed = False

    def __aiter__(self) -> _RuntimeOwnedAsyncIterator:
        return self

    def _open(self) -> AsyncIterator[Any]:
        if self._inner is None:
            self._inner = _iterate_async_physical(self._plan, self._runtime)
        return self._inner

    async def __anext__(self) -> Any:
        if self._closed:
            raise StopAsyncIteration
        try:
            return await anext(self._open())
        except BaseException:
            self._closed = True
            raise

    async def aclose(self) -> None:
        """Close an opened stage chain or just the still-unstarted runtime."""
        if self._closed:
            return
        self._closed = True
        await _close_async_execution(self._inner, self._runtime, None)


def execute_async_physical(
    plan: AsyncPhysicalPlan, runtime: QueryRuntime | None = None
) -> AsyncIterator[Any]:
    """Return a lazy async execution whose runtime can always be closed."""
    return _RuntimeOwnedAsyncIterator(plan, runtime or QueryRuntime())
