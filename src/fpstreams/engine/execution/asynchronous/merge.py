"""Shared-query-runtime physical executors for async multi-source nodes."""

from __future__ import annotations

import asyncio
import sys
from collections.abc import AsyncIterator, Iterable
from typing import Any

from fpstreams.core.streams.event_time import Watermark
from fpstreams.engine.physical.async_plan import (
    AsyncCombineLatestNode,
    AsyncMergeMapNode,
    AsyncMergeNode,
    AsyncSwitchMapNode,
)
from fpstreams.engine.planning.async_utils import (
    _MISSING,
    _pull,
    _resolve,
    close_async_iterators,
)
from fpstreams.engine.planning.model.async_ import _to_async_iterator
from fpstreams.engine.runtime.ownership.query import QueryRuntime
from fpstreams.engine.runtime.ownership.resources import run_async_cleanup
from fpstreams.engine.runtime.ownership.tasks import TaskRole, TaskScope
from fpstreams.errors import BufferLimitError

_VALUE_SLOT = 1024


def _reserve_value(runtime: QueryRuntime, amount: int) -> None:
    if not runtime.memory.reserve(amount):
        raise BufferLimitError(f"async merge requires an estimated {amount} bytes of query memory")
    runtime.memory.account(amount, reclaimable=True)


def _resize_value(runtime: QueryRuntime, reserved: int, value: Any) -> int:
    needed = max(_VALUE_SLOT, sys.getsizeof(value) + 512)
    delta = needed - reserved
    if delta > 0:
        _reserve_value(runtime, delta)
    elif delta < 0:
        runtime.memory.release(-delta, reclaimable=True)
        runtime.memory.return_reservation(-delta)
    return needed


def _release_value(runtime: QueryRuntime, amount: int) -> None:
    runtime.memory.release(amount, reclaimable=True)
    runtime.memory.return_reservation(amount)


async def execute_merge(
    source: AsyncIterator[Any], node: AsyncMergeNode, runtime: QueryRuntime
) -> AsyncIterator[Any]:
    """Interleave sources with exactly one query-owned pull task per live input."""
    scope = runtime.tasks.scope(f"merge:{node.logical_ids[0]}")
    active: dict[int, AsyncIterator[Any]] = {0: source}
    pending: dict[asyncio.Task[Any], int] = {}
    reservations: dict[asyncio.Task[Any], int] = {}
    watermarks: dict[int, int] = {}
    emitted_watermark: int | None = None
    completed = 0
    active_error: BaseException | None = None

    def schedule(position: int, iterator: AsyncIterator[Any]) -> None:
        _reserve_value(runtime, _VALUE_SLOT)
        try:
            task = scope.create_task(_pull(iterator), role=TaskRole.SOURCE)
        except BaseException:
            _release_value(runtime, _VALUE_SLOT)
            raise
        pending[task] = position
        reservations[task] = _VALUE_SLOT

    try:
        for position, additional in enumerate(node.operation.sources, start=1):
            active[position] = additional.open()
        for position, iterator in active.items():
            schedule(position, iterator)
        while pending:
            if completed and completed % 16 == 0:
                runtime.memory.refresh()
            done, _ = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
            ordered_done = sorted(done, key=pending.__getitem__)
            for task in ordered_done:
                failure = task.exception() if not task.cancelled() else asyncio.CancelledError()
                if failure is not None and not isinstance(failure, StopAsyncIteration):
                    pending.pop(task)
                    await scope.take_result(task)
            for task in ordered_done:
                position = pending.pop(task)
                iterator = active[position]
                try:
                    item = await scope.take_result(task)
                except StopAsyncIteration:
                    _release_value(runtime, reservations.pop(task))
                    active.pop(position)
                    watermarks.pop(position, None)
                    await close_async_iterators((iterator,))
                    if active and len(watermarks) == len(active):
                        next_timestamp = min(watermarks.values())
                        if emitted_watermark is None or next_timestamp > emitted_watermark:
                            emitted_watermark = next_timestamp
                            yield Watermark(next_timestamp)
                    continue
                amount = _resize_value(runtime, reservations[task], item)
                reservations[task] = amount
                completed += 1
                if isinstance(item, Watermark):
                    previous = watermarks.get(position)
                    if previous is not None and item.timestamp < previous:
                        raise ValueError("event-time watermarks must be monotonic per input")
                    watermarks[position] = item.timestamp
                    next_watermark: Watermark | None = None
                    if len(watermarks) == len(active):
                        candidate = min(watermarks.values())
                        if emitted_watermark is None or candidate > emitted_watermark:
                            emitted_watermark = candidate
                            next_watermark = Watermark(candidate)
                    try:
                        if next_watermark is not None:
                            yield next_watermark
                    finally:
                        del item
                        _release_value(runtime, reservations.pop(task))
                else:
                    try:
                        yield item
                    finally:
                        del item
                        _release_value(runtime, reservations.pop(task))
                if position in active:
                    schedule(position, iterator)
    except BaseException as error:
        active_error = error
        raise
    finally:
        try:
            await run_async_cleanup(
                (scope.aclose, lambda: close_async_iterators(tuple(active.values()))),
                active_error,
            )
        finally:
            for amount in tuple(reservations.values()):
                _release_value(runtime, amount)
            reservations.clear()


async def execute_combine_latest(
    source: AsyncIterator[Any], node: AsyncCombineLatestNode, runtime: QueryRuntime
) -> AsyncIterator[Any]:
    """Combine live sources while keeping their pulls under the query runtime.

    A completed source keeps its last value.  A source that completes before its
    first value makes a complete latest-value tuple impossible, so the remaining
    pulls are cancelled and the operator finishes immediately.
    """
    scope = runtime.tasks.scope(f"combine_latest:{node.logical_ids[0]}")
    active: dict[int, AsyncIterator[Any]] = {0: source}
    pending: dict[asyncio.Task[Any], int] = {}
    pull_reservations: dict[asyncio.Task[Any], int] = {}
    latest_reservations: dict[int, int] = {}
    latest: list[Any] = [_MISSING] * (len(node.operation.sources) + 1)
    watermarks: dict[int, int] = {}
    emitted_watermark: int | None = None
    ready = 0
    completed = 0
    active_error: BaseException | None = None

    def schedule(position: int, iterator: AsyncIterator[Any]) -> None:
        _reserve_value(runtime, _VALUE_SLOT)
        try:
            task = scope.create_task(_pull(iterator), role=TaskRole.SOURCE)
        except BaseException:
            _release_value(runtime, _VALUE_SLOT)
            raise
        pending[task] = position
        pull_reservations[task] = _VALUE_SLOT

    try:
        for position, additional in enumerate(node.operation.sources, start=1):
            active[position] = additional.open()
        for position, iterator in active.items():
            schedule(position, iterator)
        while pending:
            if completed and completed % 16 == 0:
                runtime.memory.refresh()
            done, _ = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
            ordered_done = sorted(done, key=pending.__getitem__)
            # An empty source makes future tuples impossible, but every pull that
            # completed in the same scheduler turn must be observed first. Otherwise
            # set iteration order can silently discard a concurrent source failure.
            for task in ordered_done:
                failure = task.exception() if not task.cancelled() else asyncio.CancelledError()
                if failure is not None and not isinstance(failure, StopAsyncIteration):
                    pending.pop(task)
                    await scope.take_result(task)

            impossible = False
            reschedule: list[tuple[int, AsyncIterator[Any]]] = []
            for task in ordered_done:
                position = pending.pop(task)
                iterator = active[position]
                try:
                    item = await scope.take_result(task)
                except StopAsyncIteration:
                    _release_value(runtime, pull_reservations.pop(task))
                    active.pop(position)
                    watermarks.pop(position, None)
                    await close_async_iterators((iterator,))
                    if latest[position] is _MISSING:
                        impossible = True
                    elif active and len(watermarks) == len(active):
                        candidate = min(watermarks.values())
                        if emitted_watermark is None or candidate > emitted_watermark:
                            emitted_watermark = candidate
                            _reserve_value(runtime, _VALUE_SLOT)
                            try:
                                yield Watermark(candidate)
                            finally:
                                _release_value(runtime, _VALUE_SLOT)
                    continue

                if isinstance(item, Watermark):
                    previous_watermark = watermarks.get(position)
                    if previous_watermark is not None and item.timestamp < previous_watermark:
                        raise ValueError("event-time watermarks must be monotonic per input")
                    watermarks[position] = item.timestamp
                    amount = pull_reservations.pop(task)
                    if len(watermarks) == len(active):
                        candidate = min(watermarks.values())
                        if emitted_watermark is None or candidate > emitted_watermark:
                            emitted_watermark = candidate
                            try:
                                yield Watermark(candidate)
                            finally:
                                del item
                                _release_value(runtime, amount)
                        else:
                            del item
                            _release_value(runtime, amount)
                    else:
                        del item
                        _release_value(runtime, amount)
                    reschedule.append((position, iterator))
                    continue

                previous = latest[position]
                was_missing = previous is _MISSING
                latest[position] = item
                if previous is not _MISSING:
                    del previous
                    _release_value(runtime, latest_reservations.pop(position))
                amount = _resize_value(runtime, pull_reservations[task], item)
                pull_reservations.pop(task)
                latest_reservations[position] = amount
                if was_missing:
                    ready += 1
                completed += 1
                if ready == len(latest):
                    output = tuple(latest)
                    output_bytes = max(128, sys.getsizeof(output))
                    _reserve_value(runtime, output_bytes)
                    try:
                        yield output
                    finally:
                        del output
                        _release_value(runtime, output_bytes)
                reschedule.append((position, iterator))
            if impossible:
                return
            for position, iterator in reschedule:
                schedule(position, iterator)
    except BaseException as error:
        active_error = error
        raise
    finally:
        try:
            await run_async_cleanup(
                (scope.aclose, lambda: close_async_iterators(tuple(active.values()))),
                active_error,
            )
        finally:
            for amount in tuple(pull_reservations.values()):
                _release_value(runtime, amount)
            for amount in tuple(latest_reservations.values()):
                _release_value(runtime, amount)
            pull_reservations.clear()
            latest_reservations.clear()


async def _open_inner(operation: Any, item: Any, runtime: QueryRuntime) -> AsyncIterator[Any]:
    """Call a mapper once, normalize its result, and register its inner immediately."""
    mapped = await _resolve(operation.function(item))
    inner = _to_async_iterator(mapped)
    candidate = getattr(inner, "aclose", None)
    close = candidate if callable(candidate) else None

    async def close_inner(_inner: AsyncIterator[Any]) -> None:
        if close is not None:
            await _resolve(close())

    return await runtime.resources.aown(inner, close_inner)


async def _release_inners(
    runtime: QueryRuntime,
    inners: Iterable[AsyncIterator[Any]],
    *,
    active_error: BaseException | None = None,
) -> None:
    """Retire registered inners without letting one close failure skip later owners."""
    first_cleanup_error: BaseException | None = None
    for inner in inners:
        cleanup_primary = active_error if active_error is not None else first_cleanup_error
        try:
            await runtime.resources.arelease(
                inner,
                cleanup_primary,
            )
        except BaseException as error:
            first_cleanup_error = error
    if first_cleanup_error is not None:
        raise first_cleanup_error


async def _close_inner_operator_ownership(
    runtime: QueryRuntime,
    sources: Iterable[AsyncIterator[Any]],
    inners: Iterable[AsyncIterator[Any]],
    *,
    active_error: BaseException | None,
) -> None:
    """Close ordinary sources and registered inners under one error boundary."""
    first_cleanup_error: BaseException | None = None
    try:
        await close_async_iterators(sources, active_error=active_error)
    except BaseException as error:
        first_cleanup_error = error
    cleanup_primary = active_error if active_error is not None else first_cleanup_error
    try:
        await _release_inners(
            runtime,
            inners,
            active_error=cleanup_primary,
        )
    except BaseException as error:
        first_cleanup_error = error
    if first_cleanup_error is not None:
        raise first_cleanup_error


async def execute_merge_map(
    source: AsyncIterator[Any], node: AsyncMergeMapNode, runtime: QueryRuntime
) -> AsyncIterator[Any]:
    """Merge mapped inners with the public concurrency limit as one shared budget."""
    scope = runtime.tasks.scope(f"merge_map:{node.logical_ids[0]}")
    outer_pull: asyncio.Task[Any] | None = None
    outer_done = False
    mappings: dict[asyncio.Task[AsyncIterator[Any]], int] = {}
    mapping_reservations: dict[asyncio.Task[AsyncIterator[Any]], int] = {}
    inners: dict[int, AsyncIterator[Any]] = {}
    inner_reservations: dict[int, int] = {}
    inner_pulls: dict[asyncio.Task[Any], int] = {}
    pull_reservations: dict[asyncio.Task[Any], int] = {}
    next_mapping_id = 0
    next_inner_id = 0
    emitted = 0
    outer_reservation = 0
    active_error: BaseException | None = None

    def schedule_inner(position: int, nested: AsyncIterator[Any]) -> None:
        _reserve_value(runtime, _VALUE_SLOT)
        try:
            task = scope.create_task(_pull(nested), role=TaskRole.SOURCE)
        except BaseException:
            _release_value(runtime, _VALUE_SLOT)
            raise
        inner_pulls[task] = position
        pull_reservations[task] = _VALUE_SLOT

    try:
        while True:
            if emitted and emitted % 16 == 0:
                runtime.memory.refresh()
            occupied = len(mappings) + len(inners)
            if outer_pull is None and not outer_done and occupied < node.operation.concurrency:
                _reserve_value(runtime, _VALUE_SLOT)
                outer_reservation = _VALUE_SLOT
                try:
                    outer_pull = scope.create_task(_pull(source), role=TaskRole.SOURCE)
                except BaseException:
                    _release_value(runtime, outer_reservation)
                    outer_reservation = 0
                    raise

            waiting: set[asyncio.Task[Any]] = set(mappings)
            waiting.update(inner_pulls)
            if outer_pull is not None:
                waiting.add(outer_pull)
            if not waiting:
                return

            done, _ = await asyncio.wait(waiting, return_when=asyncio.FIRST_COMPLETED)
            ordered_done = sorted(
                done,
                key=lambda task: (
                    (0, 0)
                    if task is outer_pull
                    else ((1, mappings[task]) if task in mappings else (2, inner_pulls[task]))
                ),
            )
            for task in ordered_done:
                failure = task.exception() if not task.cancelled() else asyncio.CancelledError()
                stop_is_end = task is outer_pull or task in inner_pulls
                if failure is not None and (
                    not stop_is_end or not isinstance(failure, StopAsyncIteration)
                ):
                    await scope.take_result(task)

            for task in ordered_done:
                if task is outer_pull:
                    outer_pull = None
                    try:
                        outer_item = await scope.take_result(task)
                    except StopAsyncIteration:
                        _release_value(runtime, outer_reservation)
                        outer_reservation = 0
                        outer_done = True
                    else:
                        amount = _resize_value(runtime, outer_reservation, outer_item)
                        try:
                            mapping = scope.create_task(
                                _open_inner(node.operation, outer_item, runtime),
                                role=TaskRole.USER_CALL,
                            )
                        except BaseException:
                            _release_value(runtime, amount)
                            outer_reservation = 0
                            raise
                        outer_reservation = 0
                        mappings[mapping] = next_mapping_id
                        mapping_reservations[mapping] = amount
                        next_mapping_id += 1
                    continue

                if task in mappings:
                    mapping = task
                    mappings.pop(mapping)
                    nested = await scope.take_result(mapping)
                    amount = _resize_value(runtime, mapping_reservations[mapping], nested)
                    mapping_reservations.pop(mapping)
                    position = next_inner_id
                    next_inner_id += 1
                    inners[position] = nested
                    inner_reservations[position] = amount
                    schedule_inner(position, nested)
                    continue

                position = inner_pulls.pop(task)
                nested = inners[position]
                try:
                    item = await scope.take_result(task)
                except StopAsyncIteration:
                    inners.pop(position)
                    await _release_inners(runtime, (nested,))
                    del nested
                    _release_value(runtime, inner_reservations.pop(position))
                    _release_value(runtime, pull_reservations.pop(task))
                    continue
                amount = _resize_value(runtime, pull_reservations[task], item)
                pull_reservations[task] = amount
                try:
                    yield item
                finally:
                    del item
                    _release_value(runtime, pull_reservations.pop(task))
                emitted += 1
                schedule_inner(position, nested)
    except BaseException as error:
        active_error = error
        raise
    finally:
        try:
            await run_async_cleanup(
                (
                    scope.aclose,
                    lambda: _close_inner_operator_ownership(
                        runtime,
                        (source,),
                        tuple(inners.values()),
                        active_error=None,
                    ),
                ),
                active_error,
            )
        finally:
            if outer_reservation:
                _release_value(runtime, outer_reservation)
            for amount in tuple(mapping_reservations.values()):
                _release_value(runtime, amount)
            for amount in tuple(inner_reservations.values()):
                _release_value(runtime, amount)
            for amount in tuple(pull_reservations.values()):
                _release_value(runtime, amount)
            mapping_reservations.clear()
            inner_reservations.clear()
            pull_reservations.clear()


async def _discard_mapping(
    scope: TaskScope, task: asyncio.Task[AsyncIterator[Any]]
) -> AsyncIterator[Any] | None:
    """Cancel or drain a superseded mapper and recover a successfully opened inner.

    A mapper may catch the cancellation and still return an iterator. That
    inner is already registered with the query runtime, so recover it here
    for immediate release instead of stranding it until the whole query
    ends. A mapper that ends cancelled or failed opened nothing to release;
    its failure is superseded and intentionally not re-raised.
    """
    if not task.done():
        await scope.cancel(task)
        if not task.done() or task.cancelled():
            return None
        failure = task.exception()
        if failure is None:
            return task.result()
        if not isinstance(failure, Exception):
            raise failure
        return None
    try:
        return await scope.take_result(task)
    except (asyncio.CancelledError, Exception):
        return None


async def execute_switch_map(  # noqa: C901
    source: AsyncIterator[Any], node: AsyncSwitchMapNode, runtime: QueryRuntime
) -> AsyncIterator[Any]:
    """Keep the latest-only cancellation state machine under one query-owned task scope."""
    scope = runtime.tasks.scope(f"switch_map:{node.logical_ids[0]}")
    outer_pull: asyncio.Task[Any] | None = None
    mapping: asyncio.Task[AsyncIterator[Any]] | None = None
    inner: AsyncIterator[Any] | None = None
    inner_pull: asyncio.Task[Any] | None = None
    active_error: BaseException | None = None
    try:
        outer_pull = scope.create_task(_pull(source), role=TaskRole.SOURCE)
        while True:
            waiting = {task for task in (outer_pull, mapping, inner_pull) if task is not None}
            if not waiting:
                return
            done, _ = await asyncio.wait(waiting, return_when=asyncio.FIRST_COMPLETED)

            if outer_pull is not None and outer_pull in done:
                completed_outer = outer_pull
                outer_pull = None
                try:
                    outer_item = await scope.take_result(completed_outer)
                except StopAsyncIteration:
                    pass
                else:
                    outer_pull = scope.create_task(_pull(source), role=TaskRole.SOURCE)
                    stale: list[AsyncIterator[Any]] = []
                    if mapping is not None:
                        stale_mapping = mapping
                        mapping = None
                        mapped_inner = await _discard_mapping(scope, stale_mapping)
                        if mapped_inner is not None:
                            stale.append(mapped_inner)
                    if inner_pull is not None:
                        await scope.cancel(inner_pull)
                        inner_pull = None
                    if inner is not None:
                        stale.append(inner)
                        inner = None
                    await _release_inners(runtime, stale)
                    mapping = scope.create_task(
                        _open_inner(node.operation, outer_item, runtime),
                        role=TaskRole.USER_CALL,
                    )
                    continue

            if mapping is not None and mapping in done:
                completed_mapping = mapping
                mapping = None
                inner = await scope.take_result(completed_mapping)
                inner_pull = scope.create_task(_pull(inner), role=TaskRole.SOURCE)

            if inner_pull is not None and inner_pull in done:
                completed_inner_pull = inner_pull
                inner_pull = None
                try:
                    item = await scope.take_result(completed_inner_pull)
                except StopAsyncIteration:
                    if inner is not None:
                        await _release_inners(runtime, (inner,))
                        inner = None
                else:
                    yield item
                    if inner is not None:
                        inner_pull = scope.create_task(_pull(inner), role=TaskRole.SOURCE)
    except BaseException as error:
        active_error = error
        raise
    finally:
        active_inners = () if inner is None else (inner,)
        await run_async_cleanup(
            (
                scope.aclose,
                lambda: _close_inner_operator_ownership(
                    runtime,
                    (source,),
                    active_inners,
                    active_error=None,
                ),
            ),
            active_error,
        )
