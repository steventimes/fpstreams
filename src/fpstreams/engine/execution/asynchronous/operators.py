"""Sequential async transformations with explicit upstream ownership.

Each generator closes the source iterator in an explicit ownership scope, so exhaustion,
failure, cancellation, and early downstream close all propagate cleanup upstream.
Operators that open nested sources also close those iterators at their local scope.
"""

from __future__ import annotations

import operator
import sys
from collections import deque
from collections.abc import AsyncIterable, AsyncIterator, Callable
from typing import Any, cast

from fpstreams.core.collecting._collector_base import Collector, _never_done
from fpstreams.core.collecting.program import compile_collectors
from fpstreams.core.streams.event_time import Watermark
from fpstreams.engine.execution.window_reduce import WindowReducer
from fpstreams.engine.planning.async_utils import (
    _resolve,
    close_async_iterators as close_async_iterators,
    closing_async_iterators,
)
from fpstreams.engine.planning.model.async_ import (
    AsyncOperation,
    _Append,
    _BatchBySize,
    _Chunk,
    _Collapse,
    _Concat,
    _Cross,
    _Drop,
    _DropWhile,
    _Enumerate,
    _EventTimeAggregate,
    _Filter,
    _FilterMap,
    _FlatMap,
    _Fold,
    _GroupRuns,
    _Intersperse,
    _MapFirst,
    _MapLast,
    _Pairwise,
    _Prepend,
    _Scan,
    _ScanRight,
    _SyncAsyncIterator,
    _Take,
    _TakeWhile,
    _TakeWhileInclusive,
    _Tap,
    _Unique,
    _Window,
    _WindowReduce,
    _Zip,
    _ZipLongest,
)
from fpstreams.engine.runtime._distinct import DistinctKey, HashFailure
from fpstreams.engine.runtime.ownership.iterators import (
    _IteratorIdentities,
    closing_iterators,
)
from fpstreams.engine.runtime.ownership.query import QueryRuntime
from fpstreams.errors import BufferLimitError


async def _filter(source: AsyncIterator[Any], operation: _Filter) -> AsyncIterator[Any]:
    """Yield items whose possibly awaitable predicate resolves truthy."""
    async with closing_async_iterators((source,)):
        async for item in source:
            if isinstance(item, Watermark):
                yield item
                continue
            if await _resolve(operation.predicate(item)):
                yield item


async def _tap(source: AsyncIterator[Any], operation: _Tap) -> AsyncIterator[Any]:
    """Resolve the side-effect action before yielding each original item unchanged."""
    async with closing_async_iterators((source,)):
        async for item in source:
            if isinstance(item, Watermark):
                yield item
                continue
            await _resolve(operation.action(item))
            yield item


async def _filter_map(source: AsyncIterator[Any], operation: _FilterMap) -> AsyncIterator[Any]:
    """Map and await one item at a time, retaining every result except ``None``."""
    async with closing_async_iterators((source,)):
        async for item in source:
            if isinstance(item, Watermark):
                yield item
                continue
            result = await _resolve(operation.function(item))
            if result is not None:
                yield result


async def _flat_map(source: AsyncIterator[Any], operation: _FlatMap) -> AsyncIterator[Any]:
    """Flatten each possibly awaitable mapped iterable in source order.

    Async nested iterators are awaited and closed with async cleanup; synchronous
    nested iterators are iterated directly and closed when they support close.
    """
    async with closing_async_iterators((source,)):
        async for item in source:
            if isinstance(item, Watermark):
                yield item
                continue
            nested = await _resolve(operation.function(item))
            if isinstance(nested, AsyncIterable):
                nested_iterator = nested.__aiter__()
                async with closing_async_iterators((nested_iterator,)):
                    async for nested_item in nested_iterator:
                        yield nested_item
            else:
                nested_iterator = iter(nested)
                with closing_iterators((nested_iterator,)):
                    yield_from = nested_iterator
                    for nested_item in yield_from:
                        yield nested_item


async def _take(source: AsyncIterator[Any], operation: _Take) -> AsyncIterator[Any]:
    """Yield at most count items, consuming nothing when count is zero."""
    async with closing_async_iterators((source,)):
        if operation.count == 0:
            return
        seen = 0
        async for item in source:
            if isinstance(item, Watermark):
                yield item
                continue
            yield item
            seen += 1
            if seen >= operation.count:
                break


async def _drop(source: AsyncIterator[Any], operation: _Drop) -> AsyncIterator[Any]:
    """Consume the first count items, then yield the remainder unchanged."""
    async with closing_async_iterators((source,)):
        seen = 0
        async for item in source:
            if isinstance(item, Watermark):
                yield item
                continue
            if seen < operation.count:
                seen += 1
                continue
            yield item


async def _take_while(source: AsyncIterator[Any], operation: _TakeWhile) -> AsyncIterator[Any]:
    """Yield the leading truthy-predicate run, consuming but omitting its first failure."""
    async with closing_async_iterators((source,)):
        async for item in source:
            if isinstance(item, Watermark):
                yield item
                continue
            if not await _resolve(operation.predicate(item)):
                return
            yield item


async def _take_while_inclusive(
    source: AsyncIterator[Any], operation: _TakeWhileInclusive
) -> AsyncIterator[Any]:
    """Yield through the first predicate failure, including that terminating item."""
    async with closing_async_iterators((source,)):
        async for item in source:
            if isinstance(item, Watermark):
                yield item
                continue
            yield item
            if not await _resolve(operation.predicate(item)):
                return


async def _drop_while(source: AsyncIterator[Any], operation: _DropWhile) -> AsyncIterator[Any]:
    """Discard the leading truthy-predicate run, then yield all remaining items.

    The predicate is no longer called after the first false result.
    """
    async with closing_async_iterators((source,)):
        dropping = True
        async for item in source:
            if isinstance(item, Watermark):
                yield item
                continue
            if dropping:
                if await _resolve(operation.predicate(item)):
                    continue
                dropping = False
            yield item


async def _chunk(source: AsyncIterator[Any], operation: _Chunk) -> AsyncIterator[Any]:
    """Group consecutive items into tuples, including a final tuple shorter than size."""
    async with closing_async_iterators((source,)):
        batch: list[Any] = []
        async for item in source:
            batch.append(item)
            if len(batch) == operation.size:
                yield tuple(batch)
                batch.clear()
        if batch:
            if operation.strict:
                raise ValueError("chunk(): incomplete final chunk")
            yield tuple(batch)


async def _batch_by_size(
    source: AsyncIterator[Any], operation: _BatchBySize, runtime: QueryRuntime
) -> AsyncIterator[Any]:
    """Pack items into tuples bounded by cumulative size and optional item count.

    The possibly awaitable size callback must resolve to a non-negative integer.
    A batch flushes before adding an item that would exceed max_size. Strict mode
    rejects an individually oversized item; non-strict mode permits it as an
    oversized batch of its own.
    """
    async with closing_async_iterators((source,)):
        batch: list[Any] = []
        batch_size = 0
        used = 0
        reserved = 0
        sampled = 0

        async def flush() -> AsyncIterator[tuple[Any, ...]]:
            nonlocal batch, batch_size, used, reserved
            if not batch:
                return
            output = tuple(batch)
            try:
                yield output
            finally:
                del output
                batch.clear()
                batch_size = 0
                runtime.memory.release(used, reclaimable=True)
                runtime.memory.return_reservation(reserved)
                used = reserved = 0

        try:
            async for item in source:
                raw_size = await _resolve(operation.get_size(item))
                try:
                    item_size = operator.index(raw_size)
                except TypeError:
                    raise TypeError("get_size must return an integer") from None
                if item_size < 0:
                    raise ValueError("item sizes must be non-negative")
                if operation.strict and item_size > operation.max_size:
                    raise ValueError(f"item size {item_size} exceeds max_size {operation.max_size}")

                size_exceeded = batch_size + item_size > operation.max_size
                count_reached = (
                    operation.max_count is not None and len(batch) >= operation.max_count
                )
                if batch and (size_exceeded or count_reached):
                    async for output in flush():
                        yield output

                item_bytes = item_size + 64
                needed = used + item_bytes
                while needed > reserved:
                    claim = max(4 * 1024, ((needed - reserved + 4095) // 4096) * 4096)
                    if runtime.memory.reserve(claim):
                        reserved += claim
                        break
                    if batch:
                        async for output in flush():
                            yield output
                        needed = item_bytes
                        continue
                    raise BufferLimitError(
                        f"async batch item requires an estimated {item_bytes} bytes"
                    )
                runtime.memory.account(item_bytes, reclaimable=True)
                used += item_bytes
                batch.append(item)
                batch_size += item_size
                sampled += 1
                if sampled % 16 == 0:
                    runtime.memory.refresh()
            async for output in flush():
                yield output
        finally:
            output = ()
            batch.clear()
            if used:
                runtime.memory.release(used, reclaimable=True)
            if reserved:
                runtime.memory.return_reservation(reserved)


async def _window(source: AsyncIterator[Any], operation: _Window) -> AsyncIterator[Any]:
    """Yield fixed-size sliding windows, advancing step source items each time.

    If the entire source is shorter than size, one partial window is yielded.
    Exhaustion while advancing ends the stream without a trailing partial window.
    """
    async with closing_async_iterators((source,)):
        current: deque[Any] = deque(maxlen=operation.size)
        while len(current) < operation.size:
            try:
                current.append(await anext(source))
            except StopAsyncIteration:
                if current:
                    yield tuple(current)
                return

        while True:
            yield tuple(current)
            for _ in range(operation.step):
                try:
                    current.append(await anext(source))
                except StopAsyncIteration:
                    return


async def _window_reduce(
    source: AsyncIterator[Any], operation: _WindowReduce
) -> AsyncIterator[Any]:
    """Reduce ordered windows and close upstream on failure or cancellation."""
    async with closing_async_iterators((source,)):
        if operation.step >= operation.size:
            size = operation.size
            skip = operation.step - size
            combine = operation.combine
            count = 0
            gap = 0
            emitted = False
            total = None
            async for item in source:
                if gap:
                    gap -= 1
                    continue
                total = item if count == 0 else combine(total, item)
                count += 1
                if count == size:
                    emitted = True
                    yield total
                    count = 0
                    total = None
                    gap = skip
            if not emitted and count:
                yield total
            return

        state = WindowReducer(operation.size, operation.step, operation.combine)
        async for item in source:
            if state.push(item):
                yield state.result()
        for result in state.finish():
            yield result


async def _event_time_aggregate(
    source: AsyncIterator[Any], operation: _EventTimeAggregate, runtime: QueryRuntime
) -> AsyncIterator[tuple[int, int, Any, Any]]:
    """Finish keyed collector states when their tumbling windows close."""
    memory = runtime.memory
    windows: dict[int, dict[Any, tuple[Any, int, bool]]] = {}
    state_bytes = 0
    reserved = 0
    watermark: int | None = None
    seen = 0

    def reserve_state(amount: int) -> None:
        nonlocal reserved
        needed = state_bytes + amount - reserved
        if needed <= 0:
            return
        memory.refresh()
        claim = max(needed, min(4 * 1024, memory.available_bytes))
        if not memory.reserve(claim):
            raise BufferLimitError("event-time collector state exceeds QueryMemory")
        reserved += claim

    def release_state(amount: int) -> None:
        nonlocal state_bytes, reserved
        state_bytes -= amount
        memory.release(amount, reclaimable=True)
        unused = reserved - state_bytes
        if unused:
            memory.return_reservation(unused)
            reserved = state_bytes

    async def emit_closed(boundary: int | None) -> AsyncIterator[tuple[int, int, Any, Any]]:
        count = sum(boundary is None or start + operation.size <= boundary for start in windows)
        if not count:
            return
        workspace = count * 16 + 128
        memory.refresh()
        if not memory.reserve(workspace):
            raise BufferLimitError("event-time window ordering exceeds QueryMemory")
        memory.account(workspace, reclaimable=True)
        closed: list[int] | None = None
        try:
            closed = sorted(
                start for start in windows if boundary is None or start + operation.size <= boundary
            )
            for start in closed:
                groups = windows.pop(start)
                try:
                    while groups:
                        key = next(iter(groups))
                        state, amount, _done = groups.pop(key)
                        result = None
                        output = None
                        try:
                            result = operation.collector.finish(state)
                            output = (start, start + operation.size, key, result)
                            yield output
                        finally:
                            state = result = output = key = None
                            release_state(amount)
                finally:
                    while groups:
                        key = next(iter(groups))
                        state, amount, _done = groups.pop(key)
                        state = key = None
                        release_state(amount)
        finally:
            closed = None
            memory.release(workspace, reclaimable=True)
            memory.return_reservation(workspace)

    try:
        async with closing_async_iterators((source,)):
            async for item in source:
                if seen and seen % 4096 == 0:
                    memory.refresh()
                seen += 1
                if isinstance(item, Watermark):
                    if watermark is not None and item.timestamp < watermark:
                        raise ValueError("event-time watermarks must be monotonic")
                    watermark = item.timestamp
                    closed = emit_closed(watermark)
                    async with closing_async_iterators((closed,)):
                        async for result in closed:
                            yield result
                    continue
                timestamp = operator.index(operation.timestamp(item))
                if watermark is not None and timestamp < watermark:
                    raise ValueError(
                        f"late event timestamp {timestamp} is behind watermark {watermark}"
                    )
                key = None if operation.key is None else operation.key(item)
                start = timestamp // operation.size * operation.size
                groups = windows.get(start)
                if groups is None:
                    groups = windows.setdefault(start, {})
                entry = groups.get(key)
                if entry is None:
                    state = operation.collector.initializer()
                    done = (
                        operation.collector.done(state)
                        if operation.collector.done is not _never_done
                        else False
                    )
                    amount = 128 + sys.getsizeof(key) + sys.getsizeof(state)
                    reserve_state(amount)
                    memory.account(amount, reclaimable=True)
                    state_bytes += amount
                else:
                    state, amount, done = entry
                if not done:
                    previous_size = sys.getsizeof(state)
                    state = operation.collector.step(state, item)
                    current_size = sys.getsizeof(state)
                    delta = current_size - previous_size
                    if delta > 0:
                        reserve_state(delta)
                        memory.account(delta, reclaimable=True)
                        state_bytes += delta
                        amount += delta
                    elif delta < 0:
                        release_state(-delta)
                        amount += delta
                    done = (
                        operation.collector.done(state)
                        if operation.collector.done is not _never_done
                        else False
                    )
                groups[key] = state, amount, done
            closed = emit_closed(None)
            async with closing_async_iterators((closed,)):
                async for result in closed:
                    yield result
    finally:
        for groups in windows.values():
            while groups:
                key = next(iter(groups))
                state, amount, _done = groups.pop(key)
                state = None
                key = None
                release_state(amount)
        windows.clear()
        if state_bytes:
            memory.release(state_bytes, reclaimable=True)
        if reserved:
            memory.return_reservation(reserved)


async def _pairwise(source: AsyncIterator[Any]) -> AsyncIterator[Any]:
    """Yield overlapping adjacent pairs; empty and singleton sources emit nothing."""
    async with closing_async_iterators((source,)):
        try:
            previous = await anext(source)
        except StopAsyncIteration:
            return
        async for item in source:
            yield previous, item
            previous = item


async def _group_runs(source: AsyncIterator[Any], operation: _GroupRuns) -> AsyncIterator[Any]:
    """Group consecutive items with equal possibly awaitable keys into tuples."""
    async with closing_async_iterators((source,)):
        try:
            first = await anext(source)
        except StopAsyncIteration:
            return
        current = [first]
        group_key = await _resolve(operation.key(first))
        async for item in source:
            item_key = await _resolve(operation.key(item))
            if item_key == group_key:
                current.append(item)
                continue
            yield tuple(current)
            current = [item]
            group_key = item_key
        yield tuple(current)


async def _fold(source: AsyncIterator[Any], operation: _Fold) -> AsyncIterator[Any]:
    """Reduce the whole source and emit exactly one final state.

    Both initializer and step results may be awaitable; an empty source emits the
    resolved initializer value.
    """
    async with closing_async_iterators((source,)):
        state = await _resolve(operation.initializer())
        async for item in source:
            state = await _resolve(operation.function(state, item))
        yield state


async def _unique(source: AsyncIterator[Any], operation: _Unique) -> AsyncIterator[Any]:
    """Yield the first item for each resolved key while preserving source order.

    Hashable keys use a set; unhashable keys use a linear list. Cross-category
    equality is checked against keys retained in encounter order.
    """
    hashable: set[Any] = set()
    hashable_order: list[Any] = []
    unhashable: list[Any] = []
    async with closing_async_iterators((source,)):
        async for item in source:
            key = await _resolve(operation.key(item))
            wrapped = key if type(key) is int or type(key) is str else DistinctKey(key)
            try:
                if wrapped in hashable:
                    continue
            except HashFailure:
                is_hashable = False
            else:
                if unhashable and any(seen == key for seen in unhashable):
                    continue
                try:
                    hashable.add(wrapped)
                except HashFailure:
                    is_hashable = False
                else:
                    is_hashable = True
            if is_hashable:
                hashable_order.append(key)
            else:
                if any(key == seen for seen in unhashable) or (
                    hashable_order and any(key == seen for seen in hashable_order)
                ):
                    continue
                unhashable.append(key)
            yield item


async def _enumerate(source: AsyncIterator[Any], operation: _Enumerate) -> AsyncIterator[Any]:
    """Pair each item with consecutive integers beginning at operation.start."""
    position = operation.start
    async with closing_async_iterators((source,)):
        async for item in source:
            yield position, item
            position += 1


async def _zip(source: AsyncIterator[Any], operation: _Zip) -> AsyncIterator[Any]:
    """Pull and pair the left and opened right source until either is exhausted.

    Strict mode raises when lengths differ, matching built-in zip diagnostics. The
    locally opened right iterator and the upstream left iterator are both closed.
    """
    async with closing_async_iterators((source,)):
        other = operation.source.open()
        async with closing_async_iterators((other,)):
            while True:
                try:
                    left = await anext(source)
                except StopAsyncIteration:
                    if not operation.strict:
                        return
                    try:
                        await anext(other)
                    except StopAsyncIteration:
                        return
                    raise ValueError("zip() argument 2 is longer than argument 1") from None

                try:
                    right = await anext(other)
                except StopAsyncIteration:
                    if operation.strict:
                        raise ValueError("zip() argument 2 is shorter than argument 1") from None
                    return
                yield left, right


async def _zip_longest(source: AsyncIterator[Any], operation: _ZipLongest) -> AsyncIterator[Any]:
    """Pair inputs to the longer length, substituting fillvalue on the exhausted side.

    The operator opens and owns the right iterator and closes both inputs on exit.
    """
    left_done = right_done = False
    async with closing_async_iterators((source,)):
        other = operation.source.open()
        async with closing_async_iterators((other,)):
            while not (left_done and right_done):
                if left_done:
                    left = operation.fillvalue
                else:
                    try:
                        left = await anext(source)
                    except StopAsyncIteration:
                        left_done = True
                        left = operation.fillvalue

                if right_done:
                    right = operation.fillvalue
                else:
                    try:
                        right = await anext(other)
                    except StopAsyncIteration:
                        right_done = True
                        right = operation.fillvalue

                if not (left_done and right_done):
                    yield left, right


async def _intersperse(source: AsyncIterator[Any], operation: _Intersperse) -> AsyncIterator[Any]:
    """Insert one separator between adjacent items, with none at either boundary."""
    async with closing_async_iterators((source,)):
        try:
            first = await anext(source)
        except StopAsyncIteration:
            return
        yield first
        async for item in source:
            yield operation.separator
            yield item


async def _concat(
    source: AsyncIterator[Any],
    operation: _Concat,
    *,
    owned_value: object = None,
    owned_cursors: _IteratorIdentities | None = None,
) -> AsyncIterator[Any]:
    """Drain the upstream source, then each additional source in declaration order.

    Each additional iterator is opened only when reached and closed before moving
    to the next; the original source is closed by the outer cleanup block.
    """
    async with closing_async_iterators((source,)):
        async for item in source:
            yield item
        if owned_cursors is None:
            owned_cursors = _IteratorIdentities()
        for additional_source in operation.sources:
            other = additional_source.open()
            value = other._iterator if isinstance(other, _SyncAsyncIterator) else other
            already_owned = value is owned_value or owned_cursors.contains(value)
            if already_owned and isinstance(other, _SyncAsyncIterator):
                other._owns_iterator = False
            async with closing_async_iterators(
                () if already_owned and other is value else (other,)
            ):
                # Register before yielding while the cursor is protected by cleanup.
                if not already_owned:
                    owned_cursors.add(value)
                async for item in other:
                    yield item


async def _cross(source: AsyncIterator[Any], operation: _Cross) -> AsyncIterator[Any]:
    """Emit the left-major Cartesian product after caching the right source once.

    The right side is opened only after the first left item. max_right bounds its
    cache and raises before retaining an excess item. The right iterator is closed
    after loading or on failure, and the left source is always closed on exit.
    """
    right_values: list[Any] = []
    initialized = False
    async with closing_async_iterators((source,)):
        async for left in source:
            if not initialized:
                initialized = True
                right_iterator = operation.source.open()
                async with closing_async_iterators((right_iterator,)):
                    async for right in right_iterator:
                        if (
                            operation.max_right is not None
                            and len(right_values) >= operation.max_right
                        ):
                            raise BufferLimitError(
                                f"cross() exceeded max_right={operation.max_right}"
                            )
                        right_values.append(right)
                if not right_values:
                    return
            for right in right_values:
                yield left, right


async def _scan(source: AsyncIterator[Any], operation: _Scan) -> AsyncIterator[Any]:
    """Emit each left-to-right accumulated state after incorporating one item.

    The initial value itself is not emitted, and each step result may be awaitable.
    """
    state = operation.initial
    async with closing_async_iterators((source,)):
        async for item in source:
            state = await _resolve(operation.function(state, item))
            yield state


async def _scan_right(source: AsyncIterator[Any], operation: _ScanRight) -> AsyncIterator[Any]:
    """Buffer the source, accumulate from right to left, then emit in source order.

    The callback receives (item, state); the initial state is not emitted.
    max_items raises before buffering an excess source item.
    """
    values: list[Any] = []
    async with closing_async_iterators((source,)):
        async for item in source:
            if operation.max_items is not None and len(values) >= operation.max_items:
                raise BufferLimitError(f"scan_right() exceeded max_items={operation.max_items}")
            values.append(item)
        state = operation.initial
        for index in range(len(values) - 1, -1, -1):
            state = await _resolve(operation.function(values[index], state))
            values[index] = state
        for value in values:
            yield value


async def _prepend(source: AsyncIterator[Any], operation: _Prepend) -> AsyncIterator[Any]:
    """Yield configured values before pulling and forwarding the source."""
    async with closing_async_iterators((source,)):
        for item in operation.values:
            yield item
        async for item in source:
            yield item


async def _append(source: AsyncIterator[Any], operation: _Append) -> AsyncIterator[Any]:
    """Drain the source before yielding the configured trailing values."""
    async with closing_async_iterators((source,)):
        async for item in source:
            yield item
        for item in operation.values:
            yield item


async def _map_first(source: AsyncIterator[Any], operation: _MapFirst) -> AsyncIterator[Any]:
    """Map only the first item, awaiting its result, and pass later items unchanged."""
    async with closing_async_iterators((source,)):
        try:
            first = await anext(source)
        except StopAsyncIteration:
            return
        yield await _resolve(operation.function(first))
        async for item in source:
            yield item


async def _map_last(source: AsyncIterator[Any], operation: _MapLast) -> AsyncIterator[Any]:
    """Pass all but the final item unchanged, then emit its resolved mapped value.

    One item is held pending so an empty source remains empty.
    """
    async with closing_async_iterators((source,)):
        try:
            pending = await anext(source)
        except StopAsyncIteration:
            return
        async for item in source:
            yield pending
            pending = item
        yield await _resolve(operation.function(pending))


async def _collapse(source: AsyncIterator[Any], operation: _Collapse) -> AsyncIterator[Any]:
    """Merge adjacent collapsible runs and emit one aggregate per run.

    Collapsibility is tested on neighboring original items, while merger combines
    the current run aggregate with the new item. Both callbacks may be awaitable.
    """
    async with closing_async_iterators((source,)):
        # Preserve opaque callable instances without inspecting their __class__ hook.
        if issubclass(type(operation.merger), Collector):
            collector = cast("Collector[Any, Any, Any]", operation.merger)
            program = compile_collectors((("value", collector),))
            try:
                previous = await anext(source)
            except StopAsyncIteration:
                return
            state = program.initialize()
            program.step(state, previous)
            async for item in source:
                if await _resolve(operation.collapsible(previous, item)):
                    # Keep live sentinel replacements and custom subclass hooks visible.
                    if (
                        state.completed[0] is not True
                        or type(collector) is not Collector
                        or collector.done is _never_done
                    ):
                        program.step(state, item)
                else:
                    yield program.finish(state)["value"]
                    state = program.initialize()
                    program.step(state, item)
                previous = item
            yield program.finish(state)["value"]
            return
        try:
            previous = aggregate = await anext(source)
        except StopAsyncIteration:
            return
        async for item in source:
            if await _resolve(operation.collapsible(previous, item)):
                aggregate = await _resolve(operation.merger(aggregate, item))
            else:
                yield aggregate
                aggregate = item
            previous = item
        yield aggregate


def _pairwise_operation(source: AsyncIterator[Any], _operation: _Pairwise) -> AsyncIterator[Any]:
    """Adapt the argument-free pairwise iterator to the operation-handler signature."""
    return _pairwise(source)


AsyncOperationHandler = Callable[..., AsyncIterator[Any]]
ASYNC_OPERATION_HANDLERS: dict[type[object], AsyncOperationHandler] = {
    _Filter: _filter,
    _FilterMap: _filter_map,
    _Tap: _tap,
    _FlatMap: _flat_map,
    _Take: _take,
    _Drop: _drop,
    _TakeWhile: _take_while,
    _TakeWhileInclusive: _take_while_inclusive,
    _DropWhile: _drop_while,
    _Chunk: _chunk,
    _BatchBySize: _batch_by_size,
    _Window: _window,
    _WindowReduce: _window_reduce,
    _EventTimeAggregate: _event_time_aggregate,
    _Pairwise: _pairwise_operation,
    _GroupRuns: _group_runs,
    _Fold: _fold,
    _Unique: _unique,
    _Enumerate: _enumerate,
    _Zip: _zip,
    _ZipLongest: _zip_longest,
    _Intersperse: _intersperse,
    _Concat: _concat,
    _Cross: _cross,
    _Scan: _scan,
    _ScanRight: _scan_right,
    _Prepend: _prepend,
    _Append: _append,
    _MapFirst: _map_first,
    _MapLast: _map_last,
    _Collapse: _collapse,
}
SUPPORTED_ASYNC_OPERATION_TYPES: tuple[type[object], ...] = tuple(ASYNC_OPERATION_HANDLERS)


def apply_async_operation(
    source: AsyncIterator[Any],
    operation: AsyncOperation,
    *,
    owned_value: object = None,
    owned_cursors: _IteratorIdentities | None = None,
    runtime: QueryRuntime,
) -> AsyncIterator[Any]:
    """Construct the iterator layer registered for the operation's exact type.

    Unsupported subclasses are rejected rather than inheriting another node's
    handler implicitly.
    """
    handler = ASYNC_OPERATION_HANDLERS.get(type(operation))
    if handler is None:
        raise TypeError(f"unsupported asynchronous operation: {type(operation).__name__}")
    if handler is _concat:
        return _concat(
            source,
            cast(_Concat, operation),
            owned_value=owned_value,
            owned_cursors=owned_cursors,
        )
    if handler is _event_time_aggregate:
        return _event_time_aggregate(source, cast(_EventTimeAggregate, operation), runtime)
    if handler is _batch_by_size:
        return _batch_by_size(source, cast(_BatchBySize, operation), runtime)
    return handler(source, operation)
