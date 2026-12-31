"""Bounded completion primitives used by async physical schedulers."""

from __future__ import annotations

import asyncio
import inspect
import sys
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any, cast

from fpstreams.core.streams.event_time import Watermark
from fpstreams.engine.physical.async_plan import AsyncMapNode, AsyncPrefetchNode
from fpstreams.engine.planning.async_utils import close_async_iterators
from fpstreams.engine.runtime.ownership.query import QueryRuntime
from fpstreams.engine.runtime.ownership.resources import (
    _add_cleanup_failure,
    run_async_cleanup,
)
from fpstreams.engine.runtime.ownership.tasks import TaskRole, TaskScope
from fpstreams.errors import BufferLimitError

_MISSING = object()


@dataclass(frozen=True, slots=True)
class Completion:
    """The value or error associated with one logical sequence number."""

    sequence: int
    value: object = _MISSING
    error: BaseException | None = None

    @classmethod
    def from_task(cls, sequence: int, task: asyncio.Task[Any]) -> Completion:
        """Capture a completed task outcome without raising from a done callback."""
        if task.cancelled():
            return cls(sequence, error=asyncio.CancelledError())
        try:
            return cls(sequence, value=task.result())
        except BaseException as error:
            return cls(sequence, error=error)

    def result(self) -> object:
        """Return the completed value or raise its captured error."""
        if self.error is not None:
            raise self.error
        return self.value


class OrderedResultRing:
    """Fixed-capacity sequence slots that release only the next logical completion."""

    def __init__(self, capacity: int) -> None:
        if capacity < 1:
            raise ValueError("ordered ring capacity must be at least 1")
        self._slots: list[Completion | None] = [None] * capacity
        self._next = 0

    def put(self, sequence: int, completion: Completion) -> None:
        """Store a completion unless its fixed slot is still occupied by another sequence."""
        if sequence != completion.sequence:
            raise ValueError("completion sequence does not match slot sequence")
        slot = sequence % len(self._slots)
        occupied = self._slots[slot]
        if occupied is not None:
            raise RuntimeError(f"ordered result ring slot {slot} is occupied")
        self._slots[slot] = completion

    def pop_next(self) -> Completion | None:
        """Release exactly the next sequence when it has completed."""
        slot = self._next % len(self._slots)
        completion = self._slots[slot]
        if completion is None or completion.sequence != self._next:
            return None
        self._slots[slot] = None
        self._next += 1
        return completion


class CompletionQueue:
    """An unbounded completion-order queue populated by task done callbacks."""

    def __init__(self) -> None:
        self._queue: asyncio.Queue[Completion] = asyncio.Queue()

    def publish(self, completion: Completion) -> None:
        """Enqueue a captured task outcome without blocking its done callback."""
        self._queue.put_nowait(completion)

    def watch(self, task: asyncio.Task[Any], *, sequence: int) -> None:
        """Publish one captured outcome when task settles without invoking user callbacks."""
        task.add_done_callback(
            lambda settled: self.publish(Completion.from_task(sequence, settled))
        )

    async def get(self) -> Completion:
        """Wait for the next completion in physical finish order."""
        return await self._queue.get()

    def empty(self) -> bool:
        """Report whether a completion is already available without waiting."""
        return self._queue.empty()


async def _call(node: AsyncMapNode, item: Any) -> Any:
    """Resolve one synchronous-or-awaitable mapper call under its optional timeout."""

    async def invoke() -> Any:
        """Normalize a mapper's immediate value or awaitable to one awaited result."""
        result = node.operation.function(item)
        return await result if inspect.isawaitable(result) else result

    if node.operation.timeout is None:
        return await invoke()
    return await asyncio.wait_for(invoke(), node.operation.timeout)


async def execute_async_map(
    source: AsyncIterator[Any], node: AsyncMapNode, runtime: QueryRuntime
) -> AsyncIterator[Any]:
    """Execute bounded map work with exact ordered or completion-order semantics."""
    operation = node.operation
    memory = runtime.memory
    slot_bytes = 4 * 1024
    sampled_sequence = -16
    reservations: dict[int, int] = {}

    def release_reservation(sequence: int) -> None:
        amount = reservations.pop(sequence)
        memory.release(amount, reclaimable=True)
        memory.return_reservation(amount)

    def size_result(sequence: int, value: Any) -> int:
        amount = max(1024, min(1024 * 1024, sys.getsizeof(value) + 512))
        previous = reservations[sequence]
        delta = amount - previous
        if delta > 0:
            if not memory.reserve(delta):
                raise BufferLimitError(f"async map result requires an estimated {amount} bytes")
            memory.account(delta, reclaimable=True)
        elif delta < 0:
            memory.release(-delta, reclaimable=True)
            memory.return_reservation(-delta)
        reservations[sequence] = amount
        return amount

    # One owner cancels both kinds of work before awaiting either cleanup.
    # Mapper admission below retains its own concurrency and result limits.
    scope = runtime.tasks.scope(f"map:{node.logical_ids[0]}", max_tasks=operation.concurrency + 1)
    active_error: BaseException | None = None
    try:
        if operation.concurrency == 1:
            async for item in source:
                if isinstance(item, Watermark):
                    yield item
                    continue
                if operation.timeout is None:
                    result = operation.function(item)
                    yield await result if inspect.isawaitable(result) else result
                else:
                    yield await _call(node, item)
            return

        completions = CompletionQueue()
        pending: dict[int, Any] = {}
        source_pull: asyncio.Task[Any] | None = None
        next_sequence = 0
        emitted = 0
        source_done = False
        barrier: Watermark | None = None
        ring = OrderedResultRing(operation.buffer) if operation.ordered else None

        async def fill() -> None:
            """Fill ready inputs in one burst while slow pulls remain independently owned."""
            nonlocal next_sequence, source_done, slot_bytes, sampled_sequence, barrier
            if next_sequence - sampled_sequence >= 16:
                memory.refresh()
                sampled_sequence = next_sequence
            while (
                len(pending) < operation.concurrency and next_sequence - emitted < operation.buffer
            ):
                if not memory.reserve(slot_bytes):
                    if pending:
                        return
                    raise BufferLimitError("async map requires a 4 KiB working-memory slot")
                try:
                    item = await anext(source)
                except StopAsyncIteration:
                    memory.return_reservation(slot_bytes)
                    source_done = True
                    return
                except BaseException:
                    memory.return_reservation(slot_bytes)
                    raise
                if isinstance(item, Watermark):
                    memory.return_reservation(slot_bytes)
                    barrier = item
                    return
                memory.account(slot_bytes, reclaimable=True)
                try:
                    task = scope.create_task(_call(node, item), role=TaskRole.USER_CALL)
                except BaseException:
                    memory.release(slot_bytes, reclaimable=True)
                    memory.return_reservation(slot_bytes)
                    raise
                pending[next_sequence] = task
                reservations[next_sequence] = slot_bytes
                completions.watch(task, sequence=next_sequence)
                next_sequence += 1

        while pending or not source_done or source_pull is not None or barrier is not None:
            if barrier is not None and source_pull is None and not pending:
                yield barrier
                barrier = None
                continue
            # One producer reserves a result slot before each pull; mapper
            # admission and the query-wide task budget remain separate limits.
            if (
                not source_done
                and barrier is None
                and source_pull is None
                and len(pending) < operation.concurrency
                and next_sequence - emitted < operation.buffer
            ):
                source_pull = scope.create_task(fill(), role=TaskRole.SOURCE)
                completions.watch(source_pull, sequence=-1)

            completion = await completions.get()
            if completion.sequence == -1:
                try:
                    # Await the settled pull to preserve an upstream
                    # CancelledError's payload as well as its exception type.
                    await scope.take_result(cast(asyncio.Task[None], source_pull))
                finally:
                    source_pull = None
                continue
            task = pending.pop(completion.sequence)
            scope.release_observed(task)
            if ring is None:
                emitted += 1
                try:
                    result = completion.result()
                    slot_bytes = size_result(completion.sequence, result)
                    yield result
                finally:
                    release_reservation(completion.sequence)
                continue
            ring.put(completion.sequence, completion)
            while (ready := ring.pop_next()) is not None:
                emitted += 1
                try:
                    result = ready.result()
                    slot_bytes = size_result(ready.sequence, result)
                    yield result
                finally:
                    release_reservation(ready.sequence)
    except BaseException as error:
        active_error = error
        raise
    finally:
        try:
            await run_async_cleanup(
                (scope.aclose, lambda: close_async_iterators((source,))),
                active_error,
            )
        finally:
            for sequence in tuple(reservations):
                release_reservation(sequence)


_END = object()


@dataclass(frozen=True, slots=True)
class _Value:
    """Carry one accepted value while its capacity permit remains held."""

    value: Any
    reserved: int


@dataclass(frozen=True, slots=True)
class _Failure:
    """Carry a producer failure behind every value accepted before it."""

    error: BaseException


async def _produce(
    source: AsyncIterator[Any],
    messages: asyncio.Queue[object],
    permits: asyncio.Semaphore,
    runtime: QueryRuntime,
    released: asyncio.Event,
    held_bytes: list[int],
) -> None:
    """Pull only after reserving room for the value that may be accepted."""
    memory = runtime.memory
    slot = 4 * 1024
    seen = 0
    while True:
        await permits.acquire()
        reserved = False
        while not reserved:
            if seen and seen % 16 == 0:
                memory.refresh()
            reserved = memory.reserve(slot)
            if reserved:
                break
            if held_bytes[0] == 0:
                permits.release()
                messages.put_nowait(
                    _Failure(BufferLimitError("async prefetch requires a 4 KiB memory slot"))
                )
                return
            released.clear()
            if held_bytes[0] == 0:
                continue
            await released.wait()
        memory.account(slot, reclaimable=True)
        held_bytes[0] += slot
        try:
            value = await anext(source)
        except StopAsyncIteration:
            memory.release(slot, reclaimable=True)
            memory.return_reservation(slot)
            held_bytes[0] -= slot
            permits.release()
            messages.put_nowait(_END)
            return
        except asyncio.CancelledError as error:
            memory.release(slot, reclaimable=True)
            memory.return_reservation(slot)
            held_bytes[0] -= slot
            permits.release()
            task = asyncio.current_task()
            if task is not None and task.cancelling():
                raise
            messages.put_nowait(_Failure(error))
            return
        except BaseException as error:
            memory.release(slot, reclaimable=True)
            memory.return_reservation(slot)
            held_bytes[0] -= slot
            permits.release()
            messages.put_nowait(_Failure(error))
            return
        seen += 1
        estimate = max(slot, sys.getsizeof(value) + 512)
        extra = estimate - slot
        if extra and not memory.reserve(extra):
            memory.release(slot, reclaimable=True)
            memory.return_reservation(slot)
            held_bytes[0] -= slot
            permits.release()
            messages.put_nowait(
                _Failure(
                    BufferLimitError(f"prefetched value requires an estimated {estimate} bytes")
                )
            )
            return
        if extra:
            memory.account(extra, reclaimable=True)
            held_bytes[0] += extra
        messages.put_nowait(_Value(value, estimate))


async def _close_prefetch(
    source: AsyncIterator[Any],
    scope: TaskScope,
    active_error: BaseException | None,
) -> None:
    """Run task and source cleanup while preserving the primary failure."""
    if isinstance(active_error, GeneratorExit):
        active_error = None
    cleanup_errors: list[BaseException] = []
    try:
        await scope.aclose()
    except BaseException as error:
        cleanup_errors.append(error)
    try:
        await close_async_iterators((source,))
    except BaseException as error:
        cleanup_errors.append(error)
    _add_cleanup_failure(active_error, cleanup_errors)


async def execute_async_prefetch(
    source: AsyncIterator[Any], node: AsyncPrefetchNode, runtime: QueryRuntime
) -> AsyncIterator[Any]:
    """Preserve source order while one query-owned producer overlaps downstream work."""
    messages: asyncio.Queue[object] = asyncio.Queue(maxsize=node.operation.capacity)
    permits = asyncio.Semaphore(node.operation.capacity)
    released = asyncio.Event()
    held_bytes = [0]
    scope = runtime.tasks.scope(f"prefetch:{node.logical_ids[0]}", max_tasks=1)
    active_error: BaseException | None = None
    try:
        producer = scope.create_task(
            _produce(source, messages, permits, runtime, released, held_bytes),
            role=TaskRole.SOURCE,
        )
        while True:
            message = await messages.get()
            if isinstance(message, _Value):
                permits.release()
                try:
                    yield message.value
                finally:
                    runtime.memory.release(message.reserved, reclaimable=True)
                    runtime.memory.return_reservation(message.reserved)
                    held_bytes[0] -= message.reserved
                    released.set()
                continue
            await scope.take_result(producer)
            if isinstance(message, _Failure):
                raise message.error
            return
    except BaseException as error:
        active_error = error
        raise
    finally:
        await _close_prefetch(source, scope, active_error)
        while not messages.empty():
            queued = messages.get_nowait()
            if isinstance(queued, _Value):
                runtime.memory.release(queued.reserved, reclaimable=True)
                runtime.memory.return_reservation(queued.reserved)
                held_bytes[0] -= queued.reserved
                permits.release()
                released.set()
