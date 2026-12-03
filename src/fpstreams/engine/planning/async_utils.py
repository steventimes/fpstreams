"""Resolve optionally awaitable results and close owned asynchronous iterators safely."""

from __future__ import annotations

import inspect
from collections.abc import AsyncGenerator, AsyncIterator, Iterable
from contextlib import asynccontextmanager
from typing import Any

from fpstreams.errors import _cleanup_error_summary

_MISSING = object()


async def _pull(iterator: AsyncIterator[Any]) -> Any:
    """Represent one owned upstream request as a schedulable coroutine."""
    return await anext(iterator)


def _add_cleanup_error(target: BaseException, error: BaseException) -> None:
    """Attach one cleanup failure and any diagnostics already nested beneath it."""
    nested_notes = tuple(getattr(error, "__notes__", ()))
    target.add_note(_cleanup_error_summary(error, prefix="cleanup failed with"))
    if target is not error:
        for note in nested_notes:
            target.add_note(note)


async def _resolve(value: Any) -> Any:
    """Await an awaitable value, or return a synchronous value unchanged."""
    return await value if inspect.isawaitable(value) else value


async def _close(iterator: AsyncIterator[Any]) -> None:
    """Call and, when necessary, await an iterator's optional ``aclose`` method."""
    close = getattr(iterator, "aclose", None)
    if not callable(close):
        return
    result = close()
    if inspect.isawaitable(result):
        await result


async def close_async_iterators(
    iterators: Iterable[AsyncIterator[Any]],
    *,
    active_error: BaseException | None = None,
) -> None:
    """Close every iterator without letting one cleanup failure skip the remaining iterators.

    Cleanup failures are attached as notes to ``active_error``. Without an active error, the
    first cleanup failure is raised after later failures have been added to it as notes.
    """
    # ``aclose()`` injects GeneratorExit into every async-generator layer. It is
    # control flow, not a failure that should hide errors raised while closing
    # the owned source chain.
    if isinstance(active_error, GeneratorExit):
        active_error = None

    first_cleanup_error: BaseException | None = None
    for iterator in iterators:
        try:
            await _close(iterator)
        except BaseException as error:
            if active_error is not None:
                _add_cleanup_error(active_error, error)
            elif first_cleanup_error is None:
                first_cleanup_error = error
            else:
                _add_cleanup_error(first_cleanup_error, error)
    if first_cleanup_error is not None:
        raise first_cleanup_error


@asynccontextmanager
async def closing_async_iterators(
    iterators: Iterable[AsyncIterator[Any]],
) -> AsyncGenerator[None, None]:
    """Own async iterators for one block without reading ambient exception state."""
    try:
        yield
    except BaseException as error:
        await close_async_iterators(tuple(iterators), active_error=error)
        raise
    else:
        await close_async_iterators(tuple(iterators))
