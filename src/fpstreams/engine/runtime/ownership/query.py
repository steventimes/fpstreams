"""Composition root for query-scoped resource, spill, and task ownership."""

from __future__ import annotations

import asyncio
from typing import Literal

from fpstreams.engine.runtime.limits import QueryLimits
from fpstreams.engine.runtime.memory import QueryMemory
from fpstreams.engine.runtime.metrics import QueryMetrics
from fpstreams.engine.runtime.ownership.files import FileManager
from fpstreams.engine.runtime.ownership.resources import (
    ResourceRegistry,
    _add_cleanup_failure,
)
from fpstreams.engine.runtime.ownership.tasks import (
    TaskRuntime,
    _await_cleanup_task,
    _close_from_owner,
    _start_cleanup_task,
)
from fpstreams.engine.runtime.report import _current_recorder
from fpstreams.engine.runtime.spill import SpillFileRegistry
from fpstreams.errors import _cleanup_error_summary


class QueryRuntime:
    """Own all resources acquired while one compiled query is executing."""

    def __init__(self, limits: QueryLimits | None = None) -> None:
        self.limits = limits or QueryLimits()
        self.metrics = QueryMetrics()
        self.memory = QueryMemory(self.limits, self.metrics)
        self.resources = ResourceRegistry()
        self.files = FileManager(self.limits, self.metrics, self.resources)
        self.spills = SpillFileRegistry(self.resources, self.metrics)
        self.spills.set_limit(self.limits.max_spill_bytes)
        self.tasks = TaskRuntime(self.limits, self.metrics)
        self._closed = False
        self._close_task: asyncio.Future[None] | None = None
        self._report_recorder = _current_recorder()

    def __enter__(self) -> QueryRuntime:
        """Enter synchronous runtime ownership."""
        return self

    def __exit__(
        self, exc_type: object, exc: BaseException | None, traceback: object
    ) -> Literal[False]:
        """Close resources while preserving any active pipeline error."""
        self.close(exc)
        return False

    async def __aenter__(self) -> QueryRuntime:
        """Enter asynchronous runtime ownership."""
        return self

    async def __aexit__(
        self, exc_type: object, exc: BaseException | None, traceback: object
    ) -> Literal[False]:
        """Asynchronously close task and resource ownership."""
        await self.aclose(exc)
        return False

    def close(self, active_error: BaseException | None = None) -> None:
        """Close synchronous ownership; active async tasks or scopes require ``aclose``."""
        if self._closed:
            return
        if self.tasks.live_count or any(not scope._closed for scope in self.tasks._scopes):
            _add_cleanup_failure(active_error, [RuntimeError("async tasks require aclose()")])
            return
        self._closed = True
        try:
            self.files.close()
            self.resources.close(active_error)
        finally:
            if self.resources.closed:
                self.memory.close()
            if not self.resources.closed:
                self._closed = False
            self._record_report_metrics()

    async def aclose(self, active_error: BaseException | None = None) -> None:
        """Close task and resource ownership once."""
        if self.tasks._admitting or self.tasks._owns(asyncio.current_task()):
            raise RuntimeError("owned task cannot close its query runtime")
        if self._close_task is None:
            if self._closed:
                return
            close_task = _start_cleanup_task(self._aclose_impl())
            self._close_task = close_task
            self._closed = True
        try:
            await _await_cleanup_task(self._close_task)
        except BaseException as error:
            if active_error is None:
                raise
            summary = _cleanup_error_summary(error)
            notes = getattr(active_error, "__notes__", ()) or ()
            if summary not in notes:
                _add_cleanup_failure(active_error, [error])
        finally:
            self._record_report_metrics()

    async def _aclose_impl(self) -> None:
        """Run every asynchronous cleanup phase under one cancellation-safe owner."""
        self.files.close()
        await _close_from_owner(self.tasks)
        await self.resources.aclose()
        self.memory.close()

    def _record_report_metrics(self) -> None:
        """Copy metrics to the execution-local recorder at most once."""
        recorder = self._report_recorder
        if recorder is None:
            return
        self._report_recorder = None
        recorder.record_metrics(self.metrics)
