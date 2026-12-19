"""Internal query-runtime ownership, accounting, and cleanup primitives."""

from fpstreams.engine.runtime.limits import QueryLimits
from fpstreams.engine.runtime.metrics import QueryMetrics
from fpstreams.engine.runtime.ownership.files import (
    FileLimitError,
    FileManager,
    TrackedBinaryFile,
)
from fpstreams.engine.runtime.ownership.query import QueryRuntime
from fpstreams.engine.runtime.ownership.resources import ResourceRegistry
from fpstreams.engine.runtime.ownership.tasks import TaskRole, TaskRuntime
from fpstreams.engine.runtime.report import (
    ExecutionEvent,
    ExecutionReport,
    ExecutionResult,
)
from fpstreams.engine.runtime.spill import SpillFileRegistry

__all__ = [
    "ExecutionEvent",
    "ExecutionReport",
    "ExecutionResult",
    "FileLimitError",
    "FileManager",
    "QueryLimits",
    "QueryMetrics",
    "QueryRuntime",
    "ResourceRegistry",
    "SpillFileRegistry",
    "TaskRole",
    "TaskRuntime",
    "TrackedBinaryFile",
]
