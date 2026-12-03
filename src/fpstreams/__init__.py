"""Expose the fpstreams v2 flow, expression, collection, and value-type APIs."""

from fpstreams.core.collecting import (
    Aggregator,
    Collector,
    Collectors,
    EmptyInputPolicy,
    LawProvenance,
    Reducer,
    ReducerAggregator,
    ReducerLawError,
    ReducerLaws,
    ReductionExplanation,
    SummaryStatistics,
    agg,
    explain_reduction,
)
from fpstreams.core.expressions import Expr, FExpr, RowExpr, coalesce, col, fitem, item, lit, when
from fpstreams.core.functional import curry, pipe, retry
from fpstreams.core.primitives import Err, Ok, Option, Result
from fpstreams.core.streams import (
    AsyncFlow,
    AsyncStream,
    Downstream,
    Flow,
    Gatherer,
    Pairs,
    aflow,
    flow,
    pairs,
)
from fpstreams.data.storage.checkpoint import FileCheckpoint
from fpstreams.data.tabular import Rows, SpillLimits
from fpstreams.data.tabular.factory import rows as rows
from fpstreams.engine.runtime.ownership.executor import BoundedExecutor
from fpstreams.engine.runtime.report import ExecutionEvent, ExecutionReport, ExecutionResult
from fpstreams.errors import (
    BufferLimitError,
    DuplicateKeyError,
    EmptyFlowError,
    FlowConsumedError,
    FlowError,
    NativeUnsupportedError,
    SelectionError,
)

__version__ = "2.6.0"
Stream = Flow
ParallelStream = Flow

__all__ = [
    "Aggregator",
    "AsyncFlow",
    "AsyncStream",
    "BoundedExecutor",
    "BufferLimitError",
    "Collector",
    "Collectors",
    "Downstream",
    "DuplicateKeyError",
    "EmptyFlowError",
    "EmptyInputPolicy",
    "Err",
    "ExecutionEvent",
    "ExecutionReport",
    "ExecutionResult",
    "Expr",
    "FExpr",
    "FileCheckpoint",
    "Flow",
    "FlowConsumedError",
    "FlowError",
    "Gatherer",
    "LawProvenance",
    "NativeUnsupportedError",
    "Ok",
    "Option",
    "Pairs",
    "ParallelStream",
    "Reducer",
    "ReducerAggregator",
    "ReducerLawError",
    "ReducerLaws",
    "ReductionExplanation",
    "Result",
    "RowExpr",
    "Rows",
    "SelectionError",
    "SpillLimits",
    "Stream",
    "SummaryStatistics",
    "__version__",
    "aflow",
    "agg",
    "coalesce",
    "col",
    "curry",
    "explain_reduction",
    "fitem",
    "flow",
    "item",
    "lit",
    "pairs",
    "pipe",
    "retry",
    "rows",
    "when",
]
