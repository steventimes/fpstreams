"""Expose the fpstreams flow, expression, collection, and value-type APIs."""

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
from fpstreams.core.expressions import (
    Expr,
    FExpr,
    RowExpr,
    coalesce,
    col,
    fitem,
    item,
    lit,
    when,
)
from fpstreams.core.functional import curry, pipe, retry
from fpstreams.core.primitives import Err, Ok, Option, Result
from fpstreams.core.streams import (
    AsyncFlow,
    Downstream,
    Flow,
    Gatherer,
    Pairs,
    Watermark,
    aflow,
    flow,
    pairs,
)
from fpstreams.data.storage.checkpoint import FileCheckpoint
from fpstreams.data.tabular import Rows, SpillLimits
from fpstreams.data.tabular.factory import rows as rows
from fpstreams.engine.runtime.limits import QueryLimits
from fpstreams.engine.runtime.ownership.executor import BoundedExecutor
from fpstreams.engine.runtime.report import (
    ExecutionEvent,
    ExecutionReport,
    ExecutionResult,
)
from fpstreams.errors import (
    BufferLimitError,
    DuplicateKeyError,
    EmptyFlowError,
    FlowConsumedError,
    FlowError,
    NativeUnsupportedError,
    SelectionError,
)

__version__ = "3.0.0"

__all__ = [
    "Aggregator",
    "AsyncFlow",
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
    "QueryLimits",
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
    "SummaryStatistics",
    "Watermark",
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
