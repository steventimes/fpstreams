"""Export collector state machines, named aggregators, and reducer law metadata."""

from fpstreams.core.collecting.aggregation import Aggregator, NativeAggregation, agg
from fpstreams.core.collecting.collector import Collector, Collectors, SummaryStatistics
from fpstreams.core.collecting.reducer import (
    EmptyInputPolicy,
    LawProvenance,
    Reducer,
    ReducerAggregator,
    ReducerLawError,
    ReducerLaws,
    ReductionExplanation,
    explain_reduction,
)

__all__ = [
    "Aggregator",
    "Collector",
    "Collectors",
    "EmptyInputPolicy",
    "LawProvenance",
    "NativeAggregation",
    "Reducer",
    "ReducerAggregator",
    "ReducerLawError",
    "ReducerLaws",
    "ReductionExplanation",
    "SummaryStatistics",
    "agg",
    "explain_reduction",
]
