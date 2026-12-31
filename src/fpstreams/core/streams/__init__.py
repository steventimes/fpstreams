"""Lazy synchronous, asynchronous, and key-value streams."""

from fpstreams.core.streams.async_flow import AsyncFlow, aflow
from fpstreams.core.streams.event_time import Watermark
from fpstreams.core.streams.flow import Flow, flow
from fpstreams.core.streams.pairs import Pairs, pairs
from fpstreams.engine.planning.model.gather import Downstream, Gatherer

__all__ = [
    "AsyncFlow",
    "Downstream",
    "Flow",
    "Gatherer",
    "Pairs",
    "Watermark",
    "aflow",
    "flow",
    "pairs",
]
