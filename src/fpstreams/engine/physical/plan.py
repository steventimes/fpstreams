"""Immutable physical-plan values shared by the synchronous compiler."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

from fpstreams.core.expressions.lowering import LoweredExpression
from fpstreams.core.expressions.program import ExprProgram
from fpstreams.engine.physical.compiled import ProgramFingerprint
from fpstreams.engine.planning.backends.arrow import ArrowPrefixPlan
from fpstreams.engine.planning.backends.native import EngineDecision
from fpstreams.engine.planning.backends.numpy import NumpyPrefixPlan
from fpstreams.engine.planning.model.logical import TerminalSpec
from fpstreams.engine.planning.model.source import Source
from fpstreams.engine.planning.model.sync import (
    Engine,
    Operation,
    ParallelSettings,
    SortOp,
)
from fpstreams.engine.runtime.limits import QueryLimits


@dataclass(frozen=True, slots=True)
class PhysicalNode:
    """A physical representation of one or more logical nodes."""

    logical_ids: tuple[int, ...]
    engine: str


@dataclass(frozen=True, slots=True)
class RowPhysicalNode(PhysicalNode):
    """One canonical Python row operation stage."""

    operation: Operation


@dataclass(frozen=True, slots=True)
class CompiledExpressionPhysicalNode(PhysicalNode):
    """A map/filter whose analyzable expression was compiled once per physical plan."""

    operation: Operation
    expression: LoweredExpression
    program: ExprProgram
    fingerprint: ProgramFingerprint | None = None


class SortStrategy(StrEnum):
    """The execution strategy whose memory capacity is resolved at runtime."""

    ADAPTIVE = "adaptive"


@dataclass(frozen=True, slots=True)
class SortPhysicalNode(PhysicalNode):
    """An explicit sort operation retaining the original public semantics."""

    operation: SortOp
    strategy: SortStrategy


@dataclass(frozen=True, slots=True)
class PlanDecision:
    """A stable presentation of the already selected backend decision."""

    selected_engine: str
    reason: str
    estimated_rows: int | None = None
    estimated_bytes: int | None = None
    guards: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class BackendPayload:
    """Backend results selected once by compilation and consumed by execution."""

    native_decision: EngineDecision | None = None
    arrow_prefix: ArrowPrefixPlan | None = None
    numpy_prefix: NumpyPrefixPlan | None = None


@dataclass(frozen=True, slots=True)
class PhysicalPlan:
    """Compiled query with one decision and selected backend payload."""

    source: Source[Any]
    nodes: tuple[PhysicalNode, ...]
    terminal: TerminalSpec
    decision: PlanDecision
    engine: Engine = "auto"
    parallel: ParallelSettings | None = None
    backend_payload: BackendPayload | None = None
    root: Any | None = None
    cache_hit: bool = False
    cacheable: bool = False
    cache_reason: str = "not evaluated"
    limits: QueryLimits = field(default_factory=QueryLimits)
