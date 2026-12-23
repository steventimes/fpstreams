"""Classify existing expressions for compilation and backend selection."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum

from fpstreams.core.expressions.row import RowExpr
from fpstreams.core.expressions.row_ir import PythonUDF, _children
from fpstreams.core.expressions.scalar import Expr, FExpr


class Effect(StrEnum):
    """Whether evaluation is pure, may raise, or invokes a Python callback."""

    MAY_RAISE = "may_raise"
    PYTHON_CALLBACK = "python_callback"


class ExpressionSource(StrEnum):
    """Public expression family retained by the compiler."""

    INTEGER = "integer"
    FLOAT = "float"
    ROW = "row"
    SELECTOR = "selector"
    CALLBACK = "callback"


@dataclass(frozen=True, slots=True)
class LoweredExpression:
    """Carry the expression root and the two classifications used by compilation."""

    root: object
    effect: Effect
    source: ExpressionSource


def _row_effect(root: object) -> Effect:
    """Find a Python UDF barrier iteratively without evaluating the expression tree."""
    stack = [root]
    seen: set[int] = set()
    while stack:
        node = stack.pop()
        identity = id(node)
        if identity in seen:
            continue
        seen.add(identity)
        if isinstance(node, PythonUDF):
            return Effect.PYTHON_CALLBACK
        stack.extend(_children(node))
    return Effect.MAY_RAISE


def lower_expression(value: object) -> LoweredExpression:
    """Classify an existing public expression without invoking user code."""
    if isinstance(value, Expr):
        return LoweredExpression(value, Effect.MAY_RAISE, ExpressionSource.INTEGER)
    if isinstance(value, FExpr):
        return LoweredExpression(value, Effect.MAY_RAISE, ExpressionSource.FLOAT)
    if isinstance(value, RowExpr):
        return LoweredExpression(
            value._node,
            _row_effect(value._node),
            ExpressionSource.ROW,
        )
    if isinstance(value, (str, int)):
        return LoweredExpression(value, Effect.MAY_RAISE, ExpressionSource.SELECTOR)
    if callable(value):
        return LoweredExpression(value, Effect.PYTHON_CALLBACK, ExpressionSource.CALLBACK)
    raise TypeError(f"unsupported expression: {type(value).__name__}")
