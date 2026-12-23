"""Lower canonical pair-wide RowExpr graphs to the shared native i64 program."""

from __future__ import annotations

import builtins
from typing import cast

from fpstreams.core.expressions.row import RowExpr
from fpstreams.core.expressions.row_eval import LazyRowEvaluator, cached_row_program
from fpstreams.core.expressions.row_ir import (
    Binary,
    Index,
    Literal as RowLiteral,
    Unary,
)
from fpstreams.core.expressions.scalar import _OPCODES

PairI64Program = tuple[tuple[int, int], ...]

_BUILTIN_ANY = builtins.any
_BUILTIN_FROZENSET = builtins.frozenset
_BUILTIN_INT: type[int] = builtins.int
_BUILTIN_LEN = builtins.len
_BUILTIN_REVERSED = builtins.reversed
_BUILTIN_STR: type[str] = builtins.str
_BUILTIN_TUPLE: type[tuple[object, ...]] = builtins.tuple
_BUILTIN_TYPE = builtins.type
_BUILTIN_ZIP = builtins.zip
_MAX_DEPTH = 128
_MAX_OCCURRENCES = 512
_I64_MIN = -(1 << 63)
_I64_MAX = (1 << 63) - 1
_PAIR_KEY_OPCODE = 19
_ADD_OPCODE = _OPCODES["add"]
_SUB_OPCODE = _OPCODES["sub"]
_MUL_OPCODE = _OPCODES["mul"]
_FLOORDIV_OPCODE = _OPCODES["floordiv"]
_MOD_OPCODE = _OPCODES["mod"]
_EQ_OPCODE = _OPCODES["eq"]
_NE_OPCODE = _OPCODES["ne"]
_LT_OPCODE = _OPCODES["lt"]
_LE_OPCODE = _OPCODES["le"]
_GT_OPCODE = _OPCODES["gt"]
_GE_OPCODE = _OPCODES["ge"]
_NEG_OPCODE = _OPCODES["neg"]
_NOT_OPCODE = _OPCODES["not"]
_ITEM_OPCODE = _OPCODES["item"]
_CONST_OPCODE = _OPCODES["const"]
def _binary_opcode(kind: str) -> int | None:
    """Return the closed native opcode for one exact pair binary kind."""
    match kind:
        case "+":
            return _ADD_OPCODE
        case "-":
            return _SUB_OPCODE
        case "*":
            return _MUL_OPCODE
        case "//":
            return _FLOORDIV_OPCODE
        case "%":
            return _MOD_OPCODE
        case "==":
            return _EQ_OPCODE
        case "!=":
            return _NE_OPCODE
        case "<":
            return _LT_OPCODE
        case "<=":
            return _LE_OPCODE
        case ">":
            return _GT_OPCODE
        case ">=":
            return _GE_OPCODE
        case _:
            return None


def _unary_opcode(kind: str) -> int | None:
    """Return the closed native opcode for one exact pair unary kind."""
    match kind:
        case "neg":
            return _NEG_OPCODE
        case "not":
            return _NOT_OPCODE
        case _:
            return None


_GROUP_ARITHMETIC_OPCODES = _BUILTIN_FROZENSET(
    {
        _PAIR_KEY_OPCODE,
        _ITEM_OPCODE,
        _CONST_OPCODE,
        _ADD_OPCODE,
        _SUB_OPCODE,
        _MUL_OPCODE,
        _FLOORDIV_OPCODE,
        _MOD_OPCODE,
        _NEG_OPCODE,
    }
)
_GROUP_COMPUTED_KEY_OPCODES = _BUILTIN_FROZENSET(
    {
        _ADD_OPCODE,
        _SUB_OPCODE,
        _MUL_OPCODE,
        _FLOORDIV_OPCODE,
        _NEG_OPCODE,
    }
)
def _row_evaluator(expression: object) -> LazyRowEvaluator | None:
    """Return the evaluator owned by one exact RowExpr."""
    if _BUILTIN_TYPE(expression) is not RowExpr:
        return None
    evaluator = cast(RowExpr, expression)._evaluate
    return evaluator if _BUILTIN_TYPE(evaluator) is LazyRowEvaluator else None


def pair_i64_row_expr_is_canonical(expression: object) -> bool:
    """Require an uncompiled closed expression for grouped lowering."""
    evaluator = _row_evaluator(expression)
    return evaluator is not None and evaluator._program is None


def pair_i64_row_filter_expr_is_canonical(expression: object) -> bool:
    """Require a fresh expression or a cached program whose graph remains current."""
    evaluator = _row_evaluator(expression)
    if evaluator is None:
        return False
    return evaluator._program is None or cached_row_program(evaluator) is evaluator._program


def _children(node: object) -> tuple[object, ...] | None:
    """Return children for the exact i64 subset without invoking user protocols."""
    node_type = _BUILTIN_TYPE(node)
    if node_type is Index:
        index = cast(Index, node).index
        return () if _BUILTIN_TYPE(index) is _BUILTIN_INT and index in (0, 1) else None
    if node_type is RowLiteral:
        value = cast(RowLiteral, node).value
        return (
            ()
            if _BUILTIN_TYPE(value) is _BUILTIN_INT and _I64_MIN <= value <= _I64_MAX
            else None
        )
    if node_type is Unary:
        unary = cast(Unary, node)
        return (
            (unary.operand,)
            if _BUILTIN_TYPE(unary.kind) is _BUILTIN_STR
            and _unary_opcode(unary.kind) is not None
            else None
        )
    if node_type is Binary:
        binary = cast(Binary, node)
        return (
            (binary.left, binary.right)
            if _BUILTIN_TYPE(binary.kind) is _BUILTIN_STR
            and _binary_opcode(binary.kind) is not None
            else None
        )
    return None


def lower_pair_i64_expression(  # noqa: C901 - iterative closed-IR compiler
    expression: object,
    *,
    require_pair_reference: bool = False,
    allow_cached_program: bool = False,
) -> PairI64Program | None:
    """Lower the closed pair-i64 RowExpr subset to native postfix instructions.

    Grouped expressions may be constant-only. Pair filters retain their historic
    requirement that a program actually reference one of the two input columns.
    """
    eligible = (
        pair_i64_row_filter_expr_is_canonical(expression)
        if allow_cached_program
        else pair_i64_row_expr_is_canonical(expression)
    )
    if not eligible:
        return None
    row_expression: RowExpr = expression  # type: ignore[assignment]
    root = row_expression._node

    instructions: list[tuple[int, int]] = []
    references_pair = False
    occurrences = 0
    pending: list[tuple[object, int, bool]] = [(root, 1, False)]
    while pending:
        node, depth, visited = pending.pop()
        if not visited:
            occurrences += 1
            if depth > _MAX_DEPTH or occurrences > _MAX_OCCURRENCES:
                return None
            children = _children(node)
            if children is None:
                return None
            pending.append((node, depth, True))
            pending.extend(
                (child, depth + 1, False) for child in _BUILTIN_REVERSED(children)
            )
            continue
        node_type = _BUILTIN_TYPE(node)
        if node_type is Index:
            index = cast(Index, node).index
            references_pair = True
            opcode = _PAIR_KEY_OPCODE if index == 0 else _ITEM_OPCODE
            instructions.append((opcode, 0))
        elif node_type is RowLiteral:
            literal = cast(RowLiteral, node).value
            if _BUILTIN_TYPE(literal) is not _BUILTIN_INT:
                return None
            instructions.append((_CONST_OPCODE, literal))
        elif node_type is Unary:
            kind = cast(Unary, node).kind
            unary_opcode = (
                _unary_opcode(kind) if _BUILTIN_TYPE(kind) is _BUILTIN_STR else None
            )
            if unary_opcode is None:  # pragma: no cover - validated by _children
                return None
            instructions.append((unary_opcode, 0))
        else:
            kind = cast(Binary, node).kind
            binary_opcode = (
                _binary_opcode(kind) if _BUILTIN_TYPE(kind) is _BUILTIN_STR else None
            )
            if binary_opcode is None:  # pragma: no cover - validated by _children
                return None
            instructions.append((binary_opcode, 0))
    if require_pair_reference and not references_pair:
        return None
    return (*instructions,)


def lower_pair_i64_group_key(expression: object) -> PairI64Program | None:
    """Lower a computed integer key while excluding observable literal/leaf identity."""
    program = lower_pair_i64_expression(expression, require_pair_reference=True)
    if program is None or _BUILTIN_ANY(
        opcode not in _GROUP_ARITHMETIC_OPCODES for opcode, _ in program
    ):
        return None
    root_opcode = program[-1][0]
    if root_opcode in _GROUP_COMPUTED_KEY_OPCODES:
        return program
    # CPython may return the dividend object itself for exact-int modulo. The native kernel
    # can retain that identity only for this common, closed bucketization shape.
    if not (
        root_opcode == _MOD_OPCODE
        and _BUILTIN_LEN(program) == 3
        and program[0][0] in {_PAIR_KEY_OPCODE, _ITEM_OPCODE}
        and program[1][0] == _CONST_OPCODE
    ):
        return None
    return program


def lower_pair_i64_group_value(expression: object) -> PairI64Program | None:
    """Lower one pure arithmetic value program, including an exact-i64 constant."""
    program = lower_pair_i64_expression(expression)
    if program is None or _BUILTIN_ANY(
        opcode not in _GROUP_ARITHMETIC_OPCODES for opcode, _ in program
    ):
        return None
    return program


def lower_pair_i64_row_filter(expression: object) -> PairI64Program | None:
    """Lower a pair filter while preserving its established input-reference boundary."""
    return lower_pair_i64_expression(
        expression,
        require_pair_reference=True,
        allow_cached_program=True,
    )
