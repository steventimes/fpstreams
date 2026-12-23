"""Validate record I/O options and manage owned output files."""

from __future__ import annotations

import operator
import os
import tempfile
from collections.abc import Generator, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Literal, TextIO

_SPREADSHEET_PREFIXES = frozenset({"=", "+", "-", "@"})


def spreadsheet_safe_cell(value: Any) -> Any:
    """Prefix formula-like strings with an apostrophe and leave other values unchanged.

    Detection ignores leading whitespace and treats strings beginning with ``=``, ``+``,
    ``-``, or ``@`` as potentially executable spreadsheet formulas. The apostrophe is added
    before the original string, preserving its whitespace and content.
    """
    if isinstance(value, str) and value.lstrip()[:1] in _SPREADSHEET_PREFIXES:
        return f"'{value}"
    return value


def validate_max_record_bytes(value: int | None) -> int | None:
    """Return a positive integer record limit, or preserve an unlimited `None` value.

    Objects implementing the integer index protocol are normalized to `int`. Non-integer
    values raise `TypeError`, and zero or negative limits raise `ValueError` immediately so a
    lazy source cannot defer configuration errors until iteration.
    """
    if value is None:
        return None
    try:
        limit = operator.index(value)
    except TypeError:
        raise TypeError("max_record_bytes must be an integer or None") from None
    if limit <= 0:
        raise ValueError("max_record_bytes must be greater than zero")
    return limit


@contextmanager
def _closing_output_writer(writer: TextIO) -> Generator[TextIO, None, None]:
    """Close an owned text writer while retaining any active export failure."""
    from fpstreams.engine.runtime.ownership.iterators import closing_iterators

    with closing_iterators((writer,)):
        yield writer


@contextmanager
def atomic_output_path(
    target: str | os.PathLike[str], *, if_exists: Literal["replace", "error"]
) -> Generator[Path, None, None]:
    """Publish a closed, same-directory temporary file without following symlinks.

    The caller owns the writer and must close it before leaving the context.
    This guarantees atomic visibility, not durability after a power failure.
    """
    from fpstreams.engine.runtime.ownership.resources import _add_cleanup_failure

    if if_exists not in {"replace", "error"}:
        raise ValueError("if_exists must be replace or error")
    destination = Path(target).absolute()
    if destination.is_symlink():
        raise ValueError("atomic output target must not be a symlink")
    if if_exists == "error" and destination.exists():
        raise FileExistsError(destination)
    descriptor, name = tempfile.mkstemp(
        prefix=f".{destination.name}.", suffix=".tmp", dir=destination.parent
    )
    temporary = Path(name)
    active_error: BaseException | None = None
    try:
        os.close(descriptor)
        yield temporary
        if if_exists == "error":
            os.link(temporary, destination)
        else:
            os.replace(temporary, destination)
    except BaseException as error:
        active_error = error
        raise
    finally:
        try:
            temporary.unlink(missing_ok=True)
        except BaseException as error:
            _add_cleanup_failure(active_error, [error])


def _paths_refer_to_same_file(
    left: str | os.PathLike[str], right: str | os.PathLike[str]
) -> bool:
    """Return whether two paths name one file, through aliases or hard links.

    Equal canonical paths match even before either file exists, so a missing
    source is reported instead of being created empty by a direct writer.
    ``samefile`` additionally catches hard links and case-insensitive aliases
    whose canonical spellings differ.
    """
    if os.path.realpath(left) == os.path.realpath(right):
        return True
    try:
        return os.path.samefile(left, right)
    except OSError:
        return False


def _identifiable_source_paths(logical_root: Any) -> Iterator[str | os.PathLike[str]]:
    """Yield file paths retained by direct sources in one logical pipeline tree.

    Only sources the pipeline itself retains are identifiable: path-backed
    CSV/JSONL/Arrow descriptors reached through unary, join, grouping, and
    merge nodes. Handles without a path name, opener callbacks, custom
    iterables, and sources nested inside user callbacks retain no path and
    yield nothing; callers must use ``atomic=True`` for those.
    """
    stack = [getattr(logical_root, "root", logical_root)]
    seen: set[int] = set()
    while stack:
        node = stack.pop()
        if node is None or id(node) in seen:
            continue
        seen.add(id(node))
        source = getattr(node, "source", None)
        descriptor = getattr(source, "native_data", None)
        source_path = getattr(descriptor, "source_path", None)
        if isinstance(source_path, (str, os.PathLike)):
            yield source_path
        for attribute in ("input", "left", "right"):
            child = getattr(node, attribute, None)
            if child is not None:
                stack.append(child)


def _resolve_output_atomic(
    target: str | os.PathLike[str],
    *,
    atomic: bool,
    if_exists: Literal["replace", "error"],
    logical_root: Any,
) -> bool:
    """Force atomic publication when the destination is an identifiable source file.

    A direct writer truncates its destination before reading the first row,
    so exporting a pipeline back onto its own source file would empty the
    input. Publishing through a same-directory temporary file instead reads
    the original to completion: success replaces it with the full result and
    failure preserves it. Unidentifiable sources keep the caller's choice.
    """
    if not atomic and if_exists != "replace":
        raise ValueError("if_exists requires atomic=True unless set to replace")
    if atomic:
        return True
    return any(
        _paths_refer_to_same_file(source_path, target)
        for source_path in _identifiable_source_paths(logical_root)
    )


@contextmanager
def output_path(
    target: str | os.PathLike[str],
    *,
    atomic: bool,
    if_exists: Literal["replace", "error"],
) -> Generator[str | os.PathLike[str], None, None]:
    """Choose explicit atomic publication or preserve the existing direct path."""
    if atomic:
        with atomic_output_path(target, if_exists=if_exists) as temporary:
            yield temporary
    else:
        if if_exists != "replace":
            raise ValueError("if_exists requires atomic=True unless set to replace")
        yield target
