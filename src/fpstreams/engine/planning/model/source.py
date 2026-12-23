"""Own synchronous source openers and enforce their replayability contracts."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, replace
from threading import Lock
from typing import Any, Generic, TypeVar, cast

from fpstreams.engine.planning.model.semantics import (
    Cardinality,
    Replayability,
    StreamFacts,
    TerminationEvidence,
    facts_from_capabilities,
)
from fpstreams.errors import FlowConsumedError

T = TypeVar("T")
_SAFE_SIZED_TYPES = (list, tuple, range, str, bytes, dict, set, frozenset)
_NATIVE_SOURCE_TYPES = (list, tuple, range)
_NO_LIVE_SIZE = object()
_BUILTIN_LEN = len
_BUILTIN_TYPE = type


def _range_size(value: range) -> int:
    """Compute an exact range's cardinality beyond the platform's len() limit."""
    step = value.step
    distance = value.stop - value.start
    if step < 0:
        distance = -distance
        step = -step
    return max(0, (distance + step - 1) // step)


@dataclass(frozen=True, slots=True)
class SourceCapabilities:
    """Record whether a source is reiterable, its safe exact size, and its ordering."""

    reiterable: bool
    exact_size: int | None
    ordered: bool = True


class Source(Generic[T]):
    """Open a synchronous source while atomically enforcing one-shot consumption.

    The source also retains conservative semantic facts and, for supported containers, the
    original data needed to cross into a native execution engine without first opening Python
    iteration.
    """

    __slots__ = (
        "_claimed",
        "_factory",
        "_live_size_data",
        "_lock",
        "_native_data",
        "_retained_sequence_data",
        "capabilities",
        "facts",
    )

    def __init__(
        self,
        factory: Callable[[], Iterator[T]],
        capabilities: SourceCapabilities,
        native_data: Any = None,
        *,
        facts: StreamFacts | None = None,
        live_size_data: Any = _NO_LIVE_SIZE,
    ) -> None:
        """Store the opener and derive semantic facts when callers do not provide them."""
        self._factory = factory
        self._live_size_data = live_size_data
        self._retained_sequence_data: list[Any] | tuple[Any, ...] | range | None = None
        self.capabilities = capabilities
        self._claimed = False
        self._lock = Lock()
        self._native_data = native_data
        self.facts = facts or facts_from_capabilities(
            reiterable=capabilities.reiterable,
            exact_size=capabilities.exact_size,
            ordered=capabilities.ordered,
        )

    @classmethod
    def from_iterable(cls, value: Iterable[T]) -> Source[T]:
        """Describe an iterable, treating iterator instances as atomically claimed one-shots.

        Exact size is trusted only for built-in containers with side-effect-free ``len``;
        lists, tuples, and ranges are additionally retained as native-engine inputs.
        """
        value_type = _BUILTIN_TYPE(value)
        # A custom metaclass can compare equal to a builtin without sharing its layout.
        safely_sized = (
            _BUILTIN_TYPE(value_type) is _BUILTIN_TYPE
            and value_type in _SAFE_SIZED_TYPES
        )
        native_sequence = safely_sized and value_type in _NATIVE_SOURCE_TYPES
        try:
            exact_size = len(cast(Any, value)) if safely_sized else None
        except OverflowError:
            if value_type is not range:
                raise
            exact_size = _range_size(cast(range, value))
        ordered = not isinstance(value, (set, frozenset))
        if not isinstance(value, Iterator):
            source = cls(
                lambda: iter(value),
                SourceCapabilities(
                    reiterable=True,
                    exact_size=exact_size,
                    ordered=ordered,
                ),
                native_data=value if native_sequence else None,
                live_size_data=value if safely_sized else _NO_LIVE_SIZE,
            )
            if native_sequence:
                source._retained_sequence_data = cast(
                    "list[Any] | tuple[Any, ...] | range",
                    value,
                )
            if not safely_sized:
                source.facts = replace(
                    source.facts, replayability=Replayability.UNKNOWN
                )
            return source
        iterator = iter(value)
        return cls(
            lambda: iterator,
            SourceCapabilities(reiterable=False, exact_size=exact_size),
        )

    def current_exact_size(self) -> int | None:
        """Return trusted cardinality, refreshing retained exact built-ins when mutable."""
        if self._live_size_data is not _NO_LIVE_SIZE:
            try:
                return len(self._live_size_data)
            except OverflowError:
                if _BUILTIN_TYPE(self._live_size_data) is not range:
                    raise
                return _range_size(self._live_size_data)
        return self.capabilities.exact_size

    def current_facts(self) -> StreamFacts:
        """Refresh cardinality facts for retained built-ins while preserving source semantics."""
        if self._live_size_data is _NO_LIVE_SIZE:
            return self.facts
        try:
            size = len(self._live_size_data)
        except OverflowError:
            if _BUILTIN_TYPE(self._live_size_data) is not range:
                raise
            size = _range_size(self._live_size_data)
        return replace(
            self.facts,
            termination=TerminationEvidence.PROVEN_FINITE,
            cardinality=Cardinality.exact(size),
        )

    def retained_sequence(self) -> list[Any] | tuple[Any, ...] | range | None:
        """Return an exact sequence retained by ``from_iterable``, if this source owns one."""
        retained = self._retained_sequence_data
        return retained if retained is self._native_data else None

    @property
    def native_data(self) -> Any:
        """Return retained metadata for an eligible native source adapter."""
        return self._native_data

    @native_data.setter
    def native_data(self, value: Any) -> None:
        """Replace native metadata without changing source-factory provenance."""
        self._native_data = value

    @classmethod
    def defer(
        cls, factory: Callable[[], Iterable[T]], *, facts: StreamFacts | None = None
    ) -> Source[T]:
        """Create a reopenable source whose factory is invoked for each evaluation."""
        return cls(
            lambda: iter(factory()),
            SourceCapabilities(reiterable=True, exact_size=None),
            facts=facts
            or facts_from_capabilities(
                reiterable=True,
                exact_size=None,
                ordered=True,
                reopenable=True,
            ),
        )

    def open(self) -> Iterator[T]:
        """Claim the source when necessary, then create its Python iterator."""
        self._claim()
        return self._factory()

    def _claim(self) -> None:
        """Atomically reject a second evaluation of a non-reiterable source."""
        if self.capabilities.reiterable:
            return
        with self._lock:
            if self._claimed:
                raise FlowConsumedError(
                    "This flow wraps a one-shot source that has already been consumed. "
                    "Use flow.defer(factory) to create a fresh source per evaluation."
                )
            self._claimed = True

    def open_native(self, expected_type: type[Any]) -> Any:
        """Claim and return retained native data after validating its expected container type."""
        native_data = self.native_data
        if not isinstance(native_data, expected_type):
            raise TypeError(
                f"source does not provide {expected_type.__name__} native data"
            )
        self._claim()
        return native_data


# Consumers can load lazily, so method provenance must be captured in this eager owner module.
