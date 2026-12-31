"""Fixed-layout state programs for existing collectors."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from fpstreams.core.collecting._collector_base import (
    Collector,
    CollectorItems,
    _never_done,
)


@dataclass(frozen=True, slots=True)
class CollectorLayout:
    """Immutable collector names and instances in observable declaration order."""

    names: tuple[str, ...]
    collectors: tuple[Collector[Any, Any, Any], ...]


@dataclass(slots=True)
class CollectorState:
    """Mutable indexed values and completion flags for one program invocation."""

    values: list[Any]
    completed: list[bool]


@dataclass(frozen=True, slots=True)
class CollectorProgram:
    """Reusable compiled collector layout with array-indexed execution."""

    layout: CollectorLayout
    single: bool

    def initialize(self) -> CollectorState:
        """Create independent indexed states and cache their initial completion flags."""
        values = [collector.initializer() for collector in self.layout.collectors]
        # Cache completion with each newly created state. The hot step path can then
        # trust this bit instead of calling an arbitrary predicate twice per input.
        completed = [
            collector.done(value) if collector.done is not _never_done else False
            for collector, value in zip(self.layout.collectors, values, strict=True)
        ]
        return CollectorState(values, completed)

    def step(self, state: CollectorState, value: Any) -> None:
        """Offer one value to unfinished collectors in declaration order."""
        if self.single:
            collector = self.layout.collectors[0]
            if collector.done is not _never_done and state.completed[0]:
                return
            state.values[0] = collector.step(state.values[0], value)
            if collector.done is not _never_done:
                state.completed[0] = collector.done(state.values[0])
            return

        values = state.values
        completed = state.completed
        for index, collector in enumerate(self.layout.collectors):
            if collector.done is not _never_done and completed[index]:
                continue
            values[index] = collector.step(values[index], value)
            if collector.done is not _never_done:
                completed[index] = collector.done(values[index])

    def done(self, state: CollectorState) -> bool:
        """Return whether each collector has completed at its current indexed state."""
        return all(state.completed)

    def finish(self, state: CollectorState) -> dict[str, Any]:
        """Finish every state in fixed declaration order."""
        return {
            name: collector.finish(state.values[index])
            for index, (name, collector) in enumerate(
                zip(self.layout.names, self.layout.collectors, strict=True)
            )
        }

    def merge(self, left: CollectorState, right: CollectorState) -> None:
        """Validate combiners before callbacks and publish returned values together.

        A user combiner may mutate its arguments; those mutations cannot be rolled back if a
        later callback fails. Recheck each live combiner when its turn arrives.
        """
        for name, collector in zip(self.layout.names, self.layout.collectors, strict=True):
            if collector.combine is None:
                raise ValueError(f"collector {name!r} is not mergeable")
        merged: list[Any] = []
        for name, collector, left_value, right_value in zip(
            self.layout.names,
            self.layout.collectors,
            left.values,
            right.values,
            strict=True,
        ):
            if collector.combine is None:
                raise ValueError(f"collector {name!r} is not mergeable")
            merged.append(collector.combine(left_value, right_value))
        left.values[:] = merged
        left.completed[:] = [
            collector.done(value) if collector.done is not _never_done else False
            for collector, value in zip(self.layout.collectors, merged, strict=True)
        ]


def compile_collectors(items: CollectorItems) -> CollectorProgram:
    """Freeze already validated collector items into an immutable array layout."""
    layout = CollectorLayout(
        tuple(name for name, _collector in items),
        tuple(collector for _, collector in items),
    )
    single = len(items) == 1
    return CollectorProgram(layout, single)


def _consume_collector_program(
    iterator: Any,
    program: CollectorProgram,
    state: CollectorState,
) -> None:
    """Advance an initialized state until all lanes finish or input is exhausted."""
    while not program.done(state):
        try:
            value = next(iterator)
        except StopIteration:
            break
        program.step(state, value)


def consume_collector_program(
    values: Any,
    program: CollectorProgram,
    state: CollectorState,
) -> None:
    """Continue one initialized program and close its input before returning."""
    iterator = iter(values)
    # Import lazily to keep the collecting leaf independent during module initialization.
    from fpstreams.engine.runtime.ownership.iterators import closing_iterators

    with closing_iterators((iterator,)):
        _consume_collector_program(iterator, program, state)


def finish_collector_program(
    values: Any,
    program: CollectorProgram,
    state: CollectorState,
) -> dict[str, Any]:
    """Continue one initialized program, close its input, and apply live finishers."""
    consume_collector_program(values, program, state)
    return program.finish(state)


def run_collector_program(values: Any, program: CollectorProgram) -> dict[str, Any]:
    """Run a program in one pass and close an iterator at its existing semantic boundary."""
    return finish_collector_program(values, program, program.initialize())
