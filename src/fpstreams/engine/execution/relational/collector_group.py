"""First-seen grouping with live Collector state and iterator ownership."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from typing import Any

from fpstreams.core.collecting._collector_base import Aggregator, Collector, _never_done
from fpstreams.engine.execution.pipelines.sync_ops import close_iterators
from fpstreams.engine.physical.relational import GroupAggregatePhysicalNode
from fpstreams.engine.runtime._distinct import (
    dict_get,
    dict_set,
    reraise_key_type_error,
)


def _execute_single_collector_group(
    values: Iterator[Any],
    node: GroupAggregatePhysicalNode,
) -> Iterator[dict[str, Any]]:
    """Group one collector without one-element program states."""
    program = node.aggregations.collectors
    collector = program.layout.collectors[0]
    output_name = program.layout.names[0]
    initializer = collector.initializer
    step = collector.step
    done = collector.done
    groups: dict[Any, list[Any]] = {}
    multiple = len(node.keys) > 1
    iterator = iter(values)
    select_key = node.select_key
    active_error: BaseException | None = None
    try:
        for row in iterator:
            key = select_key(row)
            try:
                entry = dict_get(groups, key, None)
            except TypeError:
                reraise_key_type_error(key, "group_by keys must be hashable")
            if entry is None:
                state = initializer()
                entry = [key, state, done(state) if done is not _never_done else False]
                del state
                dict_set(groups, key, entry)
            if done is not _never_done and entry[2]:
                continue
            entry[1] = step(entry[1], row)
            if done is not _never_done:
                entry[2] = done(entry[1])
    except BaseException as error:
        active_error = error
        raise
    finally:
        close_iterators((iterator,), active_error=active_error)
    # Keep the input entry and items iterator lifetimes aligned with the general program.
    if not multiple:
        key_name = node.key_names[0]
        for _group_key, output_entry in groups.items():
            # Rebind the key before a live finisher so an unused input key is released
            # at the same point as in the general program.
            key = output_entry[0]
            result = {key_name: key}
            result[output_name] = collector.finish(output_entry[1])
            yield result
        return
    key_names = node.key_names
    for _group_key, output_entry in groups.items():
        key = output_entry[0]
        result = dict(zip(key_names, key, strict=True))
        result[output_name] = collector.finish(output_entry[1])
        yield result


def execute_collector_group(
    values: Iterator[Any],
    node: GroupAggregatePhysicalNode,
    execution_unsafe: Callable[[], bool],
) -> Iterator[dict[str, Any]]:
    """Run collector lifecycles with compact first-seen group state."""
    program = node.aggregations.collectors
    if (
        program.single
        and not execution_unsafe()
        and type(program.layout.collectors[0]) in {Collector, Aggregator}
    ):
        yield from _execute_single_collector_group(values, node)
        return
    groups: dict[Any, tuple[Any, Any]] = {}
    multiple = len(node.keys) > 1
    iterator = iter(values)
    active_error: BaseException | None = None
    try:
        for row in iterator:
            key = node.select_key(row)
            try:
                entry = dict_get(groups, key, None)
            except TypeError:
                reraise_key_type_error(key, "group_by keys must be hashable")
            if entry is None:
                state = program.initialize()
                dict_set(groups, key, (key, state))
            else:
                _first, state = entry
            program.step(state, row)
    except BaseException as error:
        active_error = error
        raise
    finally:
        close_iterators((iterator,), active_error=active_error)
    for _group_key, (key, state) in groups.items():
        values_for_key = key if multiple else (key,)
        result = dict(zip(node.key_names, values_for_key, strict=True))
        result.update(program.finish(state))
        yield result
