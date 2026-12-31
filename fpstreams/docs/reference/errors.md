# Errors and runtime values

The root-level pipeline errors listed below inherit from `FlowError`. Exceptions
raised by user callbacks, Python protocols, parsers, optional libraries, the
filesystem, and database drivers keep their original type unless an adapter
documents a more specific boundary. Some public subpackages define additional
errors for their own storage or runtime contracts.

## Error hierarchy

| Error | Raised when |
| --- | --- |
| `FlowError` | Base class for fpstreams operation errors |
| `FlowConsumedError` | A one-shot source is evaluated after it has already been consumed |
| `EmptyFlowError` | An element-requiring terminal such as `first()` receives no item |
| `SelectionError` | A field, index, path, or expression cannot select a value |
| `DuplicateKeyError` | An output field, JSON object key, pivot cell, or join suffix would be ambiguous |
| `NativeUnsupportedError` | A plan forced to `native` cannot be represented by the native engine |
| `BufferLimitError` | A configured record, buffer, partition, fan-out, or output budget is exceeded |

Catch the narrow error that your application can recover from. Catching
`FlowError` is useful at a pipeline boundary, but it does not include arbitrary
callback or third-party-library exceptions.

```python
from fpstreams import EmptyFlowError, flow

try:
    value = flow([]).first()
except EmptyFlowError:
    value = None
```

When an optional adapter is missing, install the extra named in its `ImportError`
message. A missing optional integration is not converted to `FlowError`.

## SpillLimits

`SpillLimits` sets hard limits for partitioned joins and grouping. These cover
partition size, matches per key, output rows, and repartition depth.

::: fpstreams.SpillLimits
    options:
      show_root_heading: true
      members: false

| Field | Default | Meaning |
| --- | ---: | --- |
| `max_partition_rows` | 100,000 | Maximum rows retained in one partition |
| `max_partition_bytes` | 64 MiB | Maximum estimated bytes in one partition |
| `max_matches_per_key` | 100,000 | Maximum total matched output rows for one join key, across all left rows sharing it |
| `max_output_rows` | 1,000,000 | Maximum total records emitted by the bounded operation |
| `max_repartition_depth` | 3 | Maximum recursive repartition attempts |

Limits must be positive integers except repartition depth, which may be zero.
Exceeding a limit raises `BufferLimitError` and triggers query cleanup.
`max_matches_per_key` counts every matched output row for a key across all left
rows. For example, two left rows matching two right rows under one key produce
four matches. A limit of 2 rejects that join even though each left row matches
twice. The limit is not per left row. Semi and anti joins emit at most one row per left
row and are bounded by `max_output_rows` instead, as are unmatched rows from
left, right, and full joins.

`QueryLimits.max_spill_bytes` optionally caps the current query's retained
temporary files. It includes simultaneous runs, partitions, and exact
membership storage; capacity returns when files or query-owned directories are
removed. The default `None` adds no query-level disk ceiling, while filesystem
quotas still apply. Framed runs are counted by encoded file bytes. SQLite
membership uses page-count limits and reconciles database file size at
transaction boundaries. This is a per-query temporary-file limit, not a
guarantee about global free space or filesystem block allocation.

`QueryLimits.max_working_memory_bytes` remains an estimated engine-managed
working-memory ceiling. It does not cap process RSS, caller-owned source
buffers, or arbitrary callback allocations.

## Shared executor budget {#shared-executor-budget}

`BoundedExecutor` wraps a caller-owned executor. Its limit counts unfinished
calls across every query using that wrapper, including calls already running.
Each query's `buffer` still bounds its retained futures and results. Closing
the wrapper leaves the underlying pool open.

::: fpstreams.BoundedExecutor
    options:
      show_root_heading: true
      members: true
      inherited_members: false

## File partitions {#file-partitions}

`FileCheckpoint` computes one output file per stable input partition and
processing version. See the [recovery recipe](../user-guide/analytics.md#resume-file-partitions)
for file ownership, retries, and storage requirements.

::: fpstreams.FileCheckpoint
    options:
      show_root_heading: true
      members: true

## SummaryStatistics

`flow(values).collect(Collectors.summarizing())` returns one mutable statistics
value containing count, sum, minimum, maximum, and a derived average.

::: fpstreams.SummaryStatistics
    options:
      show_root_heading: true
      members: true

Empty input is normalized to count and sum zero, minimum and maximum `0.0`, and
average `0.0`. `Flow.describe()` is a separate convenience terminal that returns
a dictionary and may include sample standard deviation for numeric input.

## Reducer laws

Parallel or tree reduction can change grouping. fpstreams does not infer that an
arbitrary function is associative, commutative, or has a valid identity. Reducer
metadata makes those requirements explicit.

::: fpstreams.Reducer
    options:
      show_root_heading: true
      members: true

::: fpstreams.ReducerLaws
    options:
      show_root_heading: true
      members: true

::: fpstreams.ReductionExplanation
    options:
      show_root_heading: true
      members: true

`ReducerLawError` reports a missing or contradicted law. `LawProvenance` records
whether a law was declared, derived, or verified according to the reducer API.

## Root error module

::: fpstreams.errors
    options:
      show_root_heading: false
      members: true
