# Performance and execution

Use `auto` first. It selects an eligible computational backend for the source,
operations, and terminal. The physical strategy may stream, retain operator
state, or use temporary files. These are separate decisions.

## Inspect the plan

```python
from fpstreams import flow, item

query = flow(range(1_000_000)).map(item * 3 + 1).filter(item % 2 == 0)
print(query.explain(terminal="sum"))
```

`explain()` reports planning decisions without consuming the source.
`run_with_report()` executes one supported terminal and reports its observed
outer route and query-owned resources. Neither report is a complete trace of
all internal kernels. Use a profiler for CPU use, process RSS, or allocations
owned by application callbacks.

## Keep source semantics visible

Lists and exact built-in containers can be replayed. Iterators and readers may
be one-shot. Do not materialize an iterator solely to make an optimization
eligible: the copy can dominate the operation and changes memory use. Use
`flow.defer(factory)` when each evaluation should open a fresh source.

Direct field selectors and expressions such as `item` and `col()` are
inspectable. The planner can lower supported forms. Arbitrary callbacks remain
Python operations, and their order, side effects, exceptions, and source
consumption remain observable.

## Lazy, incremental, and materializing operations

`map`, `filter`, and `take` can produce values incrementally. A file sink can
consume those values without collecting the complete output. Lazy evaluation
does not make every operator bounded-memory: sorting must observe all input,
and grouping or joining retains state for keys and matches.

`to_list()`, `to_tuple()`, and other container terminals retain their complete
result. `first()`, `find()`, `any()`, `all()`, and `take()` can stop early, but
only the consumed prefix is checked for source or callback errors.

Use one named `aggregate()` call for related statistics. Separate terminals
scan a reiterable source more than once and cannot independently consume the
same one-shot source.

## Tabular and columnar work

For CSV and Parquet, choose source columns explicitly when conversion of other
fields should not be part of the source contract. Supported direct projections
and structured predicates can be pushed toward readers or processed on Arrow
batches. A Python callback or unsupported expression can return execution to
row-oriented Python.

A RecordBatch slice can share a parent buffer. Keeping the slice alive can keep
the parent allocation alive as well. A smaller slice therefore does not prove
that the source memory was released. Python row conversion creates owned record
objects, while batch output can preserve columnar buffers when schema and
operations match.

## Working memory and temporary disk

`QueryLimits.max_working_memory_bytes` is an upper bound for estimated
engine-managed state. It is not a reservation and does not cap process RSS,
caller-owned input buffers, native allocations that are not accounted by the
operator, or arbitrary callback allocations. The default budget is selected
from environment memory information and adjusted during execution.

`QueryLimits.max_spill_bytes` optionally limits temporary bytes retained by a
query. Without an explicit limit, the query has no fpstreams disk ceiling; the
filesystem and its quota still apply. Disk accounting tracks owned files and
operator-specific database growth, not global free space or exact filesystem
block allocation.

Supported typed domains can adapt sorting, exact distinct, selected grouping,
and joins to available working memory. Eligibility depends on source facts,
selectors, aggregation state, key encoding, serialization, and join semantics.
A large input does not by itself guarantee external execution. Skew, an
indivisible state, output fan-out, open-file limits, partition limits, or disk
limits can stop an operation with a resource error.

```python
from fpstreams import QueryLimits, flow

records = [{"id": 1}, {"id": 2}]
query = flow(records).with_limits(
    QueryLimits(
        max_working_memory_bytes=256 * 1024 * 1024,
        max_spill_bytes=4 * 1024 * 1024 * 1024,
    )
)
ordered = query.sorted(key=lambda record: record["id"])
```

The explicit memory value is a ceiling. Runtime capacity can be lower, and
operators reserve room for their own workspace before allocating or spilling.

## Parallel maps

`map_parallel()` uses a bounded thread or process pool. `ordered=True` emits
source order; `ordered=False` emits completion order. Python threads do not
make CPU-bound Python callbacks run concurrently under ordinary GIL-enabled
CPython. Process callbacks must be importable and picklable.

A caller-owned `BoundedExecutor` can limit unfinished submissions shared by
several queries. This is a task-count limit, not a byte budget. Each query's
buffer can still retain inputs and completed results, so choose it with payload
size and downstream consumption in mind.

## Batch boundaries

`map_batches()` groups a fixed number of inputs per callback.
`batch_by_size()` uses a caller-supplied size function and can also cap item
count. These operations change callback boundaries and may change observable
behavior. Their limits describe the payload or item count supplied by the user;
they do not measure total Python or process memory.

## Measure a complete query

Record the input shape, source replayability, optional backends, and terminal.
Compare results and encounter order before comparing time. Include planning,
source reads, conversion, output, and cleanup in the measurement. A lower
operator allocation or a selected native route does not establish a faster
application query.
