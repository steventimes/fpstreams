# fpstreams

fpstreams is a functional data-processing library with adaptive execution on a
single machine. `flow()` handles synchronous values and records. `aflow()`
handles asynchronous inputs and callbacks. `rows()` and `pairs()` provide
record-oriented and key/value operations.

## Start here

- [Getting started](user-guide/concepts.md): build, run, and reuse pipelines.
- [I/O reference](reference/io.md): CSV, JSONL, Arrow, Parquet, and database adapters.
- [Performance and execution](user-guide/performance.md): backend selection, incremental processing, memory estimates, and spill behavior.
- [Collectors and aggregators](reference/collecting.md): sequential collection, numerical state, and reducer laws.
- [Execution reports](user-guide/execution-reports.md): inspect planned routes and query-owned observations.
- [FAQ](faq.md): common questions and limitations.

## API reference

The [reference index](reference/index.md) links to public Flow, AsyncFlow,
Rows, Pairs, expression, and collection APIs. Reference pages document current
behavior; the [changelog](https://github.com/steventimes/fpstreams/blob/master/CHANGELOG.md)
contains release history.

## Execution model

Transformations are lazy, but lazy does not mean constant-memory. Operators
such as sort and group retain state. Supported typed paths can spill selected
state to temporary disk; arbitrary Python objects and callbacks do not
automatically qualify. A query memory limit covers estimated engine-managed
working state, not process RSS. Materializing terminals retain their results.

Backend selection and physical execution strategy are separate. A query may
use Python, Rust, Arrow, or NumPy kernels while streaming, materializing a
result, or using external storage where the operation supports it. See the
[execution guide](user-guide/performance.md) for the current boundaries.
