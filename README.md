![fpstreams — Functional pipelines with adaptive single-machine execution.](https://raw.githubusercontent.com/steventimes/fpstreams/master/.github/readme/banner.svg)

# fpstreams

[Install](#install) · [Quick start](#quick-start) · [Guides](https://steventimes.github.io/fpstreams/) · [API reference](https://steventimes.github.io/fpstreams/reference/)

[![CI](https://github.com/steventimes/fpstreams/actions/workflows/ci.yml/badge.svg)](https://github.com/steventimes/fpstreams/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/fpstreams.svg)](https://pypi.org/project/fpstreams/)
[![Python](https://img.shields.io/pypi/pyversions/fpstreams.svg)](https://pypi.org/project/fpstreams/)
[![License: MIT](https://img.shields.io/badge/license-MIT-yellow.svg)](https://github.com/steventimes/fpstreams/blob/master/LICENSE)

fpstreams builds lazy pipelines for Python values, records, and asynchronous
inputs. The functional API keeps callbacks and encounter order visible. Its
single-machine engine selects Python, Rust, Arrow, or NumPy execution where the
source and operation contracts allow it.

Supported typed pipelines can use incremental I/O and external sort, grouping,
joining, and distinct. Eligibility depends on the input and operation. Working
memory is estimated for engine-managed state; it is not a process RSS limit.
Materializing terminals such as `to_list()` retain their complete result.

## Install

```bash
python -m pip install fpstreams
```

Python 3.11 or newer is required. Prebuilt wheels include the native extension.
Optional integrations are installed separately:

```bash
python -m pip install "fpstreams[arrow]"   # PyArrow and Parquet
python -m pip install "fpstreams[data]"    # NumPy, pandas, and PyArrow
python -m pip install "fpstreams[polars]"  # Polars and PyArrow
python -m pip install "fpstreams[async]"   # aiofiles file adapters
python -m pip install "fpstreams[all]"     # all optional runtime integrations
python -m pip install "fpstreams[test]"    # complete test dependencies
```

## Quick start

```python
from fpstreams import flow

result = flow([1, 2, 3]).filter(lambda value: value > 1).map(lambda value: value * 10).to_list()
assert result == [20, 30]
```

Transformations build a plan. Iteration or a terminal starts execution. `take`,
`first`, and related operations can stop a one-shot source early.

### Close an owned iterator

```python
from fpstreams import flow


def numbers():
    try:
        yield from range(10)
    finally:
        print("source closed")


result = flow(numbers()).filter(lambda value: value % 2 == 0).take(3).to_list()
print(result)
# source closed
# [0, 2, 4]
```

## Work with records

`flow()` enters a `Rows` view for record operations such as `select()` and
`group_by()`. Use `rows()` explicitly when a name already has a scalar Flow
meaning, such as relational `join()` or lazy `aggregate()`.

```python
from fpstreams import agg, col, flow

orders = [
    {"region": "eu", "status": "paid", "amount": 24},
    {"region": "us", "status": "paid", "amount": 20},
    {"region": "eu", "status": "cancelled", "amount": 99},
    {"region": "eu", "status": "paid", "amount": 24},
]

result = (
    flow(orders)
    .filter(col("status") == "paid")
    .group_by("region")
    .aggregate(orders=agg.count(), revenue=agg.sum("amount"))
    .sort_by("region")
    .to_list()
)
assert result == [
    {"region": "eu", "orders": 2, "revenue": 48},
    {"region": "us", "orders": 1, "revenue": 20},
]
```

Named aggregations share one source traversal. Supported primitive typed
sources can use adaptive external grouping; arbitrary collectors and opaque
callbacks retain their documented paths.

## Read and write Parquet

This example requires `fpstreams[arrow]` and an `accounts.parquet` file with
`id`, `status`, and `balance` columns. Direct field expressions can be pushed
toward supported Parquet readers.

```python
from fpstreams import col, flow

active = (
    flow.from_parquet("accounts.parquet", columns=["id", "status", "balance"])
    .filter(col("status") == "active")
    .select("id", "balance")
)
active.to_parquet("active-accounts.parquet")
```

CSV and JSONL readers and writers are available through `Rows`. A file sink can
consume a pipeline incrementally, while calls such as `to_list()` retain the
whole result. See the [I/O guide](https://steventimes.github.io/fpstreams/reference/io/)
for ownership and format details.

## Asynchronous pipelines

`map_async` accepts synchronous or asynchronous callbacks. `concurrency` limits
in-flight work, and `ordered=True` keeps source order.

```python
import asyncio
from fpstreams import aflow


async def fetch(value: int) -> int:
    await asyncio.sleep(0.01)
    return value * 10


async def main() -> None:
    result = await (
        aflow([1, 2, 3, 4])
        .map_async(fetch, concurrency=2, ordered=True)
        .filter(lambda value: value >= 20)
        .to_list()
    )
    print(result)
    # [20, 30, 40]


asyncio.run(main())
```

The pipeline closes owned async iterators and cancels tasks it created when it
stops or fails. Blocking callbacks still block the event loop.

## Execution and resource limits

The default `auto` engine chooses an eligible computational backend. The
physical strategy may stream, keep state in memory, or use temporary disk.
Inspect a plan with `explain()` and one execution with `run_with_report()`.

`QueryLimits.max_working_memory_bytes` sets an upper bound for estimated
engine-managed working state in supported operators. `QueryLimits.max_spill_bytes` limits temporary
storage retained by a query. Neither setting guarantees process RSS or global
filesystem capacity. Exact external execution also depends on supported key
and value domains, serialization, skew, and output limits.

```python
from fpstreams import QueryLimits, flow

records = [{"id": 1}, {"id": 2}]
query = flow(records).with_limits(
    QueryLimits(
        max_working_memory_bytes=256 * 1024 * 1024,
        max_spill_bytes=4 * 1024 * 1024 * 1024,
    )
)
```

Read the [execution guide](https://steventimes.github.io/fpstreams/user-guide/performance/)
for backend and memory behavior, and the [concepts guide](https://steventimes.github.io/fpstreams/user-guide/concepts/)
for laziness, source reuse, and materialization.

## Project scope

fpstreams targets functional, single-machine processing. It does not provide
distributed scheduling or distributed recovery. Native and columnar paths cover
specific operations; arbitrary Python callbacks remain supported without being
assumed pure, serializable, or parallelizable.

See the [documentation](https://steventimes.github.io/fpstreams/),
[changelog](https://github.com/steventimes/fpstreams/blob/master/CHANGELOG.md),
and [contributing guide](https://github.com/steventimes/fpstreams/blob/master/CONTRIBUTING.md).

## License

MIT. See [LICENSE](https://github.com/steventimes/fpstreams/blob/master/LICENSE).
