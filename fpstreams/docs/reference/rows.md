# Rows

`Rows[T]` adds record operations to a lazy Flow: field selection, joins,
grouping, reshaping, and record I/O.

Enter it with `flow(source).rows()`, construct it with `rows(source)`, or use one
of the adapter factories. A Rows view shares its Flow's plan and source
ownership; it does not inspect the source or make a one-shot input reusable.

## Inspect field inputs (2.5.0)

The source version supports static field dependencies through the existing
explanation object. It inspects the logical plan without opening the source:

```python
from fpstreams import col, rows

query = rows([{"price": 4, "tax": 2}]).with_columns(
    total=col("price") + col("tax")
).select("total")
metadata = query.explain().to_dict(include_field_dependencies=True)["field_dependencies"]
assert metadata["fields"]["total"] == [
    {"source": "source_0", "field": "price"},
    {"source": "source_0", "field": "tax"},
]
```

Unknown dependencies are `None`; an empty list means no declared field input.
This is logical field metadata. It does not trace individual records or permit
operator reordering. See [static field dependencies](../user-guide/execution-reports.md#static-field-dependencies-250)
and the [plan dictionary reference](../user-guide/execution-reports.md#plan-dictionary-reference-250).

## Entering and leaving Rows

Nonconflicting record methods can be called directly on Flow. `select()`,
`with_columns()`, `rename()`, `cast()`, `fill_nulls()`, `drop_nulls()`,
`explode()`, `unnest()`, `unpivot()`, and `pivot()` return Rows, while
`group_by()` returns GroupedRows.

Four relation-building names already have Flow meanings. Use `.rows()` before
them when you intend these relational forms:

| Flow call | Flow meaning | Explicit Rows call | Rows meaning |
| --- | --- | --- | --- |
| `drop(count)` | Skip leading items | `rows().drop(*columns)` | Remove record fields |
| `join(separator)` | Join string representations | `rows().join(other, ...)` | Relational join |
| `aggregate(...)` | Execute and return a dictionary | `rows().aggregate(...)` | Build a lazy one-row relation |
| `where(predicate)` | Alias of `filter` | `rows().where(predicate, **equalities)` | Filter records, including field equalities |

Flow also has same-named output methods. Enter `.rows()` before `to_csv()`,
`to_pandas()`, or `to_df()` when you need the record writer or Rows-specific
materialization options.

`Rows.map()` and `Rows.flat_map()` return Flow because their result may no
longer be record-shaped. If they do emit records, calling a nonconflicting record
method enters Rows again.

`Rows.to_flow()` returns the exact underlying Flow without adding an operation or
copying data. `Rows.explain()` delegates to that Flow and does not consume the
source, so relational plans can be inspected without using private attributes.

`Rows.concat(*sources)` drains each source in order and stays lazy. It preserves
records exactly as received; unlike a dataframe union, it does not align fields,
fill missing columns, or infer a common dtype.

## Creating rows

| Call | Source |
| --- | --- |
| `rows(source)` | Records, a `Flow`, supported tabular objects, or standard tabular-protocol providers |
| `rows.from_csv(path)` | Compatible CSV rows from a path, text handle, or opener |
| `rows.scan_csv(path)` | Typed, streaming Arrow CSV batches |
| `rows.from_jsonl(path)` | JSON objects from a path, text/binary handle, or opener |
| `rows.from_arrow(source)` | An Arrow `Table`, `RecordBatch`, `RecordBatchReader`, or `__arrow_c_stream__` provider |
| `rows.from_columns(columns)` | Equal-length named columns retained as an Arrow table |
| `rows.from_numpy(array, columns=...)` | An explicit two-dimensional array converted lazily to named records |
| `rows.from_dataframe(frame)` | The dataframe interchange protocol |
| `rows.from_polars(frame)` | A Polars `DataFrame` or `LazyFrame` |
| `rows.from_parquet(source)` | Parquet data with optional projection and filtering |
| `rows.from_db(connect, query)` | A DB-API query using a connection factory |
| `rows.from_sqlite(database, query)` | A SQLite query |

Path, opener, and database adapters open their resources only when the pipeline executes.
An already-open CSV or JSONL handle is caller-owned and one-shot; fpstreams neither rewinds nor
closes it. A zero-argument opener is replayable, and fpstreams closes each handle it returns.
Dataframe interchange conversion and Polars LazyFrame collection are also
deferred. An Arrow C stream provider is the exception: its stream is imported
once at construction and treated as one-shot. Adapter docstrings list the exact
options and return types.

Use `from_csv()` when Python `csv.DictReader` compatibility and string-valued
cells matter. Use `scan_csv()` for typed inference and wide analytical scans.
Query projection follows conversion of every caller-visible CSV column. A
`select()` query still reports conversion errors in columns it does not return.
Pass `ConvertOptions(include_columns=[...])` explicitly to restrict which columns
the CSV reader converts. Arrow's incremental reader is single-threaded and
freezes inferred types after its first byte block, so pass `ReadOptions` or
`ConvertOptions.column_types` when the default inference is not appropriate.

The primary `flow(source)` entry automatically recognizes PyArrow, pandas, and
Polars objects and standard `__arrow_c_stream__` or `__dataframe__` providers.
`rows(source)` uses the same dispatch path, including Arrow priority for an
object that implements both protocols. The named factories remain useful when
you want to make the adapter or its options explicit.
`flow.scan_csv()` and `flow.from_parquet()` return Flow, while the corresponding
Rows factories return the explicit relational view.

## Bounded JSONL and spreadsheet-safe CSV

`rows.from_jsonl()` limits each physical line to 8 MiB by default. An oversized
record raises `BufferLimitError` before JSON parsing; binary inputs are checked
before decoding as well. Adjust the limit with `max_record_bytes`; use `None`
only when unlimited records from a trusted local file are intentional.

CSV writers preserve raw cells by default. Use
`to_csv(..., spreadsheet_safe=True)` for untrusted text that will be opened in a
spreadsheet. A string whose first non-whitespace character is `=`, `+`, `-`, or
`@` receives a leading single quote. Non-string values are unchanged. CSV and
JSON/JSONL writers return `None`.

Since 2.2.0, this protection also covers header cells without changing
the keys used to read records. `to_csv()` and `to_jsonl()` also accept `atomic=True`
and `if_exists="error"`; a failed export preserves the old file. `to_jsonl(default=...)`
can serialize dates or other custom values. These additions were introduced in 2.2.0; see
[file output](io.md#atomic-flow-file-output-current-source) for examples and limits.

Rows `to_csv()` is the record writer and exposes `fieldnames`, `include_header`,
and `extrasaction`. Flow `to_csv()` instead writes arbitrary items and accepts an
optional `header`.

## Column collection and custom iteration (2.5.0) {#custom-row-iteration}

`to_columns()` collects fields in encounter order and fills missing cells with
`None`:

```python
from fpstreams import rows

assert rows([{"b": 1}, {"a": 2}]).to_columns() == {
    "b": [1, None],
    "a": [None, 2],
}
```

In the current source checkout, custom Rows or Flow iteration remains
authoritative. `to_columns()` closes the iterator it opens on normal completion
or conversion failure. A conversion error remains primary if closing also
fails; the cleanup error is attached as a note. A close failure without a
conversion error is propagated. This custom-iterator close fix is included in 2.5.0
and is not included in the 2.4.1 package.

## Arrow and dataframe output

Rows accepts Arrow inputs and can also produce Arrow and dataframe outputs:

- `arrow_batches()` emits bounded PyArrow RecordBatches lazily;
- `to_arrow()` materializes a PyArrow Table;
- `__arrow_c_stream__()` exports the standard Arrow PyCapsule stream protocol;
- `to_pandas()` and `to_polars()` materialize their respective dataframe types;
- `to_parquet()` writes bounded row groups and publishes the local file
  atomically.

Direct retained Arrow sources can reuse native batches. Joins and aggregates are
evaluated first because their output has no equivalent linear source view.

In the 2.5.0 source, `arrow_batches(schema=None)` and explicit-schema calls
both respect custom Rows/Flow iteration. The native-path decision is made when
consumption starts, so an iteration method changed after construction but before
consumption is observed. Unmodified native inputs can still reuse buffers;
custom iteration uses the existing bounded row-to-batch conversion. Without a
schema, the first output batch determines the schema for later batches.

```python
from contextlib import closing
import pyarrow as pa
from fpstreams import Rows, rows


class AdjustedRows(Rows):
    def __iter__(self):
        with closing(super().__iter__()) as values:
            for row in values:
                yield {"value": row["value"] + 10}


table = pa.table({"value": [1, 2, 3]})
source = AdjustedRows(rows.from_arrow(table).to_flow())
for schema in (None, table.schema):
    batches = source.arrow_batches(batch_size=2, schema=schema).to_list()
    assert [batch.num_rows for batch in batches] == [2, 1]
    assert pa.Table.from_batches(batches).to_pylist() == [
        {"value": 11}, {"value": 12}, {"value": 13},
    ]
```

Terminal consumption closes owned iterators on exhaustion, failure, or short
circuit. When manually iterating batches, close the returned iterator on early
exit. A custom iterator must also close any iterator it opens itself, as in the
`closing` block above. The default-schema iteration fix is included in 2.5.0.

## Record transformations

`rename(a="x", b="y")` renames both top-level fields; names absent from a
record are ignored. A destination that duplicates another output field raises
`ValueError` when that record is consumed.

For ordinary Python dictionary rows, `with_columns()` makes a shallow top-level
copy: existing nested values retain their identities. For dataclass rows it
uses `dataclasses.asdict()`, which recursively copies values and can propagate
copy errors. Computed selectors read the original row, not earlier additions in
the same call. Other row types and columnar adapters may have different
conversion behavior.

Dotted string selectors split at each dot. Use expression indexing for a list
index or a literal key containing a dot:

```python
from fpstreams import col, rows

record = {"items": [{"id": 42}], "a": {"d.e": 7}}
assert rows([record]).select(
    first=col("items")[0]["id"], dotted=col("a")["d.e"]
).to_list() == [{"first": 42, "dotted": 7}]
```

## Nulls, missing fields, and NaN

In ordinary Python row comparisons, `col("x") == None` matches a present
`None`, and `col("x").isin([1, 2, None])` includes `None`. This differs from
SQL's three-valued null comparisons. A missing `x` raises `SelectionError` in
these expressions. Explicit dataset filters supplied to an adapter follow that
adapter's semantics; do not assume a Python expression and an external filter
use the same null rules.

`Rows.fill_nulls(x=value)` fills both a missing `x` and a present `None`;
`col("x").fill_null(value)` first selects `x`, so a missing field raises
`SelectionError`. `fillna` and `dropna` are aliases of `fill_nulls` and
`drop_nulls`: for ordinary Python rows they handle `None`, not floating-point
NaN. Unlike pandas' similarly named methods, these aliases do not treat NaN as
missing.

In ordinary in-memory joins, `None` keys match one another. In a left join, a
right-hand field whose value is `None` cannot by itself distinguish a matching
row containing `None` from an unmatched row padded with `None`; retain a known
non-null right-side marker when that distinction matters.

For ordinary Python dictionary rows, grouping and joining NaN keys can depend on
object identity: repeated use of one NaN object can match, while distinct NaN
objects do not. Arrow and Polars adapters can materialize separate Python NaN
objects, so grouping after conversion may differ. These examples describe
Python row behavior and conversions, not a guarantee for every source, backend,
or NaN type.

## Safer joins

A duplicate lookup key can multiply records without warning. Declare the
relationship you expect when duplicates would indicate bad data:

In the 2.5.0 in-memory Python join path, errors from a key's custom hash or equality operation
propagate unchanged. Unhashable keys raise `TypeError`.

```python
customers = [
    {"customer_id": 1, "name": "Ada"},
    {"customer_id": 2, "name": "Lin"},
]

enriched = (
    rows(orders)
    .join(
        customers,
        on="customer_id",
        how="left",
        validate="m:1",
    )
    .to_list()
)
```

This many-to-one join permits several orders per customer and requires unique
customer keys. Use `1:m` for a unique left side, `1:1` when both sides must
be unique, or `m:m` to permit duplicates on both sides. Partitioned joins use
the same checks, and errors name the duplicate side and key.

In the ordinary in-memory path, inner, left, semi, and anti joins index the
entire right input before reading the left; even an empty left input or a
downstream `take(1)` does not avoid that right-side read. The right input must
therefore be finite for these operations to produce output. Semi and anti joins
retain qualifying left records, including duplicates. Ordinary right and full
joins materialize both sides. Spill and other execution paths have their own
resource behavior.

Partitioning is governed by `SpillLimits`. Its defaults are:

| Limit | Default |
| --- | ---: |
| Rows in one loaded partition | 100,000 |
| Serialized bytes in one loaded partition | 64 MiB |
| Matches for one join key | 100,000 |
| Total output rows | 1,000,000 |
| Recursive repartition levels | 3 |

Oversized partitions are repartitioned with a new deterministic salt. If skew
still exceeds the configured depth, or match, group-state, or output expansion
exceeds another limit, the operation raises `BufferLimitError` before loading an
unbounded bucket. Temporary files are removed. Pass a custom `SpillLimits` to
`join(..., partitions=..., limits=...)` or `group_by(...).spill(limits=...)`.

Highly skewed or many-to-many input may exceed these limits even with spill
enabled.

## Null filtering and lookup failures (2.5.0)

The `missing` argument is a source-candidate addition and is not in 2.4.1.
For `drop_nulls()`, the default `missing="legacy"` treats missing selected fields
as `None`. A custom callable selector's `SelectionError` propagates unchanged. For a `RowExpr`,
errors raised by `map()` callbacks and directly supplied evaluators also
propagate, while missing generated fields are treated as `None`. Attribute
lookup `TypeError` is preserved as a `SelectionError` with its original cause;
an attribute getter's own `SelectionError` propagates unchanged. This applies
to string field and path lookups as well. A `RowExpr` subclass that overrides
`__call__` is treated as a user callback. Errors from overloaded operators
propagate, including nested expression failures. Attribute `AttributeError` and
`KeyError` raised inside a mapping lookup may remain indistinguishable from a
missing field. This compatibility policy cannot validate arbitrary row protocols.

Use `missing="raise"` to propagate every selected lookup failure. `None` remains
null and `how="any"` / `how="all"` retain their left-to-right short circuiting,
so a later selector may never run. String and generated `RowExpr` lookups keep
their usual `SelectionError` and original exception in `__cause__`; explicit
callables propagate the exception object they raise. This policy disables the
direct-field optimization that treats missing keys as null. With no selectors,
both policies inspect the record's values as before.

To migrate a custom protocol, supply a callable that returns `None` for its
explicit absence signal and lets other failures propagate. For example, assume
`record.lookup("value")` raises the protocol's `AbsentField` only for absence.

```python
def optional_value(record):
    try:
        return record.lookup("value")
    except AbsentField:
        return None


clean = rows(records).drop_nulls(optional_value, missing="raise")
```

An internal `AttributeError` or `KeyError` then propagates unchanged. If the
protocol uses the same exception for absence and internal failure, the callable
must use another reliable signal supplied by that protocol. `missing="raise"`
does not infer the difference. Existing calls keep `missing="legacy"` behavior;
migration is opt-in. Each reached selector is called once per row.

## Methods

::: fpstreams.Rows
    options:
      members_order: source
      show_root_heading: true
      show_source: false

## GroupedRows

`group_by()` returns a grouped plan. Call `aggregate()` directly, or call
`spill()` first to use partitioned temporary storage.

Ordinary Python grouping is global, not adjacent: keys in separated rows can
belong to the same group. In ordinary dictionary-row samples a `None` key is
kept, while a missing selected key raises `SelectionError`. `group_by_sorted()`
instead groups adjacent ascending keys and applies the constraints below.

In the 2.5.0 in-memory Python grouping path, errors from a key's custom hash or equality
operation propagate unchanged. Unhashable keys raise `TypeError`.

Since 2.2.0, Python grouping uses the current selector if a source
or callback changes its code or closure. The previous field shortcut could keep
using an old field and merge distinct groups.

Grouping with one collector also uses the current `step` after truth-testing a
custom `done` result. Temporary states and unused keys are released at the same
points as in the general collector path, including when the output iterator is
closed early. Release callbacks can therefore affect the next row or finisher as
expected.

::: fpstreams.data.tabular.GroupedRows
    options:
      members_order: source
      show_root_heading: true
      show_source: false

## Grouping sorted records {#grouping-sorted-records-current-source}

`group_by_sorted()` uses the same key names and `.aggregate()` API as `group_by()`.
The input must already be ascending by exact builtin int, str, bytes, or nonempty
flat tuple keys with a fixed type at each position. It checks consumed rows and
one row of lookahead; an unordered or unsupported key raises during consumption.

```python
from fpstreams import agg, flow

result = (
    flow([{"region": "eu", "amount": 2}, {"region": "eu", "amount": 3}])
    .rows().group_by_sorted("region").aggregate(total=agg.sum("amount"))
    .to_list()
)
assert result == [{"region": "eu", "total": 5}]
```

Added in 2.2.0. It buffers no
complete group. Aggregators that collect values still grow their own state;
`.spill()` raises `ValueError` in this mode. Ordinary `group_by()` is unchanged.

## Joining sorted records {#joining-sorted-records-current-source}

`join_sorted(other, on=..., how="inner", validate="m:m")` accepts ascending
inputs and supports inner, left, semi, and anti joins. It preserves left order
and the order of matching right records. Both sides must contain records,
including semi and anti joins. The supported key types are the same as
`group_by_sorted()`.

The keyword-only budgets are `max_right_group_rows=100_000`,
`max_matches_per_left=100_000`, and `max_output_rows=1_000_000`. Each must be a
positive integer. Exceeding a budget raises `BufferLimitError`; already yielded
rows remain yielded. Semi joins enumerate at most one match per left row;
anti output does not count as a match. The right-group limit applies to every mode.

Inner and left joins take the right column list from the first right record.
Later records may omit columns but cannot introduce new ones. This restriction
allows output to start without scanning the entire right source. Suffixes and
shared key columns follow ordinary `join()` rules. Validation supports m:m,
m:1, 1:m, and 1:1, and checks the consumed prefix. Neither method infers sorting
or changes ordinary `join()` execution. This API was added in 2.2.0.

Like `merge_sorted()`, a sorted join acquires source iterators in its composed
branches before pulling rows. It rejects iterator aliases and closes acquired
iterators once; source-opening callbacks therefore run before key callbacks.
Before emitting a match, it buffers the matching right key group and may read
the first row of the next group. A short-circuited consumer only checks ordering
and cardinality for the rows actually consumed, including any lookahead.
