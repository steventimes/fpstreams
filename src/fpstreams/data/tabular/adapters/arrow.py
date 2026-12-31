"""Arrow and Parquet adapters with bounded streaming buffers."""

from __future__ import annotations

import os
import sys
import tempfile
from collections.abc import Callable, Generator, Iterable, Iterator, Mapping
from contextlib import contextmanager
from importlib import import_module
from itertools import islice
from pathlib import Path
from types import FunctionType
from typing import Any, TypeAlias, cast

from fpstreams.data.tabular._sizes import positive_size
from fpstreams.engine.planning.backends.arrow.source import (
    ArrowBatchSource,
    ArrowScanRequest,
    RangePredicate,
    batch_to_rows as batch_to_rows,
)
from fpstreams.engine.planning.model.semantics import facts_from_capabilities
from fpstreams.engine.planning.model.source import (
    Source,
    SourceCapabilities,
)
from fpstreams.engine.runtime.memory import current_query_memory
from fpstreams.engine.runtime.ownership.resources import _add_cleanup_failure
from fpstreams.errors import DuplicateKeyError

RecordConverter: TypeAlias = Callable[[Any], Mapping[str, Any]]
_MAX_PARQUET_PRUNING_PROBE_ROW_GROUPS = 512
_MAX_PARQUET_PRUNING_PROBE_FRAGMENTS = 512
_PARQUET_METADATA_COUNT_TOKEN = object()
_PARQUET_METADATA_COUNT_MARKER = "__fpstreams_guarded_parquet_metadata_count__"


def _arrow_modules() -> tuple[Any, Any, Any]:
    """Import the optional PyArrow modules or raise the installation-specific error."""
    try:
        pa = cast(Any, import_module("pyarrow"))
        dataset = cast(Any, import_module("pyarrow.dataset"))
        parquet = cast(Any, import_module("pyarrow.parquet"))
    except ModuleNotFoundError as error:
        if error.name == "pyarrow" or (error.name or "").startswith("pyarrow."):
            raise ImportError(
                "Arrow/Parquet support requires the 'arrow' extra: pip install fpstreams[arrow]"
            ) from None
        raise
    return pa, dataset, parquet


def _close(resource: Any) -> None:
    """Close an owned Arrow resource, reporting failures to its owning scope."""
    close = getattr(resource, "close", None)
    if callable(close):
        close()


def _close_resources(resources: Iterable[Any], active: BaseException | None = None) -> None:
    errors: list[BaseException] = []
    for resource in resources:
        try:
            _close(resource)
        except BaseException as error:
            errors.append(error)
    _add_cleanup_failure(None if isinstance(active, GeneratorExit) else active, errors)


@contextmanager
def _closing(*resources: Any) -> Generator[None, None, None]:
    """Attempt every owned close, distinguishing a local failure from ambient errors."""
    active: BaseException | None = None
    try:
        yield
    except BaseException as error:
        active = error
        raise
    finally:
        _close_resources(resources, active)


class _OwnedReaderRows(Iterator[dict[str, Any]]):
    """Close a one-shot Arrow reader even when its row generator never starts."""

    __slots__ = ("_closed", "_iterator", "_reader")

    def __init__(self, iterator: Iterator[dict[str, Any]], reader: Any) -> None:
        self._iterator = iterator
        self._reader = reader
        self._closed = False

    def __iter__(self) -> _OwnedReaderRows:
        return self

    def __next__(self) -> dict[str, Any]:
        return next(self._iterator)

    def close(self) -> None:
        """Release both layers idempotently, including before the first ``next``."""
        if self._closed:
            return
        self._closed = True
        _close_resources((self._iterator, self._reader))


def _bounded_batches(source: Iterable[Any], size: int) -> Iterator[Any]:
    """Slice an Arrow batch stream to the configured row bound and own its iterator."""
    iterator = iter(source)
    with _closing(iterator):
        for batch in iterator:
            for offset in range(0, batch.num_rows, size):
                yield batch.slice(offset, size)


def _column_names(names: Iterable[str], *, operation: str) -> tuple[str, ...]:
    """Materialize and validate unique, non-empty string column names."""
    result = tuple(names)
    seen: set[str] = set()
    for name in result:
        if not isinstance(name, str):
            raise TypeError(f"{operation} column names must be strings")
        if not name:
            raise ValueError(f"{operation} column names cannot be empty")
        if name in seen:
            raise DuplicateKeyError(f"{operation} contains duplicate column {name!r}")
        seen.add(name)
    return result


def _schema_names(schema: Any) -> tuple[str, ...]:
    """Return validated field names from an Arrow schema."""
    return _column_names(schema.names, operation="Arrow schema")


def _batch_from_records(pa: Any, records: list[Mapping[str, Any]], schema: Any) -> Any:
    """Convert records to one RecordBatch while preserving or enforcing its schema."""
    if schema is None:
        names: list[str] = []
        seen: set[str] = set()
        for record in records:
            for name in record:
                if not isinstance(name, str):
                    raise TypeError("Arrow row column names must be strings")
                if not name:
                    raise ValueError("Arrow row column names cannot be empty")
                if name not in seen:
                    seen.add(name)
                    names.append(name)
        if not names:
            raise ValueError("cannot infer an Arrow schema from records without columns")
    else:
        names = list(_schema_names(schema))
        target = set(names)
        for record in records:
            extras = [name for name in record if name not in target]
            if extras:
                raise ValueError(f"Arrow rows introduced columns {extras!r} outside the schema")

    if not names and isinstance(schema, pa.Schema):
        # An empty column mapping cannot carry a row count. A zero-field struct
        # preserves each empty record, including a short final batch.
        return pa.RecordBatch.from_struct_array(
            pa.nulls(len(records), type=pa.struct([]))
        ).replace_schema_metadata(schema.metadata)
    columns = {name: [record.get(name) for record in records] for name in names}
    return pa.RecordBatch.from_pydict(columns, schema=schema)


def arrow_batch_factory(
    source: Iterable[Any],
    *,
    batch_size: int = 65_536,
    schema: Any = None,
    as_record: RecordConverter,
) -> Callable[[], Iterator[Any]]:
    """Build a reusable opener that converts source rows into bounded Arrow batches."""
    pa, _dataset, _parquet = _arrow_modules()
    size = positive_size(batch_size)
    if schema is not None:
        _schema_names(schema)

    def batches() -> Iterator[Any]:
        """Read at most `batch_size` rows at a time and close the source on exit."""
        output_schema = schema
        iterator = iter(source)
        with _closing(iterator):
            # Snapshot each record as it enters the batch: an upstream that
            # reuses and mutates one mapping would otherwise make every
            # retained row in the batch read as its final value.
            memory = current_query_memory()
            average_bytes = 1_024
            while True:
                count = size
                reservation = 0
                if memory is not None:
                    memory.refresh()
                    count = min(
                        size,
                        max(1, memory.available_bytes // max(1, average_bytes * 3)),
                    )
                    reservation = count * average_bytes * 2
                    reserved = bool(reservation and memory.reserve(reservation))
                    while not reserved and count > 1:
                        count = max(1, count // 2)
                        reservation = count * average_bytes * 2
                        reserved = bool(reservation and memory.reserve(reservation))
                    if not reserved:
                        reservation = 0
                records = cast(
                    "list[Mapping[str, Any]]",
                    [dict(as_record(row)) for row in islice(iterator, count)],
                )
                if not records:
                    if memory is not None and reservation:
                        memory.return_reservation(reservation)
                    return
                record_bytes = sum(
                    sys.getsizeof(record) + sum(sys.getsizeof(value) for value in record.values())
                    for record in records
                )
                batch = _batch_from_records(pa, records, output_schema)
                if output_schema is None:
                    output_schema = batch.schema
                used = record_bytes + batch.nbytes
                if memory is not None:
                    memory.account(used)
                average_bytes = max(1, record_bytes // len(records))
                try:
                    yield batch
                finally:
                    if memory is not None:
                        memory.release(used)
                        if reservation:
                            memory.return_reservation(reservation)

    return batches


def arrow_row_source(
    source: Any,
    *,
    batch_size: int = 65_536,
) -> tuple[Callable[[], Iterator[dict[str, Any]]], bool]:
    """Adapt an Arrow table, batch, or reader to a row opener and replayability flag."""
    pa, _dataset, _parquet = _arrow_modules()
    size = positive_size(batch_size)

    def batch_rows(batch: Any) -> Iterator[dict[str, Any]]:
        """Convert caller-owned Arrow buffers in budget-sized Python row slices."""
        memory = current_query_memory()
        offset = 0
        row_estimate = max(128, batch.num_columns * 64)
        while offset < batch.num_rows:
            count = size
            reservation = 0
            if memory is not None:
                memory.refresh()
                count = min(
                    size,
                    max(1, memory.available_bytes // (row_estimate * 3)),
                )
                reservation = count * row_estimate
                reserved = bool(reservation and memory.reserve(reservation))
                while not reserved and count > 1:
                    count = max(1, count // 2)
                    reservation = count * row_estimate
                    reserved = bool(reservation and memory.reserve(reservation))
                if not reserved:
                    reservation = 0
            rows = batch.slice(offset, count).to_pylist()
            used = sum(
                sys.getsizeof(row) + sum(sys.getsizeof(value) for value in row.values())
                for row in rows
            )
            if memory is not None:
                memory.account(used)
            try:
                yield from rows
            finally:
                if memory is not None:
                    memory.release(used)
                    if reservation:
                        memory.return_reservation(reservation)
            offset += len(rows)

    if isinstance(source, pa.Table):
        _schema_names(source.schema)

        def table_rows() -> Iterator[dict[str, Any]]:
            """Yield dictionaries from reusable bounded batches of the Arrow table."""
            for batch in source.to_batches(max_chunksize=size):
                yield from batch_rows(batch)

        return table_rows, True

    if isinstance(source, pa.RecordBatch):
        _schema_names(source.schema)

        def record_batch_rows() -> Iterator[dict[str, Any]]:
            """Yield dictionaries from the reusable RecordBatch in bounded slices."""
            yield from batch_rows(source)

        return record_batch_rows, True

    if isinstance(source, pa.RecordBatchReader):
        try:
            _schema_names(source.schema)
        except BaseException as error:
            _close_resources((source,), error)
            raise

        def reader_rows() -> Iterator[dict[str, Any]]:
            """Consume the one-shot RecordBatchReader and always close it afterward."""
            with _closing(source):
                for batch in source:
                    yield from batch_rows(batch)

        return reader_rows, False

    raise TypeError("from_arrow() expects a pyarrow Table, RecordBatch, or RecordBatchReader")


def arrow_source(source: Any, *, batch_size: int = 65_536) -> Source[dict[str, Any]]:
    """Build a row Source retaining its Arrow batch opener for planning."""
    pa, _dataset, _parquet = _arrow_modules()
    size = positive_size(batch_size)
    if not isinstance(source, (pa.Table, pa.RecordBatch, pa.RecordBatchReader)):
        if not callable(getattr(source, "__arrow_c_stream__", None)):
            raise TypeError(
                "from_arrow() expects a pyarrow Table, RecordBatch, RecordBatchReader, "
                "or __arrow_c_stream__ provider"
            )
        source = pa.RecordBatchReader.from_stream(source)
    if isinstance(source, pa.Table):
        _schema_names(source.schema)
        descriptor = ArrowBatchSource(
            lambda: iter(source.to_batches(max_chunksize=size)),
            "table",
            size,
            source.schema,
            materialized_data=source,
        )
        exact = source.num_rows
    elif isinstance(source, pa.RecordBatch):
        _schema_names(source.schema)
        descriptor = ArrowBatchSource(
            lambda: _bounded_batches((source,), size),
            "record_batch",
            size,
            source.schema,
            materialized_data=source,
        )
        exact = source.num_rows
    else:
        try:
            _schema_names(source.schema)
        except BaseException as error:
            _close_resources((source,), error)
            raise
        descriptor = ArrowBatchSource(
            lambda: _bounded_batches(source, size),
            "reader",
            size,
            source.schema,
            False,
        )
        exact = None

    def rows() -> Iterator[dict[str, Any]]:
        """Open planned Arrow batches, convert them to rows, and close one-shot readers."""
        batches = descriptor.open_batches()
        with _closing(batches, *((source,) if descriptor.kind == "reader" else ())):
            for batch in batches:
                yield from batch_to_rows(batch)

    def open_rows() -> Iterator[dict[str, Any]]:
        """Wrap one-shot readers so close-before-first-pull still owns the native handle."""
        iterator = rows()
        return _OwnedReaderRows(iterator, source) if descriptor.kind == "reader" else iterator

    return Source(
        open_rows,
        SourceCapabilities(descriptor.reiterable, exact, True),
        native_data=descriptor,
    )


def guarded_arrow_mean_source(source: object) -> ArrowBatchSource | None:
    """Return a replayable in-memory Arrow descriptor with its skipped row loop intact."""
    if type(source) is not Source or not source.capabilities.reiterable:
        return None
    descriptor = source.native_data
    if (
        type(descriptor) is not ArrowBatchSource
        or descriptor.kind not in {"table", "record_batch"}
        or descriptor.materialized_data is None
    ):
        return None
    return descriptor


def guarded_parquet_count_opener(source: object) -> Callable[[], int | None] | None:
    """Return a local metadata counter still bound to its canonical row source."""
    if type(source) is not Source:
        return None
    descriptor = source.native_data
    if type(descriptor) is not ArrowBatchSource or descriptor.kind != "parquet":
        return None
    count_opener = descriptor.count_opener
    if type(count_opener) is not FunctionType:
        return None
    marker = getattr(count_opener, _PARQUET_METADATA_COUNT_MARKER, None)
    if type(marker) is not tuple or len(marker) != 3:
        return None
    token, batches, metadata_guarded = marker
    if (
        token is not _PARQUET_METADATA_COUNT_TOKEN
        or metadata_guarded is not True
        or descriptor.opener is not batches
    ):
        return None
    return count_opener


def columns_source(
    columns: Mapping[str, Any],
    *,
    batch_size: int = 65_536,
) -> Source[dict[str, Any]]:
    """Build a retained Arrow source directly from an explicit mapping of columns."""
    pa, _dataset, _parquet = _arrow_modules()
    size = positive_size(batch_size)
    if not isinstance(columns, Mapping):
        raise TypeError("from_columns() expects a mapping")
    _column_names(columns, operation="from_columns")
    return arrow_source(pa.table(columns), batch_size=size)


def _deferred_arrow_source(
    rows: Callable[[], Iterator[dict[str, Any]]],
    descriptor: ArrowBatchSource,
) -> Source[dict[str, Any]]:
    """Retain a reusable columnar opener beside a canonical deferred row opener."""
    capabilities = SourceCapabilities(reiterable=True, exact_size=None, ordered=True)
    return Source(
        rows,
        capabilities,
        native_data=descriptor,
        facts=facts_from_capabilities(
            reiterable=True,
            exact_size=None,
            ordered=True,
            reopenable=True,
        ),
    )


def csv_source(
    path: str | os.PathLike[str],
    *,
    batch_size: int = 65_536,
    read_options: Any = None,
    parse_options: Any = None,
    convert_options: Any = None,
    memory_pool: Any = None,
) -> Source[dict[str, Any]]:
    """Build a reusable typed CSV stream backed by PyArrow's incremental reader."""
    _pa, _dataset, _parquet = _arrow_modules()
    csv_module = cast(Any, import_module("pyarrow.csv"))
    size = positive_size(batch_size)

    def open_reader(options: Any) -> tuple[Any, Any]:
        """Open one owned stream/reader pair and validate its output field names."""
        input_stream = _pa.input_stream(path, compression="detect")
        reader = None
        try:
            reader = csv_module.open_csv(
                input_stream,
                read_options=read_options,
                parse_options=parse_options,
                convert_options=options,
                memory_pool=memory_pool,
            )
            _schema_names(reader.schema)
        except BaseException as error:
            _close_resources((reader, input_stream), error)
            raise
        return reader, input_stream

    def stream(options: Any) -> Iterator[Any]:
        """Own one incremental reader and bound every emitted batch by row count."""
        reader, input_stream = open_reader(options)
        with _closing(reader, input_stream):
            yield from _bounded_batches(reader, size)

    def batches() -> Iterator[Any]:
        """Read the complete caller-visible CSV schema."""
        yield from stream(convert_options)

    def records() -> Iterator[dict[str, Any]]:
        iterator = batches()
        with _closing(iterator):
            for batch in iterator:
                yield from batch_to_rows(batch)

    def byte_size() -> int | None:
        """Return cheap local-file evidence without changing an eventual open failure."""
        if type(path) is not str and not isinstance(path, Path):
            return None
        try:
            size_bytes = os.stat(path).st_size
        except (OSError, TypeError, ValueError):
            return None
        return size_bytes if type(size_bytes) is int and size_bytes >= 0 else None

    descriptor = ArrowBatchSource(
        batches,
        "csv",
        size,
        # Default type inference fixes types from the first block. Dropping a column
        # here could hide a conversion error in a later block, so query projection
        # runs only after the full caller-visible typed scan.
        byte_size_opener=byte_size,
        projection_safe=(
            (type(path) is str or type(path) is type(Path()))
            and read_options is None
            and parse_options is None
            and convert_options is None
            and memory_pool is None
        ),
        source_path=path,
    )
    return _deferred_arrow_source(records, descriptor)


def _parquet_equality_expression(
    pa: Any,
    dataset_module: Any,
    dataset: Any,
    available: set[str],
    equality: tuple[str, object],
) -> Any | None:
    """Build an Arrow equality only for a caller-visible field with an exact scalar type."""
    field_name, value = equality
    if field_name not in available:
        return None
    arrow_type = dataset.schema.field(field_name).type
    value_type = type(value)
    compatible = (
        (value_type is int and pa.types.is_int64(arrow_type))
        or (value_type is bool and pa.types.is_boolean(arrow_type))
        or (
            value_type is str
            and (pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type))
        )
        or (
            value_type is bytes
            and (pa.types.is_binary(arrow_type) or pa.types.is_large_binary(arrow_type))
        )
    )
    return dataset_module.field(field_name) == value if compatible else None


def _parquet_range_expression(
    pa: Any,
    dataset_module: Any,
    dataset: Any,
    available: set[str],
    predicate: RangePredicate,
) -> Any | None:
    """Build a null-preserving scanner superset for one exact int64 range."""
    field_name, operator, value = predicate
    if (
        type(field_name) is not str
        or "." in field_name
        or operator not in {"<", "<=", ">", ">="}
        or type(value) is not int
        or not -(1 << 63) <= value < (1 << 63)
        or field_name not in available
        or not pa.types.is_int64(dataset.schema.field(field_name).type)
    ):
        return None
    field = dataset_module.field(field_name)
    match operator:
        case "<":
            comparison = field < value
        case "<=":
            comparison = field <= value
        case ">":
            comparison = field > value
        case _:
            comparison = field >= value
    return field.is_null() | comparison


def _parquet_first_predicate_can_prune(
    dataset: Any,
    predicate: Any,
    dataset_module: Any,
    iterator: Iterator[Any],
    *,
    single_fragment: bool,
) -> bool:
    """Probe only metadata needed to preserve a first-match query's source order."""
    try:
        first = next(iterator)
    except StopIteration:
        return False
    if not isinstance(first, dataset_module.ParquetFileFragment):
        return False
    first_row_groups = first.num_row_groups
    if (
        type(first_row_groups) is not int
        or first_row_groups <= 0
        or first_row_groups > _MAX_PARQUET_PRUNING_PROBE_ROW_GROUPS
    ):
        return False
    kept_first = len(first.split_by_row_group(predicate, schema=dataset.schema))
    return kept_first == 0 or (single_fragment and kept_first < first_row_groups)


def _parquet_predicate_can_prune(
    dataset: Any,
    predicate: Any,
    dataset_module: Any,
    *,
    probe_statistics: bool,
    first_only: bool = False,
    single_fragment: bool = False,
) -> bool:
    """Ask Arrow whether bounded local row-group statistics can exclude any data."""
    if not probe_statistics:
        return not first_only
    fragments: list[Any] = []
    total = 0
    try:
        iterator = iter(dataset.get_fragments())
        if first_only:
            return _parquet_first_predicate_can_prune(
                dataset,
                predicate,
                dataset_module,
                iterator,
                single_fragment=single_fragment,
            )
        for fragment in iterator:
            if len(fragments) >= _MAX_PARQUET_PRUNING_PROBE_FRAGMENTS:
                return False
            if not isinstance(fragment, dataset_module.ParquetFileFragment):
                return False
            row_groups = fragment.num_row_groups
            if type(row_groups) is not int or row_groups < 0:
                return False
            total += row_groups
            if total > _MAX_PARQUET_PRUNING_PROBE_ROW_GROUPS:
                return False
            fragments.append(fragment)
        if total == 0:
            return False
        kept = sum(
            len(fragment.split_by_row_group(predicate, schema=dataset.schema))
            for fragment in fragments
        )
    except MemoryError:
        raise
    except Exception:
        # A failed speculative metadata probe must not turn an otherwise valid residual filter
        # into a scanner error. Unknown local layouts simply keep the canonical unfiltered scan.
        return False
    return kept < total


def _guarded_local_parquet_metadata_count(
    source: Any,
    filesystem: Any,
    partitioning: Any,
) -> bool:
    """Prove metadata counting has no caller-defined source or filesystem callback."""
    return bool(
        filesystem is None
        and partitioning is None
        and ((type(source) is str and "://" not in source) or type(source) is type(Path()))
    )


def _parquet_type_can_discard_values(types: Any, value_type: Any) -> bool:
    """Prove source scalars cannot fail Python conversion before query evaluation."""
    return bool(
        types.is_null(value_type)
        or types.is_boolean(value_type)
        or types.is_integer(value_type)
        or types.is_floating(value_type)
        or types.is_binary(value_type)
        or types.is_large_binary(value_type)
        or types.is_fixed_size_binary(value_type)
    )


def _parquet_scan_can_discard_values(pa: Any, schema: Any, columns: list[str] | None) -> bool:
    """Prove every caller-visible source type can cross the Python row boundary."""
    fields = schema if columns is None else (schema.field(name) for name in columns)
    return all(_parquet_type_can_discard_values(pa.types, field.type) for field in fields)


def _parquet_validation_columns(
    pa: Any,
    schema: Any,
    columns: list[str] | None,
    predicate: tuple[str, object] | RangePredicate | None,
) -> list[str] | None:
    """Retain query dependencies and fallible fields in the source's column order."""
    if columns is None:
        return None
    needed = set(columns)
    if predicate is not None:
        needed.add(predicate[0])
    return [
        field.name
        for field in schema
        if field.name in needed or not _parquet_type_can_discard_values(pa.types, field.type)
    ]


def _parquet_has_single_fragment(dataset: Any) -> bool:
    """Prove one default-source fragment without loading extra fragment metadata.

    A multi-fragment or caller-defined dataset may cast physical columns to its
    logical schema. Even an unused integer field can then fail during scanning.
    Do not inspect physical schemas here: decoding their metadata can invoke
    extension-type hooks before the canonical scan reaches those fragments.
    """
    try:
        fragments = iter(dataset.get_fragments())
        with _closing(fragments):
            return next(fragments, None) is not None and next(fragments, None) is None
    except MemoryError:
        raise
    except Exception:
        return False


def _filter_validated_parquet_batch(
    batch: Any, predicate: tuple[str, object] | RangePredicate
) -> Any:
    """Apply a proven leading hint after validation, including on PyArrow 16."""
    pc = cast(Any, import_module("pyarrow.compute"))
    if len(predicate) == 2:
        name, value = predicate
        return batch.filter(pc.equal(batch.column(name), value))
    name, comparison, bound = predicate
    values = batch.column(name)
    compare = {
        "<": pc.less,
        "<=": pc.less_equal,
        ">": pc.greater,
        ">=": pc.greater_equal,
    }[comparison]
    # Keep nulls for the original ordered residual to raise Python's comparison error.
    return batch.filter(pc.or_kleene(pc.is_null(values), compare(values, bound)))


def _parquet_dataset_opener(
    source: Any,
    dataset_module: Any,
    filesystem: Any,
    partitioning: Any,
) -> Callable[[], Any]:
    """Create a fresh dataset metadata handle without opening a scanner."""

    def open_dataset() -> Any:
        if isinstance(source, dataset_module.Dataset):
            return source
        options: dict[str, Any] = {"format": "parquet"}
        if filesystem is not None:
            options["filesystem"] = filesystem
        if partitioning is not None:
            options["partitioning"] = partitioning
        return dataset_module.dataset(source, **options)

    return open_dataset


def _parquet_batch_factory(  # noqa: C901 - shared scan/count opener construction
    source: Any,
    *,
    columns: Iterable[str] | None = None,
    filter: Any = None,
    batch_size: int = 65_536,
    use_threads: bool = True,
    filesystem: Any = None,
    partitioning: Any = None,
) -> tuple[
    Callable[[], Iterator[Any]],
    int,
    Callable[[tuple[str, ...]], Iterator[Any]],
    Callable[[ArrowScanRequest], Iterator[Any]],
    Callable[[], int | None],
]:
    """Build Parquet batch and metadata-count openers with a row bound."""
    _pa, dataset_module, _parquet = _arrow_modules()
    size = positive_size(batch_size)
    projected = None if columns is None else list(_column_names(columns, operation="Parquet scan"))
    open_dataset = _parquet_dataset_opener(source, dataset_module, filesystem, partitioning)
    metadata_count_is_guarded = _guarded_local_parquet_metadata_count(
        source,
        filesystem,
        partitioning,
    )
    adaptive_pruning = filesystem is None and (
        (type(source) is str and "://" not in source) or isinstance(source, Path)
    )

    def scan(
        requested: tuple[str, ...] | None,
        equality: tuple[str, object] | None = None,
        range_predicate: RangePredicate | None = None,
        *,
        first_only: bool = False,
        projection_check: Callable[[], bool] | None = None,
    ) -> Iterator[Any]:
        """Yield batches, narrowing only within the caller-visible source schema."""
        dataset = open_dataset()
        dataset_schema = dataset.schema
        scan_columns = projected
        scan_filter = filter
        dataset_names = set(_schema_names(dataset_schema))
        available = set(projected) if projected is not None else dataset_names
        base_projection_is_proven = projected is None or all(
            name in dataset_names for name in projected
        )
        requested_is_proven = base_projection_is_proven and (
            requested is None or all(name in available for name in requested)
        )
        # A missing query field must retain the canonical row-wise error timing.  Reading
        # the original column set lets an empty source remain empty and a nonempty source
        # fail through the normal selector instead of raising eagerly in the scanner.
        # Likewise, an invalid public columns= request must still reach the base scanner;
        # a narrower downstream select cannot be allowed to hide its schema error.
        if requested is not None and requested_is_proven:
            scan_columns = list(requested)
        if (
            filter is None
            and requested_is_proven
            and (equality is not None or range_predicate is not None)
        ):
            candidate = (
                _parquet_equality_expression(_pa, dataset_module, dataset, available, equality)
                if equality is not None
                else _parquet_range_expression(
                    _pa,
                    dataset_module,
                    dataset,
                    available,
                    cast(RangePredicate, range_predicate),
                )
            )
            if candidate is not None and _parquet_predicate_can_prune(
                dataset,
                candidate,
                dataset_module,
                probe_statistics=adaptive_pruning,
                first_only=first_only,
                single_fragment=adaptive_pruning and Path(source).is_file(),
            ):
                scan_filter = candidate
        memory = current_query_memory()
        scan_size = size
        scan_reservation = 0
        if memory is not None:
            memory.refresh()
            row_estimate = max(128, len(scan_columns or dataset_names) * 64)
            scan_size = min(
                size,
                max(1, memory.available_bytes // (row_estimate * 8)),
            )
            scan_reservation = scan_size * row_estimate * 4
            reserved = bool(scan_reservation and memory.reserve(scan_reservation))
            while not reserved and scan_size > 1:
                scan_size = max(1, scan_size // 2)
                scan_reservation = scan_size * row_estimate * 4
                reserved = bool(scan_reservation and memory.reserve(scan_reservation))
            if not reserved:
                scan_reservation = 0
        scanner_options: dict[str, Any] = {
            "columns": scan_columns,
            "filter": scan_filter,
            "batch_size": scan_size,
            "use_threads": use_threads,
        }
        if memory is not None:
            scanner_options["batch_readahead"] = 1
            scanner_options["fragment_readahead"] = 1
        if first_only:
            scanner_options["batch_readahead"] = 0
            scanner_options["fragment_readahead"] = 0
        automatic_discard = bool(
            requested_is_proven
            and (
                scanner_options["columns"] is not projected
                or scanner_options["filter"] is not filter
            )
        )
        native_scan_schema = bool(
            automatic_discard
            and metadata_count_is_guarded
            and _parquet_has_single_fragment(dataset)
        )
        validate_before_discard = automatic_discard and (
            not native_scan_schema
            or not _parquet_scan_can_discard_values(_pa, dataset_schema, projected)
        )
        output_predicate: tuple[str, object] | RangePredicate | None = None
        if validate_before_discard:
            # The canonical adapter converts every visible field in a batch before
            # evaluating the query. Scanner casts can also fail on later fragments.
            # Validate that boundary before automatic hints discard source values.
            from fpstreams.engine.execution.arrow import (
                arrow_schema_has_primitive_rows,
                observe_arrow_batch_rows,
            )

            visible_schema = (
                dataset_schema
                if projected is None
                else _pa.schema([dataset_schema.field(name) for name in projected])
            )
            if arrow_schema_has_primitive_rows(_pa, visible_schema):
                output_columns = scanner_options["columns"]
                if filter is None and scanner_options["filter"] is not None:
                    output_predicate = equality if equality is not None else range_predicate
                scan_columns = (
                    _parquet_validation_columns(
                        _pa,
                        visible_schema,
                        output_columns,
                        output_predicate,
                    )
                    if native_scan_schema
                    else projected
                )
            else:
                # Unsupported scalars may invoke Python conversion hooks. Leave them
                # to the executor's single canonical row conversion and fallback.
                validate_before_discard = False
                scan_columns = projected
            scanner_options["columns"] = scan_columns
            scanner_options["filter"] = filter
        if requested is not None and projection_check is not None and not projection_check():
            scanner_options["columns"] = projected
            scanner_options["filter"] = filter
            validate_before_discard = False
        scanner = dataset.scanner(
            **scanner_options,
        )
        _schema_names(scanner.projected_schema)
        iterator = iter(scanner.to_batches())
        try:
            with _closing(iterator):
                if not validate_before_discard:
                    yield from iterator
                    return
                for batch in iterator:
                    observe_arrow_batch_rows(batch)
                    if output_predicate is not None:
                        batch = _filter_validated_parquet_batch(batch, output_predicate)
                        if not batch.num_rows:
                            continue
                    if output_columns is not None:
                        batch = batch.select(output_columns)
                    yield batch
        finally:
            if memory is not None and scan_reservation:
                memory.return_reservation(scan_reservation)

    def batches() -> Iterator[Any]:
        """Create a fresh scanner using the public source projection."""
        yield from scan(None)

    def projected_batches(requested: tuple[str, ...]) -> Iterator[Any]:
        """Create a fresh scanner containing only fields required by a closed query."""
        yield from scan(requested)

    def requested_batches(request: ArrowScanRequest) -> Iterator[Any]:
        """Create a scanner from schema-guarded projection and comparison hints."""
        yield from scan(
            request.columns,
            request.equality if filter is None else None,
            request.range_predicate if filter is None else None,
            first_only=request.first_only if filter is None else False,
            projection_check=request.projection_check,
        )

    def count_rows() -> int | None:
        """Count the public scan through Arrow's metadata-aware scanner terminal."""
        if not metadata_count_is_guarded:
            return None
        dataset = open_dataset()
        _schema_names(dataset.schema)
        scanner = dataset.scanner(
            columns=projected,
            filter=filter,
            batch_size=size,
            use_threads=use_threads,
        )
        _schema_names(scanner.projected_schema)
        count = getattr(scanner, "count_rows", None)
        if not callable(count):
            return None
        result = count()
        return result if type(result) is int and result >= 0 else None

    setattr(
        count_rows,
        _PARQUET_METADATA_COUNT_MARKER,
        (
            _PARQUET_METADATA_COUNT_TOKEN,
            batches,
            metadata_count_is_guarded,
        ),
    )
    return batches, size, projected_batches, requested_batches, count_rows


def parquet_source(
    source: Any,
    *,
    columns: Iterable[str] | None = None,
    filter: Any = None,
    batch_size: int = 65_536,
    use_threads: bool = True,
    filesystem: Any = None,
    partitioning: Any = None,
) -> Source[dict[str, Any]]:
    """Retain Parquet scanner batches so relational projections stay columnar."""
    projected = None if columns is None else tuple(_column_names(columns, operation="Parquet scan"))
    batches, size, projected_batches, requested_batches, count_rows = _parquet_batch_factory(
        source,
        columns=projected,
        filter=filter,
        batch_size=batch_size,
        use_threads=use_threads,
        filesystem=filesystem,
        partitioning=partitioning,
    )
    _pa, dataset_module, _parquet = _arrow_modules()
    open_dataset = _parquet_dataset_opener(source, dataset_module, filesystem, partitioning)

    def schema_hint() -> Any | None:
        """Read the visible Parquet schema when a plan needs typed field facts."""
        schema = open_dataset().schema
        if projected is None:
            return schema
        names = tuple(schema.names)
        if any(names.count(name) != 1 for name in projected):
            return None
        return _pa.schema(
            [schema.field(name) for name in projected],
            metadata=schema.metadata,
        )

    def records() -> Iterator[dict[str, Any]]:
        iterator = batches()
        with _closing(iterator):
            for batch in iterator:
                yield from batch_to_rows(batch)

    descriptor = ArrowBatchSource(
        batches,
        "parquet",
        size,
        schema_opener=schema_hint,
        projection_opener=projected_batches,
        request_opener=requested_batches,
        count_opener=count_rows,
        projection_safe=_guarded_local_parquet_metadata_count(source, filesystem, partitioning),
        source_path=(
            source if isinstance(source, (str, os.PathLike)) and filesystem is None else None
        ),
    )
    return _deferred_arrow_source(records, descriptor)


def table_from_rows(
    source: Iterable[Any],
    *,
    batch_size: int = 65_536,
    schema: Any = None,
    as_record: RecordConverter,
) -> Any:
    """Materialize row batches as one Arrow Table, retaining an explicit empty schema."""
    pa, _dataset, _parquet = _arrow_modules()
    factory = arrow_batch_factory(
        source,
        batch_size=batch_size,
        schema=schema,
        as_record=as_record,
    )
    batches = list(factory())
    if batches:
        return pa.Table.from_batches(batches)
    if schema is not None:
        return pa.Table.from_batches([], schema=schema)
    return pa.table({})


def write_parquet_rows(
    source: Iterable[Any],
    path: str | os.PathLike[str],
    *,
    if_exists: str = "error",
    batch_size: int = 65_536,
    schema: Any = None,
    compression: Any = "zstd",
    use_dictionary: Any = True,
    write_statistics: Any = True,
    writer_options: Mapping[str, Any] | None = None,
    as_record: RecordConverter,
) -> int:
    """Stream rows to a temporary Parquet file and atomically publish it on success."""
    _pa, _dataset, parquet = _arrow_modules()
    modes = {"error", "replace"}
    if if_exists not in modes:
        raise ValueError(f"if_exists must be one of {sorted(modes)!r}")
    path_value = os.fspath(path)
    if "://" in path_value:
        raise ValueError("to_parquet() atomic writes currently require a local path")
    target = Path(path_value).absolute()
    if os.path.lexists(target) and if_exists == "error":
        raise FileExistsError(f"Parquet target already exists: {target}")

    options = dict(writer_options or {})
    reserved = {"where", "schema", "compression", "use_dictionary", "write_statistics"}
    overlap = reserved & options.keys()
    if overlap:
        name = next(iter(overlap))
        raise TypeError(f"writer_options cannot override {name!r}")
    factory = arrow_batch_factory(
        source,
        batch_size=batch_size,
        schema=schema,
        as_record=as_record,
    )

    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{target.name}.",
        suffix=".tmp",
        dir=target.parent,
    )
    os.close(descriptor)
    temporary = Path(temporary_name)
    iterator = factory()
    writer: Any = None
    published = False
    count = 0
    active_error: BaseException | None = None
    try:
        for batch in iterator:
            if batch.num_rows and batch.num_columns == 0:
                raise ValueError("cannot write nonempty rows to Parquet without columns")
            if writer is None:
                writer = parquet.ParquetWriter(
                    temporary,
                    batch.schema,
                    compression=compression,
                    use_dictionary=use_dictionary,
                    write_statistics=write_statistics,
                    **options,
                )
            writer.write_batch(batch, row_group_size=batch.num_rows)
            count += batch.num_rows

        if writer is None:
            if schema is None:
                raise ValueError("cannot write empty rows to Parquet without an Arrow schema")
            writer = parquet.ParquetWriter(
                temporary,
                schema,
                compression=compression,
                use_dictionary=use_dictionary,
                write_statistics=write_statistics,
                **options,
            )

        _close(iterator)
        closing_writer, writer = writer, None
        closing_writer.close()
        if if_exists == "error":
            os.link(temporary, target)
            temporary.unlink()
        else:
            os.replace(temporary, target)
        published = True
        return count
    except BaseException as error:
        active_error = error
        raise
    finally:
        cleanup_errors: list[BaseException] = []
        try:
            _close_resources((iterator, writer))
        except BaseException as error:
            cleanup_errors.append(error)
        if not published:
            try:
                temporary.unlink(missing_ok=True)
            except BaseException as error:
                cleanup_errors.append(error)
        _add_cleanup_failure(active_error, cleanup_errors)
