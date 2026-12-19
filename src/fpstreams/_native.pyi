from collections.abc import Callable, Iterator
from typing import TypeAlias, final

__all__ = [
    "NumpyGroupPartial",
    "NumpyGroupState",
    "RollingStatistics",
    "aggregate_f64",
    "aggregate_f64_buffer_masked",
    "aggregate_f64_masked",
    "aggregate_f64_range",
    "aggregate_f64_range_masked",
    "aggregate_i64",
    "aggregate_i64_buffer_masked",
    "aggregate_i64_masked",
    "aggregate_i64_range",
    "aggregate_i64_range_masked",
    "all_exact_dict_rows",
    "count_f64",
    "count_f64_range",
    "direct_dict_field_key",
    "execute_f64",
    "execute_f64_buffer",
    "execute_f64_range",
    "execute_i64",
    "execute_i64_buffer",
    "execute_i64_range",
    "filter_i64_expr_exact_dict_prefix",
    "frequencies_exact_prefix",
    "frequencies_i64_exact",
    "frequencies_iter_prefix",
    "global_multi_i64_dict_rows",
    "global_multi_i64_rows",
    "global_sum_i64_dict_rows",
    "group_count_sum_i64_two_key_rows",
    "group_fixed_i64_dict_rows",
    "group_fixed_i64_rows",
    "group_multi_i64_dict_rows",
    "group_multi_i64_exact_pairs",
    "group_multi_i64_rows",
    "group_sum_i64_dict_rows",
    "group_sum_i64_exact_pairs",
    "group_sum_i64_pair_expr_rows",
    "group_sum_i64_rows",
    "join_hashable_many_direct_records",
    "join_hashable_many_exact_dict_records",
    "join_hashable_many_records",
    "join_hashable_unique_direct_records",
    "join_hashable_unique_exact_dict_records",
    "join_hashable_unique_records",
    "join_i64_many_dict_rows",
    "join_i64_unique_dict_rows",
    "materialize_f64",
    "materialize_f64_buffer",
    "materialize_f64_range",
    "materialize_i64",
    "materialize_i64_buffer",
    "materialize_i64_filter_exact_list",
    "materialize_i64_map_exact_list",
    "materialize_i64_range",
    "mean_exact_iterator_chunk",
    "mean_exact_numbers",
    "mean_f64",
    "mean_f64_buffer",
    "mean_f64_range",
    "mean_i64",
    "mean_i64_buffer",
    "mean_i64_range",
    "numpy_group_commit",
    "numpy_group_finalize",
    "numpy_group_partial",
    "numpy_group_state",
    "numpy_group_strided_partial",
    "pack_i64_exact_sequence",
    "pair_f64_value_filter_to_dict_exact_prefix",
    "pair_f64_value_map_to_dict_exact_prefix",
    "pair_i64_row_filter_to_dict_exact_prefix",
    "pair_i64_value_filter_to_dict_exact_prefix",
    "pair_i64_value_map_to_dict_exact_prefix",
    "pair_unique_exact_prefix",
    "pivot_exact_dict_rows",
    "record_group_sum_max_fields",
    "record_join_max_fields",
    "records_from_exact_columns",
    "select_exact_dict_prefix",
    "sort_i64_exact_sequence",
    "standard_namedtuple_record_adapter",
    "statistics_f64",
    "statistics_f64_range",
    "statistics_i64",
    "statistics_i64_range",
    "terminal_f64",
    "terminal_f64_buffer",
    "terminal_f64_probe",
    "terminal_f64_range",
    "terminal_i64",
    "terminal_i64_probe",
    "terminal_i64_range",
    "unique_i64_exact_prefix",
    "unique_i64_exact_prefix_cached",
    "unique_i64_exact_prefix_identity_cached",
    "unnest_exact_dict_prefix",
    "unpivot_exact_dict_prefix",
    "update_mean_f64_buffer",
    "update_mean_i64_buffer",
    "update_sum_f64_buffer",
    "version",
]

_Instruction: TypeAlias = tuple[int, int]
_Stage: TypeAlias = tuple[int, tuple[_Instruction, ...]]
_FloatInstruction: TypeAlias = tuple[int, float]
_FloatStage: TypeAlias = tuple[int, tuple[_FloatInstruction, ...]]
record_group_sum_max_fields: int
record_join_max_fields: int

@final
class NumpyGroupState: ...

@final
class NumpyGroupPartial: ...

@final
class RollingStatistics:
    def __init__(self, size: int, ddof: int) -> None: ...
    def accept(self, value: float | None) -> tuple[int, float | None, float | None]: ...

def version() -> str: ...
def build_profile() -> str: ...
def all_exact_dict_rows(source: object) -> bool: ...
def direct_dict_field_key(
    field: str, selection_error_type: type[BaseException]
) -> Callable[[object], object]: ...
def filter_i64_expr_exact_dict_prefix(
    output: list[object],
    source: Iterator[object],
    field: str,
    instructions: tuple[_Instruction, ...],
    negate: bool,
) -> tuple[object | None, bool] | None: ...
def select_exact_dict_prefix(
    output: list[object],
    source: Iterator[object],
    output_names: tuple[str, ...],
    input_fields: tuple[str, ...],
    selection_error_type: type[BaseException],
) -> tuple[object | None, bool] | None: ...
def unnest_exact_dict_prefix(
    output: list[object],
    source: Iterator[object],
    column: str,
    prefix: str,
) -> tuple[object | None, bool] | None: ...
def unpivot_exact_dict_prefix(
    output: list[object],
    source: Iterator[object],
    columns: tuple[str, ...],
    names_to: str,
    values_to: str,
) -> tuple[object | None, bool] | None: ...
def pair_unique_exact_prefix(
    output: dict[object, object],
    source: Iterator[object],
) -> tuple[object | None, bool] | None: ...
def pair_i64_value_filter_to_dict_exact_prefix(
    output: dict[object, object],
    source: Iterator[object],
    instructions: tuple[_Instruction, ...],
    keep_first: bool,
) -> tuple[object | None, bool] | None: ...
def pair_i64_row_filter_to_dict_exact_prefix(
    output: dict[object, object],
    source: Iterator[object],
    instructions: tuple[_Instruction, ...],
    keep_first: bool,
) -> tuple[object | None, bool] | None: ...
def pair_f64_value_filter_to_dict_exact_prefix(
    output: dict[object, object],
    source: Iterator[object],
    instructions: tuple[_FloatInstruction, ...],
    keep_first: bool,
) -> tuple[object | None, bool] | None: ...
def pair_i64_value_map_to_dict_exact_prefix(
    output: dict[object, object],
    source: Iterator[object],
    instructions: tuple[_Instruction, ...],
    keep_first: bool,
    result_is_bool: bool,
) -> tuple[object | None, bool] | None: ...
def pair_f64_value_map_to_dict_exact_prefix(
    output: dict[object, object],
    source: Iterator[object],
    instructions: tuple[_FloatInstruction, ...],
    keep_first: bool,
    result_is_bool: bool,
) -> tuple[object | None, bool] | None: ...
def pivot_exact_dict_rows(
    source: object,
    index_fields: tuple[str, ...],
    column_field: str,
    value_field: str,
    key_names: tuple[str, ...],
    fill: object,
    duplicate_error_type: type[BaseException],
) -> list[dict[str, object]] | None: ...
def frequencies_exact_prefix(
    counts: object,
    source: object,
) -> tuple[object, bool] | None: ...
def frequencies_i64_exact(
    source: object,
) -> dict[int, int] | tuple[dict[int, int], Iterator[object]] | None: ...
def frequencies_iter_prefix(
    source: object,
) -> tuple[dict[object, int], object, bool] | None: ...
def mean_exact_iterator_chunk(
    source: Iterator[object],
    count: int,
    total: float,
    compensation: float,
    dependency_bindings: tuple[
        tuple[dict[str, object], dict[str, object] | None, str, object], ...
    ],
    mean_function: Callable[..., object],
    mean_code: object,
) -> tuple[int, int, float, float, object | None]: ...
def mean_exact_numbers(source: object) -> tuple[bool, float | None]: ...
def pack_i64_exact_sequence(source: object) -> bytes | None: ...
def records_from_exact_columns(
    names: tuple[str, ...], columns: tuple[list[object], ...]
) -> list[dict[str, object]] | None: ...
def numpy_group_state(lane_mask: int) -> NumpyGroupState: ...
def numpy_group_partial(
    keys: object,
    values: object | None,
    lane_mask: int,
) -> NumpyGroupPartial | None: ...
def numpy_group_strided_partial(
    keys: object,
    values: object | None,
    lane_mask: int,
) -> NumpyGroupPartial | None: ...
def numpy_group_commit(
    state: NumpyGroupState,
    partial: NumpyGroupPartial,
) -> None: ...
def numpy_group_finalize(
    state: NumpyGroupState,
) -> tuple[
    list[bool | int],
    list[int] | None,
    list[int] | None,
    list[bool | int] | None,
    list[bool | int] | None,
]: ...
def update_mean_i64_buffer(
    values: object,
    count: int,
    total: float,
    compensation: float,
) -> tuple[int, float, float]: ...
def update_mean_f64_buffer(
    values: object,
    count: int,
    total: float,
    compensation: float,
) -> tuple[int, float, float]: ...
def update_sum_f64_buffer(values: object, total: float) -> float: ...
def sort_i64_exact_sequence(source: object, reverse: bool) -> list[object] | None: ...
def global_multi_i64_rows(
    source: object,
    lanes: tuple[tuple[int, int | None, str], ...],
) -> dict[str, object] | None: ...
def global_multi_i64_dict_rows(
    source: object,
    lanes: tuple[tuple[int, str | None, str], ...],
) -> dict[str, object] | None: ...
def global_sum_i64_dict_rows(source: object, value_field: str) -> int | None: ...
def group_count_sum_i64_two_key_rows(
    source: object,
    indices: tuple[int, int, int],
    output_names: tuple[str, str, str, str],
) -> list[dict[str, object]] | None: ...
def group_fixed_i64_rows(
    source: object,
    key_index: int,
    value_index_or_none: int | None,
    key_name: str,
    count_name: str,
    sum_name_or_none: str | None,
) -> (
    tuple[
        bool,
        list[tuple[object, int]]
        | list[tuple[object, int, int]]
        | list[dict[str, object]],
    ]
    | None
): ...
def group_fixed_i64_dict_rows(
    source: object,
    key_field: str,
    value_field_or_none: str | None,
    key_name: str,
    count_name: str,
    sum_name_or_none: str | None,
) -> (
    tuple[
        bool,
        list[tuple[object, int]]
        | list[tuple[object, int, int]]
        | list[dict[str, object]],
    ]
    | None
): ...
def group_multi_i64_rows(
    source: object,
    key_index: int,
    key_name: str,
    lanes: tuple[tuple[int, int | None, str], ...],
) -> list[dict[str, object]] | None: ...
def group_multi_i64_exact_pairs(
    source: object,
    key_name: str,
    lanes: tuple[tuple[int, int | None, str], ...],
) -> list[dict[str, object]] | None: ...
def group_multi_i64_dict_rows(
    source: object,
    key_field: str,
    key_name: str,
    lanes: tuple[tuple[int, str | None, str], ...],
) -> list[dict[str, object]] | None: ...
def group_sum_i64_exact_pairs(
    source: object, output_name: str
) -> tuple[bool, list[tuple[int, int]] | dict[int, dict[str, int]]] | None: ...
def group_sum_i64_pair_expr_rows(
    source: object,
    key_instructions: tuple[_Instruction, ...],
    value_instructions: tuple[_Instruction, ...],
    key_name: str,
    output_name: str,
) -> tuple[bool, list[tuple[int, int]] | list[dict[str, object]]] | None: ...
def group_sum_i64_rows(
    source: object,
    key_index: int,
    value_index: int,
    key_name: str,
    output_name: str,
) -> tuple[bool, list[tuple[int, int]] | list[dict[str, object]]] | None: ...
def group_sum_i64_dict_rows(
    source: object,
    key_field: str,
    value_field: str,
    key_name: str,
    output_name: str,
) -> tuple[bool, list[tuple[object, int]] | list[dict[str, object]]] | None: ...
def join_hashable_many_exact_dict_records(
    left: object,
    right: object,
    left_key: Callable[[object], object],
    right_key: Callable[[object], object],
    record_adapter: Callable[[object], dict[str, object]],
    left_join: bool,
    suffix: str,
    shared_names: frozenset[str],
) -> list[dict[str, object]] | None: ...
def join_hashable_many_records(
    left: object,
    right: object,
    left_key: Callable[[object], object],
    right_key: Callable[[object], object],
    record_adapter: Callable[[object], dict[str, object]],
    left_join: bool,
    suffix: str,
    shared_names: frozenset[str],
    allowed_record_types: tuple[type, ...],
) -> list[dict[str, object]] | None: ...
def join_hashable_many_direct_records(
    left: object,
    right: object,
    left_field: str,
    right_field: str,
    left_join: bool,
    suffix: str,
    shared_names: frozenset[str],
    allowed_record_types: tuple[type, ...],
) -> list[dict[str, object]] | None: ...
def join_hashable_unique_exact_dict_records(
    left: object,
    right: object,
    left_key: Callable[[object], object],
    right_key: Callable[[object], object],
    record_adapter: Callable[[object], dict[str, object]],
    left_join: bool,
    suffix: str,
    shared_names: frozenset[str],
) -> list[dict[str, object]] | None: ...
def join_hashable_unique_records(
    left: object,
    right: object,
    left_key: Callable[[object], object],
    right_key: Callable[[object], object],
    record_adapter: Callable[[object], dict[str, object]],
    left_join: bool,
    suffix: str,
    shared_names: frozenset[str],
    allowed_record_types: tuple[type, ...],
) -> list[dict[str, object]] | None: ...
def join_hashable_unique_direct_records(
    left: object,
    right: object,
    left_field: str,
    right_field: str,
    left_join: bool,
    suffix: str,
    shared_names: frozenset[str],
    allowed_record_types: tuple[type, ...],
) -> list[dict[str, object]] | None: ...
def standard_namedtuple_record_adapter(
    record_types: tuple[type, ...],
    fallback_adapter: Callable[[object], dict[str, object]],
    get_cache_token: Callable[[], object],
    abc_token: object,
    canonical_namedtuple_factory: Callable[..., type[tuple[object, ...]]],
    code_type: type,
    mapping_abc: type,
    record_continuations: tuple[Callable[[object], dict[str, object]], ...],
    record_globals: dict[str, object],
) -> Callable[[object], dict[str, object]] | None: ...
def join_i64_many_dict_rows(
    left: object,
    right: object,
    left_field: str,
    right_field: str,
    left_join: bool,
) -> list[dict[str, object]] | None: ...
def join_i64_unique_dict_rows(
    left: object,
    right: object,
    left_field: str,
    right_field: str,
    left_join: bool,
) -> list[dict[str, object]] | None: ...
def execute_i64(
    values: list[int] | tuple[int, ...],
    program: list[_Stage],
) -> list[int]: ...
def execute_i64_buffer(values: object, program: list[_Stage]) -> list[int]: ...
def execute_i64_range(
    start: int,
    stop: int,
    step: int,
    program: list[_Stage],
) -> list[int]: ...
def materialize_i64(
    values: list[int] | tuple[int, ...],
    program: list[_Stage],
    target: int,
) -> list[int] | tuple[int, ...] | set[int]: ...
def materialize_i64_buffer(
    values: object,
    program: list[_Stage],
    target: int,
) -> list[int] | tuple[int, ...] | set[int]: ...
def materialize_i64_filter_exact_list(
    source: list[object] | tuple[object, ...],
    instructions: tuple[_Instruction, ...],
    negated: bool,
) -> list[object] | None: ...
def materialize_i64_map_exact_list(
    source: list[object] | tuple[object, ...],
    instructions: tuple[_Instruction, ...],
) -> list[int] | None: ...
def materialize_i64_range(
    start: int,
    stop: int,
    step: int,
    program: list[_Stage],
    target: int,
) -> list[int] | tuple[int, ...] | set[int]: ...
def unique_i64_exact_prefix(
    output: list[object],
    source: Iterator[object],
) -> tuple[object | None, bool] | None: ...
def unique_i64_exact_prefix_cached(
    output: list[object],
    source: Iterator[object],
) -> tuple[object | None, bool] | None: ...
def unique_i64_exact_prefix_identity_cached(
    output: list[object],
    source: Iterator[object],
) -> tuple[object | None, bool] | None: ...
def terminal_i64(
    values: list[int] | tuple[int, ...],
    program: list[_Stage],
    terminal: int,
) -> int | None: ...
def terminal_i64_probe(
    values: list[int] | tuple[int, ...],
    program: list[_Stage],
    terminal: int,
    max_items: int,
) -> tuple[bool, int | None]: ...
def terminal_i64_range(
    start: int,
    stop: int,
    step: int,
    program: list[_Stage],
    terminal: int,
) -> int | None: ...
def mean_i64(
    values: list[int] | tuple[int, ...],
    program: list[_Stage],
) -> float | None: ...
def mean_i64_buffer(values: object, program: list[_Stage]) -> float | None: ...
def mean_i64_range(
    start: int,
    stop: int,
    step: int,
    program: list[_Stage],
) -> float | None: ...
def statistics_i64(
    values: list[int] | tuple[int, ...],
    program: list[_Stage],
) -> tuple[int, float, float]: ...
def statistics_i64_range(
    start: int,
    stop: int,
    step: int,
    program: list[_Stage],
) -> tuple[int, float, float]: ...
def aggregate_i64(
    values: list[int] | tuple[int, ...],
    program: list[_Stage],
) -> tuple[int, int, int | None, int | None, int | None, int | None, float, float]: ...
def aggregate_i64_range(
    start: int,
    stop: int,
    step: int,
    program: list[_Stage],
) -> tuple[int, int, int | None, int | None, int | None, int | None, float, float]: ...
def aggregate_i64_masked(
    values: list[int] | tuple[int, ...],
    program: list[_Stage],
    mask: int,
) -> tuple[int, int, int | None, int | None, int | None, int | None, float, float]: ...
def aggregate_i64_buffer_masked(
    values: object,
    program: list[_Stage],
    mask: int,
) -> tuple[int, int, int | None, int | None, int | None, int | None, float, float]: ...
def aggregate_i64_range_masked(
    start: int,
    stop: int,
    step: int,
    program: list[_Stage],
    mask: int,
) -> tuple[int, int, int | None, int | None, int | None, int | None, float, float]: ...
def execute_f64(
    values: list[float] | tuple[float, ...],
    program: list[_FloatStage],
) -> list[float]: ...
def execute_f64_buffer(values: object, program: list[_FloatStage]) -> list[float]: ...
def execute_f64_range(
    start: int,
    stop: int,
    step: int,
    program: list[_FloatStage],
) -> list[float]: ...
def materialize_f64(
    values: list[float] | tuple[float, ...],
    program: list[_FloatStage],
    target: int,
) -> list[float] | tuple[float, ...] | set[float]: ...
def materialize_f64_buffer(
    values: object,
    program: list[_FloatStage],
    target: int,
) -> list[float] | tuple[float, ...] | set[float]: ...
def materialize_f64_range(
    start: int,
    stop: int,
    step: int,
    program: list[_FloatStage],
    target: int,
) -> list[float] | tuple[float, ...] | set[float]: ...
def terminal_f64(
    values: list[float] | tuple[float, ...],
    program: list[_FloatStage],
    terminal: int,
) -> float | None: ...
def terminal_f64_buffer(
    values: object,
    program: list[_FloatStage],
    terminal: int,
) -> tuple[int, float | None]: ...
def terminal_f64_probe(
    values: list[float] | tuple[float, ...],
    program: list[_FloatStage],
    terminal: int,
    max_items: int,
) -> tuple[bool, float | None]: ...
def terminal_f64_range(
    start: int,
    stop: int,
    step: int,
    program: list[_FloatStage],
    terminal: int,
) -> float | None: ...
def mean_f64(
    values: list[float] | tuple[float, ...],
    program: list[_FloatStage],
) -> float | None: ...
def mean_f64_buffer(values: object, program: list[_FloatStage]) -> float | None: ...
def mean_f64_range(
    start: int,
    stop: int,
    step: int,
    program: list[_FloatStage],
) -> float | None: ...
def statistics_f64(
    values: list[float] | tuple[float, ...],
    program: list[_FloatStage],
) -> tuple[int, float, float]: ...
def statistics_f64_range(
    start: int,
    stop: int,
    step: int,
    program: list[_FloatStage],
) -> tuple[int, float, float]: ...
def aggregate_f64(
    values: list[float] | tuple[float, ...],
    program: list[_FloatStage],
) -> tuple[
    int, float, float | None, float | None, float | None, float | None, float, float
]: ...
def aggregate_f64_range(
    start: int,
    stop: int,
    step: int,
    program: list[_FloatStage],
) -> tuple[
    int, float, float | None, float | None, float | None, float | None, float, float
]: ...
def aggregate_f64_masked(
    values: list[float] | tuple[float, ...],
    program: list[_FloatStage],
    mask: int,
) -> tuple[
    int, float, float | None, float | None, float | None, float | None, float, float
]: ...
def aggregate_f64_buffer_masked(
    values: object,
    program: list[_FloatStage],
    mask: int,
) -> tuple[
    int, float, float | None, float | None, float | None, float | None, float, float
]: ...
def aggregate_f64_range_masked(
    start: int,
    stop: int,
    step: int,
    program: list[_FloatStage],
    mask: int,
) -> tuple[
    int, float, float | None, float | None, float | None, float | None, float, float
]: ...
def count_f64(
    values: list[float] | tuple[float, ...],
    program: list[_FloatStage],
) -> int: ...
def count_f64_range(
    start: int,
    stop: int,
    step: int,
    program: list[_FloatStage],
) -> int: ...
