//! PyO3 registration for GIL-detached native stage executors and fused terminal kernels.

mod common;
#[path = "numeric/float/mod.rs"]
mod float;
#[path = "numeric/integer/mod.rs"]
mod integer;
#[path = "numeric/numeric_mean.rs"]
mod numeric_mean;
#[path = "numeric/numpy_export.rs"]
mod numpy_export;
#[path = "numeric/numpy_group/mod.rs"]
mod numpy_group;
#[path = "relations/pair/mod.rs"]
mod pair;
#[path = "records/pivot.rs"]
mod pivot;
#[path = "records/records.rs"]
mod records;
#[path = "relations/relational/mod.rs"]
mod relational;
#[path = "relations/relational_fixed/mod.rs"]
mod relational_fixed;
#[path = "numeric/scalars/scalar_sort.rs"]
mod scalar_sort;
#[path = "numeric/scalars/scalar_unique.rs"]
mod scalar_unique;
#[path = "records/select.rs"]
mod select;
#[path = "records/unnest.rs"]
mod unnest;
#[path = "records/unpivot.rs"]
mod unpivot;

use crate::common::{ all_exact_dict_rows, direct_dict_field_key };
use crate::float::{
    RollingStatistics,
    aggregate_f64,
    aggregate_f64_buffer_masked,
    aggregate_f64_masked,
    aggregate_f64_range,
    aggregate_f64_range_masked,
    count_f64,
    count_f64_range,
    execute_f64,
    execute_f64_buffer,
    execute_f64_range,
    materialize_f64,
    materialize_f64_buffer,
    materialize_f64_range,
    mean_f64,
    mean_f64_buffer,
    mean_f64_range,
    statistics_f64,
    statistics_f64_range,
    terminal_f64,
    terminal_f64_buffer,
    terminal_f64_probe,
    terminal_f64_range,
};
use crate::integer::{
    aggregate_i64,
    aggregate_i64_buffer_masked,
    aggregate_i64_masked,
    aggregate_i64_range,
    aggregate_i64_range_masked,
    execute_i64,
    execute_i64_buffer,
    execute_i64_range,
    frequencies_exact_prefix,
    frequencies_i64_exact,
    frequencies_iter_prefix,
    materialize_i64,
    materialize_i64_buffer,
    materialize_i64_range,
    mean_i64,
    mean_i64_buffer,
    mean_i64_range,
    statistics_i64,
    statistics_i64_range,
    terminal_i64,
    terminal_i64_probe,
    terminal_i64_range,
};
#[cfg(not(Py_GIL_DISABLED))]
use crate::integer::{ materialize_i64_filter_exact_list, materialize_i64_map_exact_list };
use crate::numeric_mean::{
    mean_exact_iterator_chunk,
    mean_exact_numbers,
    update_mean_f64_buffer,
    update_mean_i64_buffer,
    update_sum_f64_buffer,
};
use crate::numpy_export::pack_i64_exact_sequence;
#[cfg(not(Py_GIL_DISABLED))]
use crate::numpy_group::numpy_group_strided_partial;
use crate::numpy_group::{
    NumpyGroupPartial,
    NumpyGroupState,
    numpy_group_commit,
    numpy_group_finalize,
    numpy_group_partial,
    numpy_group_state,
};
use crate::pair::{
    pair_f64_value_filter_to_dict_exact_prefix,
    pair_f64_value_map_to_dict_exact_prefix,
    pair_i64_row_filter_to_dict_exact_prefix,
    pair_i64_value_filter_to_dict_exact_prefix,
    pair_i64_value_map_to_dict_exact_prefix,
    pair_unique_exact_prefix,
};
use crate::pivot::pivot_exact_dict_rows;
use crate::records::records_from_exact_columns;
use crate::relational::{
    RECORD_GROUP_SUM_MAX_FIELDS,
    RECORD_JOIN_MAX_FIELDS,
    global_sum_i64_dict_rows,
    group_sum_i64_dict_rows,
    group_sum_i64_exact_pairs,
    group_sum_i64_pair_expr_rows,
    group_sum_i64_rows,
    join_hashable_many_direct_records,
    join_hashable_many_exact_dict_records,
    join_hashable_many_records,
    join_hashable_unique_direct_records,
    join_hashable_unique_exact_dict_records,
    join_hashable_unique_records,
    join_i64_many_dict_rows,
    join_i64_unique_dict_rows,
    standard_namedtuple_record_adapter,
};
use crate::scalar_sort::sort_i64_exact_sequence;
use crate::scalar_unique::{
    unique_i64_exact_prefix,
    unique_i64_exact_prefix_cached,
    unique_i64_exact_prefix_identity_cached,
};
use crate::select::{ filter_i64_expr_exact_dict_prefix, select_exact_dict_prefix };
use crate::unnest::unnest_exact_dict_prefix;
use crate::unpivot::unpivot_exact_dict_prefix;
use pyo3::prelude::*;

#[pyfunction]
fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

#[pyfunction]
fn build_profile() -> &'static str {
    if cfg!(debug_assertions) { "debug" } else { "release" }
}

macro_rules! register_pyfunctions {
    ($module:ident, $($function:ident),+ $(,)?) => {
        $(
            $module.add_function(wrap_pyfunction!($function, $module)?)?;
        )+
    };
}

#[pymodule(gil_used = false)]
fn _native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<RollingStatistics>()?;
    module.add_class::<NumpyGroupState>()?;
    module.add_class::<NumpyGroupPartial>()?;
    register_pyfunctions!(
        module,
        version,
        build_profile,
        all_exact_dict_rows,
        direct_dict_field_key,
        mean_exact_iterator_chunk,
        mean_exact_numbers,
        pack_i64_exact_sequence,
        records_from_exact_columns,
        update_mean_f64_buffer,
        update_mean_i64_buffer,
        update_sum_f64_buffer,
        sort_i64_exact_sequence,
        unique_i64_exact_prefix_cached,
        unique_i64_exact_prefix_identity_cached,
        unique_i64_exact_prefix,
        numpy_group_state,
        numpy_group_partial,
        numpy_group_commit,
        numpy_group_finalize
    );
    register_pyfunctions!(
        module,
        execute_i64,
        execute_i64_buffer,
        execute_i64_range,
        frequencies_exact_prefix,
        frequencies_i64_exact,
        frequencies_iter_prefix,
        materialize_i64,
        materialize_i64_buffer,
        materialize_i64_range,
        terminal_i64,
        terminal_i64_probe,
        terminal_i64_range,
        mean_i64,
        mean_i64_range,
        statistics_i64,
        statistics_i64_range,
        aggregate_i64,
        aggregate_i64_range,
        aggregate_i64_masked,
        aggregate_i64_range_masked,
        aggregate_i64_buffer_masked,
        mean_i64_buffer
    );
    #[cfg(not(Py_GIL_DISABLED))]
    register_pyfunctions!(
        module,
        materialize_i64_filter_exact_list,
        materialize_i64_map_exact_list,
        numpy_group_strided_partial
    );
    register_pyfunctions!(
        module,
        execute_f64,
        execute_f64_buffer,
        execute_f64_range,
        materialize_f64,
        materialize_f64_buffer,
        materialize_f64_range,
        terminal_f64,
        terminal_f64_buffer,
        terminal_f64_probe,
        terminal_f64_range,
        mean_f64,
        mean_f64_buffer,
        mean_f64_range,
        statistics_f64,
        statistics_f64_range,
        aggregate_f64,
        aggregate_f64_range,
        aggregate_f64_masked,
        aggregate_f64_buffer_masked,
        aggregate_f64_range_masked,
        count_f64,
        count_f64_range
    );
    register_pyfunctions!(
        module,
        global_sum_i64_dict_rows,
        group_sum_i64_exact_pairs,
        group_sum_i64_pair_expr_rows,
        group_sum_i64_rows,
        group_sum_i64_dict_rows
    );
    module.add("record_group_sum_max_fields", RECORD_GROUP_SUM_MAX_FIELDS)?;
    register_pyfunctions!(
        module,
        join_hashable_many_direct_records,
        join_hashable_many_exact_dict_records,
        join_hashable_many_records,
        join_hashable_unique_direct_records,
        join_hashable_unique_exact_dict_records,
        join_hashable_unique_records,
        join_i64_many_dict_rows,
        join_i64_unique_dict_rows,
        standard_namedtuple_record_adapter
    );
    register_pyfunctions!(
        module,
        filter_i64_expr_exact_dict_prefix,
        select_exact_dict_prefix,
        unnest_exact_dict_prefix,
        unpivot_exact_dict_prefix
    );
    register_pyfunctions!(module, pivot_exact_dict_rows);
    register_pyfunctions!(module, pair_i64_row_filter_to_dict_exact_prefix);
    register_pyfunctions!(module, pair_unique_exact_prefix);
    register_pyfunctions!(
        module,
        pair_i64_value_filter_to_dict_exact_prefix,
        pair_f64_value_filter_to_dict_exact_prefix,
        pair_i64_value_map_to_dict_exact_prefix,
        pair_f64_value_map_to_dict_exact_prefix
    );
    module.add("record_join_max_fields", RECORD_JOIN_MAX_FIELDS)?;
    relational_fixed::register(module)?;
    Ok(())
}

#[cfg(test)]
mod tests;
