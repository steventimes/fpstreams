//! Python-facing adapters for signed-integer kernels.

use super::*;
#[cfg(not(Py_GIL_DISABLED))]
use crate::common::{acquire_i64_buffer, is_exact_sequence_iterator};
use crate::common::{
    extract_i64_buffer, extract_i64_container, kernel_error, materialize_target,
    materialize_values, snapshot_exact_container_prefix,
};
use crate::numeric_mean::{mean_i64_container, sum_i64_container};
#[cfg(not(Py_GIL_DISABLED))]
use pyo3::exceptions::PyOverflowError;
use pyo3::exceptions::{PyMemoryError, PyTypeError, PyValueError};
#[cfg(not(Py_GIL_DISABLED))]
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyDictMethods, PyInt, PyIterator, PyList, PyTuple};
use std::collections::HashMap;

pub(crate) struct I64Range {
    pub(crate) current: i64,
    pub(crate) stop: i64,
    pub(crate) step: i64,
}

/// Retain the kernel's iterator and stage state while polling Python between bounded input blocks.
pub(crate) struct InterruptibleRange<'a> {
    values: I64Range,
    polling: &'a mut RangePolling,
}

struct RangePolling {
    stop: i64,
    poll_at_end: bool,
    error: Option<PyErr>,
}

#[cold]
#[inline(never)]
fn next_range_block(current: i64, step: i64, polling: &mut RangePolling) -> Option<i64> {
    if !polling.poll_at_end {
        return None;
    }
    polling.poll_at_end = false;
    if let Err(signal_error) = Python::attach(|py| py.check_signals()) {
        polling.error = Some(signal_error);
        return None;
    }

    let last = i128::from(current) + 4095 * i128::from(step);
    let end = i128::from(current) + 4096 * i128::from(step);
    let stop = i128::from(polling.stop);
    // Count the last input, rather than the next position, for uneven final stops.
    // Clipping before conversion also preserves the original range's overflow sentinel.
    if step > 0 {
        polling.poll_at_end = last < stop;
        Some(end.min(stop) as i64)
    } else {
        polling.poll_at_end = last > stop;
        Some(end.max(stop) as i64)
    }
}

impl Iterator for InterruptibleRange<'_> {
    type Item = i64;

    #[inline]
    fn next(&mut self) -> Option<i64> {
        if let Some(value) = self.values.next() {
            return Some(value);
        }
        self.values.stop = next_range_block(self.values.current, self.values.step, self.polling)?;
        self.values.next()
    }
}

pub(crate) fn run_interruptible_range<R, F>(py: Python<'_>, values: I64Range, run: F) -> PyResult<R>
where
    R: Send,
    F: FnOnce(InterruptibleRange<'_>) -> Result<R, KernelError> + Send,
{
    let result = py.detach(move || {
        let mut polling = RangePolling {
            stop: values.stop,
            poll_at_end: true,
            error: None,
        };
        let values = InterruptibleRange {
            values: I64Range {
                stop: values.current,
                ..values
            },
            polling: &mut polling,
        };
        let result = run(values);
        match polling.error {
            Some(error) => Err(error),
            None => result.map_err(kernel_error),
        }
    })?;
    py.check_signals()?;
    Ok(result)
}

struct I64FrequencyGroup {
    first_key: Py<PyAny>,
    count: usize,
}

const MAX_NATIVE_FREQUENCY_GROUPS: usize = 256;

fn frequency_allocation_error(_error: std::collections::TryReserveError) -> PyErr {
    PyMemoryError::new_err("could not allocate native frequency groups")
}

fn add_exact_i64_frequency(
    item: &Bound<'_, PyAny>,
    positions: &mut HashMap<i64, usize, SeededI64BuildHasher>,
    groups: &mut Vec<I64FrequencyGroup>,
) -> PyResult<bool> {
    if !item.is_exact_instance_of::<PyInt>() {
        return Ok(false);
    }
    let Ok(value) = item.extract::<i64>() else {
        return Ok(false);
    };
    if let Some(&position) = positions.get(&value) {
        groups[position].count += 1;
        return Ok(true);
    }
    if groups.len() == MAX_NATIVE_FREQUENCY_GROUPS {
        return Ok(false);
    }

    positions
        .try_reserve(1)
        .map_err(frequency_allocation_error)?;
    groups.try_reserve(1).map_err(frequency_allocation_error)?;
    let position = groups.len();
    positions.insert(value, position);
    groups.push(I64FrequencyGroup {
        first_key: item.clone().unbind(),
        count: 1,
    });
    Ok(true)
}

fn materialize_frequency_groups<'py>(
    py: Python<'py>,
    groups: Vec<I64FrequencyGroup>,
) -> PyResult<Bound<'py, PyDict>> {
    let counts = PyDict::new(py);
    for group in groups {
        counts.set_item(group.first_key, group.count)?;
    }
    Ok(counts)
}

fn partial_frequency_result(
    source: &Bound<'_, PyAny>,
    groups: Vec<I64FrequencyGroup>,
    resume_at: usize,
) -> PyResult<Option<Py<PyAny>>> {
    let py = source.py();
    let counts = materialize_frequency_groups(py, groups)?;
    let remainder = PyIterator::from_object(source)?;
    remainder.call_method1("__setstate__", (resume_at,))?;
    let partial = PyTuple::new(py, [counts.as_any(), remainder.as_any()])?;
    Ok(Some(partial.into_any().unbind()))
}

/// Count a bounded exact-i64 prefix, retaining resumable state for a canonical fallback.
#[pyfunction]
pub(crate) fn frequencies_i64_exact(source: &Bound<'_, PyAny>) -> PyResult<Option<Py<PyAny>>> {
    let mut positions = HashMap::with_hasher(SeededI64BuildHasher::random());
    let mut groups = Vec::new();
    if let Ok(values) = source.cast_exact::<PyList>() {
        for (index, item) in values.iter().enumerate() {
            if !add_exact_i64_frequency(&item, &mut positions, &mut groups)? {
                return partial_frequency_result(source, groups, index);
            }
        }
    } else if let Ok(values) = source.cast_exact::<PyTuple>() {
        for (index, item) in values.iter().enumerate() {
            if !add_exact_i64_frequency(&item, &mut positions, &mut groups)? {
                return partial_frequency_result(source, groups, index);
            }
        }
    } else {
        return Ok(None);
    }

    let counts = materialize_frequency_groups(source.py(), groups)?;
    Ok(Some(counts.into_any().unbind()))
}

#[cfg(not(Py_GIL_DISABLED))]
fn callback_free_frequency_key(value: &Bound<'_, PyAny>) -> bool {
    // SAFETY: value owns a live Python reference. Exact builtins cannot override hashing or
    // equality, and every key already in the result is checked against this same set.
    unsafe {
        ffi::PyLong_CheckExact(value.as_ptr()) != 0
            || ffi::PyBool_Check(value.as_ptr()) != 0
            || ffi::PyUnicode_CheckExact(value.as_ptr()) != 0
            || ffi::PyBytes_CheckExact(value.as_ptr()) != 0
            || ffi::PyFloat_CheckExact(value.as_ptr()) != 0
            || value.is_none()
    }
}

type FrequencyPrefix = (Option<Py<PyAny>>, bool);

/// Continue counting exact builtin keys in the final dictionary, without a second group table.
#[pyfunction]
pub(crate) fn frequencies_exact_prefix(
    counts: &Bound<'_, PyAny>,
    source: &Bound<'_, PyAny>,
) -> PyResult<Option<FrequencyPrefix>> {
    #[cfg(not(Py_GIL_DISABLED))]
    if counts.cast_exact::<PyDict>().is_err() || !is_exact_sequence_iterator(source.py(), source)? {
        return Ok(None);
    }
    count_frequency_prefix(counts, source)
}

type OwnedFrequencyPrefix = (Py<PyDict>, Option<Py<PyAny>>, bool);

/// Count an iterator's builtin prefix without exposing the accumulating dictionary to callbacks.
#[pyfunction]
pub(crate) fn frequencies_iter_prefix(
    source: &Bound<'_, PyAny>,
) -> PyResult<Option<OwnedFrequencyPrefix>> {
    let counts = PyDict::new(source.py());
    Ok(count_frequency_prefix(counts.as_any(), source)?
        .map(|(boundary, exhausted)| (counts.unbind(), boundary, exhausted)))
}

fn count_frequency_prefix(
    counts: &Bound<'_, PyAny>,
    source: &Bound<'_, PyAny>,
) -> PyResult<Option<FrequencyPrefix>> {
    #[cfg(Py_GIL_DISABLED)]
    {
        let _ = (counts, source);
        Ok(None)
    }
    #[cfg(not(Py_GIL_DISABLED))]
    {
        let Ok(counts) = counts.cast_exact::<PyDict>() else {
            return Ok(None);
        };
        let py = source.py();
        for (key, count) in counts.iter() {
            if !callback_free_frequency_key(&key)
                || !count.is_exact_instance_of::<PyInt>()
                || count.extract::<usize>().is_err()
            {
                return Ok(None);
            }
        }
        for (index, item) in source.try_iter()?.enumerate() {
            if index % 1024 == 0 {
                py.check_signals()?;
            }
            let item = item?;
            if !callback_free_frequency_key(&item) {
                return Ok(Some((Some(item.unbind()), false)));
            }
            // SAFETY: counts and item are live under the GIL. Exact builtin keys cannot
            // dispatch user protocols, so the borrowed count stays valid through conversion.
            let previous = unsafe { ffi::PyDict_GetItemWithError(counts.as_ptr(), item.as_ptr()) };
            let count = if previous.is_null() {
                if !(unsafe { ffi::PyErr_Occurred() }).is_null() {
                    return Err(PyErr::fetch(py));
                }
                1
            } else {
                if (unsafe { ffi::PyLong_CheckExact(previous) }) == 0 {
                    return Ok(Some((Some(item.unbind()), false)));
                }
                // SAFETY: previous is an exact int, so conversion cannot call __index__.
                let previous = unsafe { ffi::PyLong_AsSize_t(previous) };
                if previous == usize::MAX {
                    if !(unsafe { ffi::PyErr_Occurred() }).is_null() {
                        drop(PyErr::fetch(py));
                    }
                    // Python must perform the increment if the count exceeds this ABI's
                    // integer width. Return the current key before updating its count.
                    return Ok(Some((Some(item.unbind()), false)));
                }
                previous + 1
            };
            counts.set_item(item, count)?;
        }
        Ok(Some((None, true)))
    }
}

impl Iterator for I64Range {
    type Item = i64;

    fn next(&mut self) -> Option<Self::Item> {
        let finished = if self.step > 0 {
            self.current >= self.stop
        } else {
            self.current <= self.stop
        };
        if finished {
            return None;
        }
        let value = self.current;
        self.current = self.current.checked_add(self.step).unwrap_or(self.stop);
        Some(value)
    }
}

#[pyfunction]
pub(crate) fn execute_i64(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    program: Program,
) -> PyResult<Vec<i64>> {
    let values = extract_i64_container(values)?;
    py.detach(move || run_values(values, program))
        .map_err(kernel_error)
}

/// Snapshot an external i64 buffer before running a fused pipeline.
#[pyfunction]
pub(crate) fn execute_i64_buffer(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    program: Program,
) -> PyResult<Vec<i64>> {
    let values = extract_i64_buffer(values)?;
    py.detach(move || run_values(values, program))
        .map_err(kernel_error)
}

#[pyfunction]
pub(crate) fn execute_i64_range(
    py: Python<'_>,
    start: i64,
    stop: i64,
    step: i64,
    program: Program,
) -> PyResult<Vec<i64>> {
    if step == 0 {
        return Err(PyValueError::new_err("range step cannot be zero"));
    }
    let values = I64Range {
        current: start,
        stop,
        step,
    };
    run_interruptible_range(py, values, move |values| run_values(values, program))
}

/// Run a fused i64 program detached, then build the requested terminal container once.
#[pyfunction]
pub(crate) fn materialize_i64(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    program: Program,
    target: u8,
) -> PyResult<Py<PyAny>> {
    let target = materialize_target(target)?;
    let values = extract_i64_container(values)?;
    let output = py
        .detach(move || run_values(values, program))
        .map_err(kernel_error)?;
    materialize_values(py, output, target)
}

#[cfg(not(Py_GIL_DISABLED))]
fn validate_direct_i64_expression(
    instructions: &[Instruction],
) -> Result<(usize, bool), KernelError> {
    let mut depth = 0_usize;
    let mut stack_capacity = 0_usize;
    let mut contains_item = false;
    for &(opcode, _) in instructions {
        match opcode {
            0 | 1 => {
                depth = depth.checked_add(1).ok_or(KernelError::InvalidProgram(
                    "expression stack capacity overflow",
                ))?;
                stack_capacity = stack_capacity.max(depth);
                contains_item |= opcode == 0;
            }
            2..=6 | 8..=15 => {
                if depth < 2 {
                    return Err(KernelError::InvalidProgram("expression stack underflow"));
                }
                depth -= 1;
            }
            7 | 16 | 17 => {
                if depth == 0 {
                    return Err(KernelError::InvalidProgram("expression stack underflow"));
                }
            }
            _ => {
                return Err(KernelError::InvalidProgram("unknown expression opcode"));
            }
        }
    }
    if depth != 1 {
        return Err(KernelError::InvalidProgram(
            "expression must leave exactly one value",
        ));
    }
    Ok((stack_capacity, contains_item))
}

#[cfg(not(Py_GIL_DISABLED))]
fn validate_direct_i64_map(instructions: &[Instruction]) -> Result<usize, KernelError> {
    let (stack_capacity, contains_item) = validate_direct_i64_expression(instructions)?;
    if !contains_item {
        return Err(KernelError::InvalidProgram(
            "direct map expression must reference item",
        ));
    }
    if !matches!(instructions.last(), Some((2..=5 | 7, _))) {
        return Err(KernelError::InvalidProgram(
            "direct map expression root must be add, subtract, multiply, floor-divide, or negate",
        ));
    }
    Ok(stack_capacity)
}

#[cfg(not(Py_GIL_DISABLED))]
fn direct_i64_expression_stack(
    expression: &PreparedExpression,
    stack_capacity: usize,
) -> PyResult<Vec<i64>> {
    let mut stack = Vec::new();
    if matches!(expression, PreparedExpression::Bytecode(_)) {
        stack.try_reserve_exact(stack_capacity).map_err(|_| {
            PyMemoryError::new_err("could not allocate direct i64 expression stack")
        })?;
    }
    Ok(stack)
}

/// Materialize one validated exact-integer map directly into a fresh Python list.
#[cfg(not(Py_GIL_DISABLED))]
#[pyfunction]
pub(crate) fn materialize_i64_map_exact_list(
    py: Python<'_>,
    source: &Bound<'_, PyAny>,
    instructions: Vec<Instruction>,
) -> PyResult<Option<Py<PyAny>>> {
    let stack_capacity = validate_direct_i64_map(&instructions).map_err(kernel_error)?;
    let is_list = if source.cast_exact::<PyList>().is_ok() {
        true
    } else if source.cast_exact::<PyTuple>().is_ok() {
        false
    } else {
        return Ok(None);
    };
    let expression = prepare_expression(instructions);
    let mut stack = direct_i64_expression_stack(&expression, stack_capacity)?;

    // Signal handlers run only while no private result exists or after it is fully initialized.
    // The attached fill itself contains no callbacks, signal checks, or detached work.
    py.check_signals()?;
    let length = unsafe {
        if is_list {
            ffi::PyList_Size(source.as_ptr())
        } else {
            ffi::PyTuple_Size(source.as_ptr())
        }
    };
    if length < 0 {
        return Err(PyErr::fetch(py));
    }
    // SAFETY: PyList_New returns one owned reference or sets a Python exception. Keeping the
    // result in Bound makes every successfully filled slot and every remaining null slot safe
    // to release together on a later decline.
    let output = unsafe { Bound::from_owned_ptr_or_err(py, ffi::PyList_New(length))? };

    for index in 0..length {
        // SAFETY: source is an exact list/tuple held under the GIL for the entire fill.
        let item = unsafe {
            if is_list {
                ffi::PyList_GetItem(source.as_ptr(), index)
            } else {
                ffi::PyTuple_GetItem(source.as_ptr(), index)
            }
        };
        if item.is_null() {
            return Err(PyErr::fetch(py));
        }
        if (unsafe { ffi::PyLong_CheckExact(item) }) == 0 {
            return Ok(None);
        }
        let value = unsafe { ffi::PyLong_AsLongLong(item) };
        if value == -1 && !(unsafe { ffi::PyErr_Occurred() }).is_null() {
            let error = PyErr::fetch(py);
            if error.is_instance_of::<PyOverflowError>(py) {
                return Ok(None);
            }
            return Err(error);
        }
        let mapped = match expression.evaluate(value, &mut stack) {
            Ok(mapped) => mapped,
            Err(KernelError::Overflow | KernelError::DivisionByZero) => {
                return Ok(None);
            }
            Err(error @ KernelError::InvalidProgram(_)) => {
                return Err(kernel_error(error));
            }
        };
        // LP64 exposes the narrower PyLong constructor while LLP64 retains the full-width ABI.
        let mapped_pointer = unsafe {
            if std::mem::size_of::<std::os::raw::c_long>() == std::mem::size_of::<i64>() {
                ffi::PyLong_FromLong(mapped as std::os::raw::c_long)
            } else {
                ffi::PyLong_FromLongLong(mapped)
            }
        };
        let mapped_object = unsafe { Bound::from_owned_ptr_or_err(py, mapped_pointer)? };
        // SAFETY: index names a null slot in this new list. Stable-ABI PyList_SetItem steals
        // mapped_object on both success and failure, so no Rust owner may wrap that pointer.
        if (unsafe { ffi::PyList_SetItem(output.as_ptr(), index, mapped_object.into_ptr()) }) != 0 {
            return Err(PyErr::fetch(py));
        }
    }
    py.check_signals()?;
    Ok(Some(output.unbind()))
}

/// Filter one exact-integer sequence directly into a list of its original Python objects.
#[cfg(not(Py_GIL_DISABLED))]
#[pyfunction]
pub(crate) fn materialize_i64_filter_exact_list(
    py: Python<'_>,
    source: &Bound<'_, PyAny>,
    instructions: Vec<Instruction>,
    negated: bool,
) -> PyResult<Option<Py<PyAny>>> {
    let (stack_capacity, _) =
        validate_direct_i64_expression(&instructions).map_err(kernel_error)?;
    let is_list = if source.cast_exact::<PyList>().is_ok() {
        true
    } else if source.cast_exact::<PyTuple>().is_ok() {
        false
    } else {
        return Ok(None);
    };
    let expression = prepare_expression(instructions);
    let mut stack = direct_i64_expression_stack(&expression, stack_capacity)?;

    py.check_signals()?;
    let length = unsafe {
        if is_list {
            ffi::PyList_Size(source.as_ptr())
        } else {
            ffi::PyTuple_Size(source.as_ptr())
        }
    };
    if length < 0 {
        return Err(PyErr::fetch(py));
    }
    // SAFETY: PyList_New returns one owned reference or sets a Python exception. An empty list
    // remains valid after every successful append, so Bound can release it on any later error.
    let output = unsafe { Bound::from_owned_ptr_or_err(py, ffi::PyList_New(0))? };

    for index in 0..length {
        // SAFETY: source is an exact list/tuple held under the GIL. Both getters return a
        // borrowed reference; PyList_Append increments it when the predicate keeps the item.
        let item = unsafe {
            if is_list {
                ffi::PyList_GetItem(source.as_ptr(), index)
            } else {
                ffi::PyTuple_GetItem(source.as_ptr(), index)
            }
        };
        if item.is_null() {
            return Err(PyErr::fetch(py));
        }
        if (unsafe { ffi::PyLong_CheckExact(item) }) == 0 {
            return Ok(None);
        }
        let value = unsafe { ffi::PyLong_AsLongLong(item) };
        if value == -1 && !(unsafe { ffi::PyErr_Occurred() }).is_null() {
            let error = PyErr::fetch(py);
            if error.is_instance_of::<PyOverflowError>(py) {
                return Ok(None);
            }
            return Err(error);
        }
        let predicate = match expression.evaluate(value, &mut stack) {
            Ok(predicate) => predicate != 0,
            Err(KernelError::Overflow | KernelError::DivisionByZero) => {
                return Ok(None);
            }
            Err(error @ KernelError::InvalidProgram(_)) => {
                return Err(kernel_error(error));
            }
        };
        if predicate == negated {
            continue;
        }
        // SAFETY: output is the private exact list created above. Stable-ABI PyList_Append
        // borrows item and increments its reference on success; it never steals this pointer.
        if (unsafe { ffi::PyList_Append(output.as_ptr(), item) }) != 0 {
            return Err(PyErr::fetch(py));
        }
    }
    py.check_signals()?;
    Ok(Some(output.unbind()))
}

/// Materialize an early-take i64 program without copying or scanning its unreachable tail.
#[cfg(not(Py_GIL_DISABLED))]
#[pyfunction]
pub(crate) fn materialize_i64_take_exact_list(
    py: Python<'_>,
    source: &Bound<'_, PyAny>,
    program: Program,
) -> PyResult<Option<Py<PyAny>>> {
    let is_list = if source.cast_exact::<PyList>().is_ok() {
        true
    } else if source.cast_exact::<PyTuple>().is_ok() {
        false
    } else {
        return Ok(None);
    };
    if !program.iter().any(|(kind, _)| *kind == 3) {
        return Ok(None);
    }
    let length = unsafe {
        if is_list {
            ffi::PyList_Size(source.as_ptr())
        } else {
            ffi::PyTuple_Size(source.as_ptr())
        }
    };
    if length < 0 {
        return Err(PyErr::fetch(py));
    }
    let mut stages = prepare(program).map_err(kernel_error)?;
    if stages
        .iter()
        .any(|stage| stage.kind == 3 && stage.remaining == 0)
    {
        return Ok(Some(PyList::empty(py).into_any().unbind()));
    }
    let mut output = Vec::new();
    let mut stack = Vec::new();
    py.check_signals()?;
    for index in 0..length {
        let item = unsafe {
            if is_list {
                ffi::PyList_GetItem(source.as_ptr(), index)
            } else {
                ffi::PyTuple_GetItem(source.as_ptr(), index)
            }
        };
        if item.is_null() {
            return Err(PyErr::fetch(py));
        }
        if (unsafe { ffi::PyLong_CheckExact(item) }) == 0 {
            return Ok(None);
        }
        let value = unsafe { ffi::PyLong_AsLongLong(item) };
        if value == -1 && !(unsafe { ffi::PyErr_Occurred() }).is_null() {
            let error = PyErr::fetch(py);
            if error.is_instance_of::<PyOverflowError>(py) {
                return Ok(None);
            }
            return Err(error);
        }
        let mut emit = |selected| {
            output.push(selected);
            Ok(std::ops::ControlFlow::Continue(()))
        };
        match process_value(&mut stages, value, &mut stack, &mut emit) {
            Ok(std::ops::ControlFlow::Continue(())) => {}
            Ok(std::ops::ControlFlow::Break(_)) => break,
            Err(KernelError::Overflow) => return Ok(None),
            Err(error) => return Err(kernel_error(error)),
        }
    }
    py.check_signals()?;
    Ok(Some(PyList::new(py, output)?.into_any().unbind()))
}

/// Snapshot an external i64 buffer and build its fused terminal collection once.
#[pyfunction]
pub(crate) fn materialize_i64_buffer(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    program: Program,
    target: u8,
) -> PyResult<Py<PyAny>> {
    let target = materialize_target(target)?;
    let values = extract_i64_buffer(values)?;
    let output = py
        .detach(move || run_i64_buffer_materialization(values, program))
        .map_err(kernel_error)?;
    materialize_values(py, output, target)
}

/// Range-specialized counterpart of ``materialize_i64``.
#[pyfunction]
pub(crate) fn materialize_i64_range(
    py: Python<'_>,
    start: i64,
    stop: i64,
    step: i64,
    program: Program,
    target: u8,
) -> PyResult<Py<PyAny>> {
    let target = materialize_target(target)?;
    if step == 0 {
        return Err(PyValueError::new_err("range step cannot be zero"));
    }
    let values = I64Range {
        current: start,
        stop,
        step,
    };
    let output = run_interruptible_range(py, values, move |values| run_values(values, program))?;
    materialize_values(py, output, target)
}

#[pyfunction]
pub(crate) fn terminal_i64(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    program: Program,
    terminal: u8,
) -> PyResult<Option<i128>> {
    if program.is_empty() && terminal == 1 {
        return sum_i64_container(values).map(Some);
    }
    let values = extract_i64_container(values)?;
    let result = py
        .detach(move || run_terminal(values, program, terminal))
        .map_err(kernel_error)?;
    Ok(result.map(i128::from))
}

fn extract_i64_item(value: &Bound<'_, PyAny>) -> PyResult<i64> {
    if !value.is_exact_instance_of::<PyInt>() {
        return Err(PyTypeError::new_err(
            "native i64 container probes require exact integers",
        ));
    }
    value.extract()
}

/// Probe only a bounded prefix of an exact Python container without building a Vec.
///
/// The return value is ``(completed, result)``. ``completed`` is false only when
/// the budget ended before first/any/all could be decided; callers then restart
/// the existing detached bulk kernel from the beginning to retain full-scan speed.
#[pyfunction]
pub(crate) fn terminal_i64_probe(
    values: &Bound<'_, PyAny>,
    program: Program,
    terminal: u8,
    max_items: usize,
) -> PyResult<(bool, Option<i64>)> {
    if !(5..=7).contains(&terminal) {
        return Err(kernel_error(KernelError::InvalidProgram(
            "container probes require first, any, or all",
        )));
    }
    let (items, exhausted) = snapshot_exact_container_prefix(values, max_items)?;
    let mut stages = prepare(program).map_err(kernel_error)?;
    let mut result = match terminal {
        5 => None,
        6 => Some(0),
        7 => Some(1),
        _ => unreachable!(),
    };
    if stages
        .iter()
        .any(|stage| stage.kind == 3 && stage.remaining == 0)
    {
        return Ok((true, result));
    }

    let mut stack = Vec::new();
    for item in items {
        let value = extract_i64_item(item.bind(values.py()))?;
        let mut emit = |value| {
            let stop = match terminal {
                5 => {
                    result = Some(value);
                    true
                }
                6 if value != 0 => {
                    result = Some(1);
                    true
                }
                7 if value == 0 => {
                    result = Some(0);
                    true
                }
                6 | 7 => false,
                _ => unreachable!(),
            };
            Ok(if stop {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            })
        };
        if process_value(&mut stages, value, &mut stack, &mut emit)
            .map_err(kernel_error)?
            .is_break()
        {
            return Ok((true, result));
        }
    }
    Ok((exhausted, if exhausted { result } else { None }))
}

#[pyfunction]
pub(crate) fn terminal_i64_range(
    py: Python<'_>,
    start: i64,
    stop: i64,
    step: i64,
    program: Program,
    terminal: u8,
) -> PyResult<Option<i64>> {
    if step == 0 {
        return Err(PyValueError::new_err("range step cannot be zero"));
    }
    let values = I64Range {
        current: start,
        stop,
        step,
    };
    run_interruptible_range(py, values, move |values| {
        run_terminal(values, program, terminal)
    })
}

#[pyfunction]
pub(crate) fn statistics_i64(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    program: Program,
) -> PyResult<(u64, f64, f64)> {
    let values = extract_i64_container(values)?;
    py.detach(move || run_i64_statistics(values, program))
        .map_err(kernel_error)
}

#[pyfunction]
pub(crate) fn statistics_i64_range(
    py: Python<'_>,
    start: i64,
    stop: i64,
    step: i64,
    program: Program,
) -> PyResult<(u64, f64, f64)> {
    if step == 0 {
        return Err(PyValueError::new_err("range step cannot be zero"));
    }
    let values = I64Range {
        current: start,
        stop,
        step,
    };
    run_interruptible_range(py, values, move |values| {
        run_i64_statistics(values, program)
    })
}

#[pyfunction]
pub(crate) fn mean_i64(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    program: Program,
) -> PyResult<Option<f64>> {
    if program.is_empty() {
        return mean_i64_container(values);
    }
    let values = extract_i64_container(values)?;
    py.detach(move || run_i64_mean(values, program))
        .map_err(kernel_error)
}

#[pyfunction]
pub(crate) fn mean_i64_range(
    py: Python<'_>,
    start: i64,
    stop: i64,
    step: i64,
    program: Program,
) -> PyResult<Option<f64>> {
    if step == 0 {
        return Err(PyValueError::new_err("range step cannot be zero"));
    }
    let values = I64Range {
        current: start,
        stop,
        step,
    };
    run_interruptible_range(py, values, move |values| run_i64_mean(values, program))
}

/// Reduce an owned snapshot of a validated external i64 buffer through the compensated mean state.
#[cfg(any(test, Py_GIL_DISABLED))]
pub(crate) fn mean_i64_buffer_snapshot(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    program: Program,
) -> PyResult<Option<f64>> {
    let values = extract_i64_buffer(values)?;
    if program.is_empty() {
        return py
            .detach(move || run_i64_identity_mean_by(&values, |value| *value))
            .map_err(kernel_error);
    }
    py.detach(move || run_i64_mean(values, program))
        .map_err(kernel_error)
}

/// Reduce an i64 buffer without allocating on GIL-enabled builds.
///
/// The buffer protocol keeps the export valid while every compiled stage and the terminal run
/// under the GIL. Free-threaded Python retains the owned-snapshot path because attachment alone
/// does not exclude concurrent writers.
#[pyfunction]
pub(crate) fn mean_i64_buffer(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    program: Program,
) -> PyResult<Option<f64>> {
    #[cfg(not(Py_GIL_DISABLED))]
    {
        if program.is_empty() {
            let result = {
                let buffer = acquire_i64_buffer(values)?;
                if buffer.item_count() == 0 {
                    run_i64_identity_mean(std::iter::empty())
                } else {
                    let slice = crate::common::contiguous_buffer_values(Some(&buffer), py)
                        .ok_or_else(|| {
                            PyTypeError::new_err(
                                "native i64 buffers require one C-contiguous dimension",
                            )
                        })?;
                    run_i64_identity_mean(slice)
                }
            };
            py.check_signals()?;
            return result.map_err(kernel_error);
        }
        let result = {
            let buffer = acquire_i64_buffer(values)?;
            if buffer.item_count() == 0 {
                run_i64_mean(std::iter::empty(), program)
            } else {
                let slice = crate::common::contiguous_buffer_values(Some(&buffer), py).ok_or_else(
                    || {
                        PyTypeError::new_err(
                            "native i64 buffers require one C-contiguous dimension",
                        )
                    },
                )?;
                run_i64_mean(slice, program)
            }
        };
        py.check_signals()?;
        result.map_err(kernel_error)
    }
    #[cfg(Py_GIL_DISABLED)]
    {
        mean_i64_buffer_snapshot(py, values, program)
    }
}

#[pyfunction]
pub(crate) fn aggregate_i64(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    program: Program,
) -> PyResult<I64AggregateSnapshot> {
    let values = extract_i64_container(values)?;
    py.detach(move || run_i64_aggregate(values, program))
        .map_err(kernel_error)
}

#[pyfunction]
pub(crate) fn aggregate_i64_range(
    py: Python<'_>,
    start: i64,
    stop: i64,
    step: i64,
    program: Program,
) -> PyResult<I64AggregateSnapshot> {
    if step == 0 {
        return Err(PyValueError::new_err("range step cannot be zero"));
    }
    let values = I64Range {
        current: start,
        stop,
        step,
    };
    run_interruptible_range(py, values, move |values| run_i64_aggregate(values, program))
}

/// Compute only requested aggregate fields while preserving the established snapshot schema.
#[pyfunction]
pub(crate) fn aggregate_i64_masked(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    program: Program,
    mask: u8,
) -> PyResult<I64AggregateSnapshot> {
    let values = extract_i64_container(values)?;
    py.detach(move || run_i64_aggregate_masked(values, program, mask))
        .map_err(kernel_error)
}

/// Reduce an owned snapshot of a validated external i64 buffer into requested aggregate fields.
#[cfg(any(test, Py_GIL_DISABLED))]
pub(crate) fn aggregate_i64_buffer_masked_snapshot(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    program: Program,
    mask: u8,
) -> PyResult<I64AggregateSnapshot> {
    let values = extract_i64_buffer(values)?;
    if program.is_empty() {
        return py
            .detach(move || run_i64_identity_aggregate_masked(values, mask))
            .map_err(kernel_error);
    }
    py.detach(move || run_i64_aggregate_masked(values, program, mask))
        .map_err(kernel_error)
}

/// Reduce an i64 buffer directly through its pinned export on GIL-enabled builds.
///
/// Attached builds keep both the GIL and the export until every compiled stage finishes, then
/// release the export before checking signals. Free-threaded builds retain the owned snapshot.
#[pyfunction]
pub(crate) fn aggregate_i64_buffer_masked(
    py: Python<'_>,
    values: &Bound<'_, PyAny>,
    program: Program,
    mask: u8,
) -> PyResult<I64AggregateSnapshot> {
    #[cfg(not(Py_GIL_DISABLED))]
    {
        if program.is_empty() {
            let result = {
                let buffer = acquire_i64_buffer(values)?;
                if buffer.item_count() == 0 {
                    run_i64_identity_aggregate_masked(std::iter::empty(), mask)
                } else {
                    let slice = crate::common::contiguous_buffer_values(Some(&buffer), py)
                        .ok_or_else(|| {
                            PyTypeError::new_err(
                                "native i64 buffers require one C-contiguous dimension",
                            )
                        })?;
                    match mask {
                        AGGREGATE_MINIMUM => {
                            Ok((0, 0, reduce_i64_min_by(slice), None, None, None, 0.0, 0.0))
                        }
                        AGGREGATE_MAXIMUM => {
                            Ok((0, 0, None, reduce_i64_max_by(slice), None, None, 0.0, 0.0))
                        }
                        _ => run_i64_identity_aggregate_masked(slice, mask),
                    }
                }
            };
            py.check_signals()?;
            return result.map_err(kernel_error);
        }
        let result = {
            let buffer = acquire_i64_buffer(values)?;
            if buffer.item_count() == 0 {
                run_i64_aggregate_masked(std::iter::empty(), program, mask)
            } else {
                let slice = crate::common::contiguous_buffer_values(Some(&buffer), py).ok_or_else(
                    || {
                        PyTypeError::new_err(
                            "native i64 buffers require one C-contiguous dimension",
                        )
                    },
                )?;
                run_i64_aggregate_masked(slice, program, mask)
            }
        };
        py.check_signals()?;
        result.map_err(kernel_error)
    }
    #[cfg(Py_GIL_DISABLED)]
    {
        aggregate_i64_buffer_masked_snapshot(py, values, program, mask)
    }
}

/// Range-specialized counterpart of ``aggregate_i64_masked``.
#[pyfunction]
pub(crate) fn aggregate_i64_range_masked(
    py: Python<'_>,
    start: i64,
    stop: i64,
    step: i64,
    program: Program,
    mask: u8,
) -> PyResult<I64AggregateSnapshot> {
    if step == 0 {
        return Err(PyValueError::new_err("range step cannot be zero"));
    }
    let values = I64Range {
        current: start,
        stop,
        step,
    };
    run_interruptible_range(py, values, move |values| {
        run_i64_aggregate_masked(values, program, mask)
    })
}
