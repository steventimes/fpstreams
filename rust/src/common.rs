//! Shared exact-container guards, native-kernel errors, and one-pass aggregate state.

use pyo3::buffer::{Element, PyBuffer, PyUntypedBuffer};
use pyo3::exceptions::{PyOverflowError, PyTypeError, PyValueError, PyZeroDivisionError};
use pyo3::ffi;
use pyo3::prelude::*;
#[cfg(Py_GIL_DISABLED)]
use pyo3::sync::critical_section::with_critical_section;
use pyo3::types::{PyFloat, PyInt, PyList, PySet, PyTuple};

/// Read a contiguous exported buffer without forming a Rust reference to its contents.
///
/// The export remains borrowed for the iterator lifetime. Callers keep Python attached and
/// consume the iterator in their callback-free scan before releasing the export or checking
/// signals, just as for strided buffer scans. No element references escape to Python.
pub(crate) fn contiguous_buffer_values<'a, T: Element>(
    buffer: Option<&'a PyBuffer<T>>,
    _py: Python<'a>,
) -> Option<impl ExactSizeIterator<Item = T> + 'a> {
    let (pointer, count) = match buffer {
        Some(buffer) => (
            buffer.as_slice_ptr()?.as_ptr().cast::<T>(),
            buffer.item_count(),
        ),
        None => (std::ptr::NonNull::<T>::dangling().as_ptr(), 0),
    };
    Some((0..count).map(move |index| {
        // SAFETY: PyBuffer validated element size, format and alignment; the live export
        // retains the contiguous allocation, and index is below its fixed element count.
        // Read a value through the raw pointer instead of borrowing Python-owned memory.
        unsafe { pointer.add(index).read() }
    }))
}

// Keep these bit positions synchronized with ``NativeAggregateField`` in
// ``collecting/aggregate_program.py``.  The masked ABI still returns the
// established eight-slot snapshot; unrequested slots contain their empty
// sentinel and must never be read by a finalizer.
pub(crate) const AGGREGATE_COUNT: u8 = 1 << 0;
pub(crate) const AGGREGATE_TOTAL: u8 = 1 << 1;
pub(crate) const AGGREGATE_MINIMUM: u8 = 1 << 2;
pub(crate) const AGGREGATE_MAXIMUM: u8 = 1 << 3;
pub(crate) const AGGREGATE_FIRST: u8 = 1 << 4;
pub(crate) const AGGREGATE_LAST: u8 = 1 << 5;
pub(crate) const AGGREGATE_MEAN: u8 = 1 << 6;
pub(crate) const AGGREGATE_M2: u8 = 1 << 7;

pub(crate) fn validate_aggregate_mask(mask: u8) -> Result<u8, KernelError> {
    if mask == 0 {
        return Err(KernelError::InvalidProgram(
            "native aggregate mask must request at least one field",
        ));
    }
    Ok(mask)
}

/// Accept only the builtin list and tuple iterator implementations.
///
/// Constructing the canonical iterators through public APIs keeps the abi3 extension independent
/// of CPython's private concrete iterator symbols. Exact-type comparison cannot invoke user code.
#[cfg(not(Py_GIL_DISABLED))]
#[inline]
pub(crate) fn is_exact_sequence_iterator(
    py: Python<'_>,
    source: &Bound<'_, PyAny>,
) -> PyResult<bool> {
    let list_iterator = PyList::empty(py).as_any().try_iter()?;
    let tuple_iterator = PyTuple::empty(py).as_any().try_iter()?;
    // SAFETY: all three objects are live and Py_TYPE cannot dispatch Python code.
    let source_type = unsafe { ffi::Py_TYPE(source.as_ptr()) };
    Ok(
        source_type == unsafe { ffi::Py_TYPE(list_iterator.as_ptr()) }
            || source_type == unsafe { ffi::Py_TYPE(tuple_iterator.as_ptr()) },
    )
}

/// Prove an exact dictionary has only exact string keys without dispatching key protocols.
#[cfg(not(Py_GIL_DISABLED))]
#[inline]
pub(crate) fn exact_dict_has_only_string_keys(
    py: Python<'_>,
    row: *mut ffi::PyObject,
) -> PyResult<bool> {
    exact_dict_has_only_string_keys_up_to(py, row, ffi::Py_ssize_t::MAX)
}

/// Prove exact string keys while periodically honoring pending Python signals.
#[cfg(not(Py_GIL_DISABLED))]
#[inline]
pub(crate) fn exact_dict_has_only_string_keys_interruptible(
    py: Python<'_>,
    row: *mut ffi::PyObject,
) -> PyResult<bool> {
    exact_dict_has_only_string_keys_impl(py, row, ffi::Py_ssize_t::MAX, true)
}

/// Prove exact string keys while declining dictionaries above a fixed field count.
#[cfg(not(Py_GIL_DISABLED))]
#[inline]
pub(crate) fn exact_dict_has_only_string_keys_up_to(
    py: Python<'_>,
    row: *mut ffi::PyObject,
    max_fields: ffi::Py_ssize_t,
) -> PyResult<bool> {
    exact_dict_has_only_string_keys_impl(py, row, max_fields, false)
}

#[cfg(not(Py_GIL_DISABLED))]
#[inline]
fn exact_dict_has_only_string_keys_impl(
    py: Python<'_>,
    row: *mut ffi::PyObject,
    max_fields: ffi::Py_ssize_t,
    check_signals: bool,
) -> PyResult<bool> {
    // SAFETY: the attached GIL keeps this exact dictionary stable and PyDict_Size cannot
    // dispatch Python code.
    let field_count = unsafe { ffi::PyDict_Size(row) };
    if field_count < 0 {
        return Err(PyErr::fetch(py));
    }
    if field_count > max_fields {
        return Ok(false);
    }
    let mut position = 0;
    let mut field = core::ptr::null_mut();
    let mut ignored_value = core::ptr::null_mut();
    for field_index in 0..field_count {
        if check_signals && field_index != 0 && field_index % 4096 == 0 {
            py.check_signals()?;
        }
        // SAFETY: PyDict_Next returns borrowed entries and never invokes key protocols.
        if unsafe { ffi::PyDict_Next(row, &mut position, &mut field, &mut ignored_value) } == 0 {
            return Ok(false);
        }
        if unsafe { ffi::PyUnicode_CheckExact(field) } == 0 {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(Py_GIL_DISABLED)]
fn extract_exact_i64_item(value: &Bound<'_, PyAny>) -> PyResult<i64> {
    if !value.is_exact_instance_of::<PyInt>() {
        return Err(PyTypeError::new_err(
            "native i64 containers require exact integers",
        ));
    }
    // Exact PyInt extraction preserves PyO3's OverflowError for values
    // outside signed i64 without permitting subclass protocol dispatch.
    value.extract()
}

#[cfg(not(Py_GIL_DISABLED))]
#[inline(always)]
/// Extract one borrowed exact integer without dispatching Python protocols.
///
/// # Safety
///
/// `value` must be a valid, non-null borrowed Python object for the lifetime of `py`.
unsafe fn extract_exact_i64_ptr(py: Python<'_>, value: *mut ffi::PyObject) -> PyResult<i64> {
    if unsafe { ffi::PyLong_CheckExact(value) } == 0 {
        return Err(PyTypeError::new_err(
            "native i64 containers require exact integers",
        ));
    }
    // SAFETY: the exact-type check excludes protocol dispatch.  CPython returns
    // -1 both as a valid value and as an error sentinel, so inspect the error indicator.
    let output = unsafe { ffi::PyLong_AsLongLong(value) };
    if output == -1 && unsafe { !ffi::PyErr_Occurred().is_null() } {
        return Err(PyErr::fetch(py));
    }
    Ok(output)
}

fn extract_exact_f64_item(value: &Bound<'_, PyAny>, allow_integers: bool) -> PyResult<f64> {
    let exact_float = value.is_exact_instance_of::<PyFloat>();
    let permitted_integer = allow_integers && value.is_exact_instance_of::<PyInt>();
    if !(exact_float || permitted_integer) {
        return Err(PyTypeError::new_err(if allow_integers {
            "native f64 containers require exact floats or integers"
        } else {
            "native f64 containers require exact floats"
        }));
    }
    // PyFloat_AsDouble also raises OverflowError for an exact integer that
    // cannot be represented as f64; exact-type validation prevents hooks.
    value.extract()
}

/// Copy an exact built-in integer container without invoking ``__index__``.
///
/// The full snapshot is deliberately taken while the GIL is held.  Exact
/// container and item checks make every indexed read non-reentrant; only after
/// the owned Rust vector exists may the compute-heavy kernel detach.
#[cfg(not(Py_GIL_DISABLED))]
pub(crate) fn snapshot_exact_i64_sequence(values: &Bound<'_, PyAny>) -> PyResult<Vec<i64>> {
    let py = values.py();
    if values.is_exact_instance_of::<PyList>() {
        let list = values.cast::<PyList>()?;
        let length = list.len();
        let mut output = Vec::with_capacity(length);
        for index in 0..length {
            // SAFETY: an exact list cannot resize while the GIL is held, and index is in bounds.
            let value = unsafe { ffi::PyList_GetItem(list.as_ptr(), index as ffi::Py_ssize_t) };
            // SAFETY: the in-bounds item remains a valid borrowed reference while the GIL is held.
            output.push(unsafe { extract_exact_i64_ptr(py, value) }?);
        }
        return Ok(output);
    }
    if values.is_exact_instance_of::<PyTuple>() {
        let tuple = values.cast::<PyTuple>()?;
        let length = tuple.len();
        let mut output = Vec::with_capacity(length);
        for index in 0..length {
            // SAFETY: exact tuples are immutable and index is in bounds.
            let value = unsafe { ffi::PyTuple_GetItem(tuple.as_ptr(), index as ffi::Py_ssize_t) };
            // SAFETY: the in-bounds tuple item is a valid borrowed reference for the tuple's life.
            output.push(unsafe { extract_exact_i64_ptr(py, value) }?);
        }
        return Ok(output);
    }
    Err(PyTypeError::new_err(
        "native numeric sources require an exact list or tuple",
    ))
}

#[cfg(Py_GIL_DISABLED)]
fn snapshot_exact_i64_list(
    values: &Bound<'_, PyAny>,
    list: &Bound<'_, PyList>,
) -> PyResult<Vec<i64>> {
    let py = values.py();
    with_critical_section(values, || {
        let length = list.len();
        let mut output = Vec::with_capacity(length);
        for index in 0..length {
            // SAFETY: the exact list stays locked for the full snapshot and index is below its
            // locked length. Each borrowed item remains live until its immediate i64 extraction.
            let value = unsafe { ffi::PyList_GetItem(list.as_ptr(), index as ffi::Py_ssize_t) };
            if value.is_null() {
                return Err(PyErr::fetch(py));
            }
            // SAFETY: value is a live borrowed reference owned by the locked exact list.
            let value = unsafe { Borrowed::from_ptr(py, value) };
            output.push(extract_exact_i64_item(value.as_any())?);
        }
        Ok(output)
    })
}

#[inline]
pub(crate) fn extract_i64_container(values: &Bound<'_, PyAny>) -> PyResult<Vec<i64>> {
    #[cfg(not(Py_GIL_DISABLED))]
    {
        snapshot_exact_i64_sequence(values)
    }
    #[cfg(Py_GIL_DISABLED)]
    {
        if values.is_exact_instance_of::<PyList>() {
            let list = values.cast::<PyList>()?;
            return snapshot_exact_i64_list(values, list);
        }
        if values.is_exact_instance_of::<PyTuple>() {
            let tuple = values.cast::<PyTuple>()?;
            let mut output = Vec::with_capacity(tuple.len());
            for value in tuple.iter() {
                output.push(extract_exact_i64_item(&value)?);
            }
            return Ok(output);
        }
        Err(PyTypeError::new_err(
            "native numeric sources require an exact list or tuple",
        ))
    }
}

/// Acquire one C-contiguous, one-dimensional native-endian signed i64 buffer.
pub(crate) fn acquire_i64_buffer(values: &Bound<'_, PyAny>) -> PyResult<PyBuffer<i64>> {
    let buffer = PyBuffer::<i64>::get(values).map_err(|_| {
        PyTypeError::new_err("native i64 buffers require signed native-endian 64-bit values")
    })?;
    if buffer.dimensions() != 1 || !buffer.is_c_contiguous() {
        return Err(PyTypeError::new_err(
            "native i64 buffers require one C-contiguous dimension",
        ));
    }
    let format = buffer.format().to_bytes();
    #[cfg(target_endian = "little")]
    let wrong_endian = matches!(format.first(), Some(b'>') | Some(b'!'));
    #[cfg(target_endian = "big")]
    let wrong_endian = matches!(format.first(), Some(b'<'));
    if wrong_endian {
        return Err(PyTypeError::new_err(
            "native i64 buffers require native-endian values",
        ));
    }
    Ok(buffer)
}

/// Acquire one C-contiguous, one-dimensional native-endian f64 buffer.
///
/// Empty buffers intentionally skip the alignment check, retaining the accepted-input boundary of
/// the existing snapshot path.
pub(crate) fn acquire_f64_buffer(values: &Bound<'_, PyAny>) -> PyResult<Option<PyBuffer<f64>>> {
    let buffer = PyUntypedBuffer::get(values).map_err(|_| {
        PyTypeError::new_err("native f64 buffers require native-endian 64-bit floating values")
    })?;
    if buffer.item_size() != std::mem::size_of::<f64>()
        || !<f64 as Element>::is_compatible_format(buffer.format())
    {
        return Err(PyTypeError::new_err(
            "native f64 buffers require native-endian 64-bit floating values",
        ));
    }
    if buffer.dimensions() != 1 || !buffer.is_c_contiguous() {
        return Err(PyTypeError::new_err(
            "native f64 buffers require one C-contiguous dimension",
        ));
    }
    let format = buffer.format().to_bytes();
    #[cfg(target_endian = "little")]
    let wrong_endian = matches!(format.first(), Some(b'>') | Some(b'!'));
    #[cfg(target_endian = "big")]
    let wrong_endian = matches!(format.first(), Some(b'<'));
    if wrong_endian {
        return Err(PyTypeError::new_err(
            "native f64 buffers require native-endian values",
        ));
    }
    if buffer.item_count() == 0 {
        return Ok(None);
    }
    let buffer = buffer.into_typed::<f64>().map_err(|_| {
        PyTypeError::new_err("native f64 buffers require aligned 64-bit floating values")
    })?;
    Ok(Some(buffer))
}

/// Snapshot one validated external i64 buffer while Python remains attached.
///
/// External exporters may be writable from native code that has released the GIL. Keep all Rust
/// reductions on this owned copy instead of borrowing their storage through ``as_slice()``.
pub(crate) fn extract_i64_buffer(values: &Bound<'_, PyAny>) -> PyResult<Vec<i64>> {
    let buffer = acquire_i64_buffer(values)?;
    buffer.to_vec(values.py())
}

/// Snapshot one validated external f64 buffer while Python remains attached.
pub(crate) fn extract_f64_buffer(values: &Bound<'_, PyAny>) -> PyResult<Vec<f64>> {
    match acquire_f64_buffer(values)? {
        Some(buffer) => buffer.to_vec(values.py()),
        None => Ok(Vec::new()),
    }
}

/// Copy an exact built-in floating container without invoking ``__float__``.
///
/// Integer inputs are legal only when a leading fitem map is the first stage
/// that evaluates source values.  Predicate-first and identity programs must
/// retain Python's original element type, so they accept exact floats only.
pub(crate) fn extract_f64_container(
    values: &Bound<'_, PyAny>,
    allow_integers: bool,
) -> PyResult<Vec<f64>> {
    if values.is_exact_instance_of::<PyList>() {
        let list = values.cast::<PyList>()?;
        let mut output = Vec::with_capacity(list.len());
        for value in list.iter() {
            output.push(extract_exact_f64_item(&value, allow_integers)?);
        }
        return Ok(output);
    }
    if values.is_exact_instance_of::<PyTuple>() {
        let tuple = values.cast::<PyTuple>()?;
        let mut output = Vec::with_capacity(tuple.len());
        for value in tuple.iter() {
            output.push(extract_exact_f64_item(&value, allow_integers)?);
        }
        return Ok(output);
    }
    Err(PyTypeError::new_err(
        "native numeric sources require an exact list or tuple",
    ))
}

/// Retain a bounded prefix from an exact built-in sequence before item conversion.
///
/// Owning every selected item first prevents a conversion hook from invalidating a later
/// borrowed list slot. Integer and float probes deliberately share this exact snapshot rule.
#[inline]
pub(crate) fn snapshot_exact_container_prefix(
    values: &Bound<'_, PyAny>,
    max_items: usize,
) -> PyResult<(Vec<Py<PyAny>>, bool)> {
    let (length, items) = if values.is_exact_instance_of::<PyList>() {
        let container = values.cast::<PyList>()?;
        let length = container.len();
        let count = length.min(max_items);
        let mut items = Vec::with_capacity(count);
        for index in 0..count {
            items.push(container.get_item(index)?.unbind());
        }
        (length, items)
    } else if values.is_exact_instance_of::<PyTuple>() {
        let container = values.cast::<PyTuple>()?;
        let length = container.len();
        let count = length.min(max_items);
        let mut items = Vec::with_capacity(count);
        for index in 0..count {
            items.push(container.get_item(index)?.unbind());
        }
        (length, items)
    } else {
        return Err(PyTypeError::new_err(
            "native container probes require an exact list or tuple",
        ));
    };
    Ok((items, length <= max_items))
}

#[derive(Debug)]
pub(crate) enum KernelError {
    DivisionByZero,
    InvalidProgram(&'static str),
    Overflow,
}

/// Neumaier-style compensation for a masked float total.
///
/// Keeping this state separate lets a total-only aggregate avoid the variance
/// arithmetic in ``OnlineStatistics`` while matching its established handling
/// of finite and non-finite inputs.
#[derive(Default)]
pub(crate) struct CompensatedSum {
    total: f64,
    compensation: f64,
}

impl CompensatedSum {
    #[inline]
    pub(crate) fn accept(&mut self, value: f64) {
        let combined = self.total + value;
        if combined.is_finite() {
            self.compensation += if self.total.abs() >= value.abs() {
                self.total - combined + value
            } else {
                value - combined + self.total
            };
        } else {
            self.compensation = 0.0;
        }
        self.total = combined;
    }

    #[inline]
    pub(crate) fn value(&self) -> f64 {
        self.total + self.compensation
    }
}

#[derive(Default)]
pub(crate) struct OnlineStatistics {
    count: u64,
    total: f64,
    compensation: f64,
    rolling_mean: f64,
    squared_deviations: f64,
    origin: f64,
}

impl OnlineStatistics {
    pub(crate) fn accept(&mut self, value: f64) -> Result<(), KernelError> {
        self.count = self.count.checked_add(1).ok_or(KernelError::Overflow)?;

        let combined = self.total + value;
        if combined.is_finite() {
            self.compensation += if self.total.abs() >= value.abs() {
                self.total - combined + value
            } else {
                value - combined + self.total
            };
        } else {
            self.compensation = 0.0;
        }
        self.total = combined;

        // Center variance updates near zero while retaining the compensated mean above.
        // Nonfinite first values keep the original NaN/Inf propagation.
        if self.count == 1 && value.is_finite() {
            self.origin = value;
        }
        let shifted = value - self.origin;
        let delta = shifted - self.rolling_mean;
        self.rolling_mean += delta / (self.count as f64);
        self.squared_deviations += delta * (shifted - self.rolling_mean);
        Ok(())
    }

    pub(crate) fn snapshot(&self) -> (u64, f64, f64) {
        let mean = if self.count == 0 {
            0.0
        } else {
            (self.total + self.compensation) / (self.count as f64)
        };
        (self.count, mean, self.squared_deviations)
    }
}

pub(crate) fn kernel_error(error: KernelError) -> PyErr {
    match error {
        KernelError::DivisionByZero => PyZeroDivisionError::new_err("integer division by zero"),
        KernelError::InvalidProgram(message) => PyValueError::new_err(message),
        KernelError::Overflow => PyOverflowError::new_err("native i64 expression overflowed"),
    }
}

/// The three public collection terminals that can be built after detached execution.
pub(crate) enum MaterializeTarget {
    List,
    Tuple,
    Set,
}

/// Validate the target before a materializer reads or converts its source.
pub(crate) fn materialize_target(target: u8) -> PyResult<MaterializeTarget> {
    match target {
        0 => Ok(MaterializeTarget::List),
        1 => Ok(MaterializeTarget::Tuple),
        2 => Ok(MaterializeTarget::Set),
        _ => Err(PyValueError::new_err("unknown native materialize target")),
    }
}

/// Build exactly one requested Python container from detached numeric output.
pub(crate) fn materialize_values<'py, T>(
    py: Python<'py>,
    values: Vec<T>,
    target: MaterializeTarget,
) -> PyResult<Py<PyAny>>
where
    T: IntoPyObject<'py>,
{
    // Return unused vector capacity before Python objects overlap the numeric output.
    // The boxed iterator retains exact length and encounter order for all three targets.
    let values = values.into_boxed_slice();
    match target {
        MaterializeTarget::List => Ok(PyList::new(py, values)?.into_any().unbind()),
        MaterializeTarget::Tuple => Ok(PyTuple::new(py, values)?.into_any().unbind()),
        MaterializeTarget::Set => Ok(PySet::new(py, values)?.into_any().unbind()),
    }
}
