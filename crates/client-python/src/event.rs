//! A subscription event a Python host holds, and its rows.
//!
//! - **Owns.** An event's kind, subscription, counts and restoration failure, its verified frame
//!   exported through the buffer protocol, and its columns read as typed values, copied as
//!   native-order values and offsets, or exported as Arrow arrays.
//! - **Depends on.** The host session runtime's event and schema, the wire contract's cell views,
//!   and the Arrow exchange of this package.
//! - **Must not know.** How events are routed or restored; the session decides that.
//!
//! A rows event owns the verified frame it was decoded from, and a `memoryview` of it keeps the
//! event alive for as long as the view exists. Columns are read through the wire contract's
//! checked views; the batch was held to its schema when the event was created.

use std::ffi::c_int;

use nervix_client_core::{self as core, SubscriptionEvent, SubscriptionHandle, wire::CellView};
use nervix_client_host as host;
use pyo3::{
    ffi,
    prelude::*,
    types::{PyBytes, PyList, PyMemoryView},
};

use crate::{
    batch::Batch,
    enums::{CellState, EndReason, EventKind, Part, RestorationCause, RestorationWait},
    errors,
    schema::Schema,
    values,
};

/// The subscription an event or a command concerns: its name and the generation it opened.
#[pyclass(frozen, eq, hash, module = "nervix_client")]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct Subscription {
    name: String,
    generation: u64,
}

impl Subscription {
    pub(crate) fn of(handle: &SubscriptionHandle) -> Self {
        Self {
            name: handle.name.as_str().to_owned(),
            generation: handle.generation.get(),
        }
    }
}

#[pymethods]
impl Subscription {
    #[getter]
    fn name(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.name.as_str())
    }

    #[getter]
    fn generation(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.generation)
    }

    fn __repr__(&self) -> PyResult<String> {
        crate::errors::guarded_value(None, || {
            format!("Subscription({:?}, {})", self.name, self.generation)
        })
    }
}

/// A restoration the session's server refused for now: why, and what the session waits for before
/// its next attempt.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct RestorationFailure {
    cause: RestorationCause,
    message: String,
    wait: core::RestorationWait,
}

impl RestorationFailure {
    pub(crate) fn new(
        cause: host::RestorationCause,
        message: &str,
        wait: core::RestorationWait,
    ) -> Self {
        Self {
            cause: RestorationCause::from(cause),
            message: message.to_owned(),
            wait,
        }
    }
}

#[pymethods]
impl RestorationFailure {
    /// Why the attempt opened or attached nothing.
    #[getter]
    fn cause(&self) -> PyResult<RestorationCause> {
        crate::errors::guarded_value(None, || self.cause)
    }

    #[getter]
    fn message(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.message.as_str())
    }

    /// What the session waits for before it tries again.
    #[getter]
    fn wait(&self) -> PyResult<RestorationWait> {
        crate::errors::guarded_value(None, || {
            RestorationWait::from(host::RestorationWaitKind::from(self.wait))
        })
    }

    /// How long, in nanoseconds, the session waits before it tries again when it waits for a
    /// declared retry; `None` when it waits for an event.
    #[getter]
    fn retry_after_nanos(&self) -> PyResult<Option<u64>> {
        crate::errors::guarded_value(None, || match host::declared_retry(self.wait) {
            Ok(after) => Some(host::nanos(after)),
            Err(_) => None,
        })
    }
}

/// One subscription event.
///
/// A rows event exports its verified frame through the buffer protocol: `memoryview(event)`, or
/// `event.frame`, borrows it without a copy and keeps the event alive.
#[pyclass(frozen, module = "nervix_client", weakref)]
pub(crate) struct Event {
    event: host::Event,
}

impl Event {
    pub(crate) fn new(event: host::Event) -> Self {
        Self { event }
    }

    fn cells(&self, py: Python<'_>, part: Part, column: usize) -> PyResult<Vec<CellView<'_>>> {
        match self.event.cells(host::Part::from(part), column) {
            Ok(cells) => Ok(cells),
            Err(failure) => Err(errors::raise(py, failure)),
        }
    }
}

#[pymethods]
impl Event {
    #[getter]
    fn kind(&self) -> PyResult<EventKind> {
        crate::errors::guarded_value(None, || EventKind::from(self.event.kind()))
    }

    /// The rows a rows event carries, or the rows a loss or a skip counts.
    #[getter]
    fn row_count(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.event.row_count())
    }

    /// The subscription the event concerns.
    #[getter]
    fn subscription(&self) -> PyResult<Subscription> {
        crate::errors::guarded_value(None, || {
            Subscription::of(self.event.subscription_event().subscription())
        })
    }

    /// The refusal of a restoration the server refused for now, or `None` for every other event.
    #[getter]
    fn restoration_failure(&self) -> PyResult<Option<RestorationFailure>> {
        crate::errors::guarded_value(None, || {
            let SubscriptionEvent::RestorationFailed(failure) = self.event.subscription_event()
            else {
                return None;
            };
            Some(RestorationFailure::new(
                host::RestorationCause::from(failure.cause),
                &failure.message,
                failure.wait,
            ))
        })
    }

    /// Why the generation an ended event reports ended.
    #[getter]
    fn end_reason(&self, py: Python<'_>) -> PyResult<EndReason> {
        crate::errors::guarded(None, || match self.event.end_reason() {
            Ok(reason) => Ok(EndReason::from(reason)),
            Err(failure) => Err(errors::raise(py, failure)),
        })
    }

    /// The schema of a rows event's rows.
    #[getter]
    fn schema(&self, py: Python<'_>) -> PyResult<Schema> {
        crate::errors::guarded(None, || match self.event.schema() {
            Ok(schema) => Ok(Schema::new(schema)),
            Err(failure) => Err(errors::raise(py, failure)),
        })
    }

    /// A rows event's verified frame, borrowed without a copy. The view keeps the event alive.
    #[getter]
    fn frame<'py>(slf: &Bound<'py, Self>) -> PyResult<Bound<'py, PyMemoryView>> {
        crate::errors::guarded(None, || PyMemoryView::from(slf.as_any()))
    }

    unsafe fn __getbuffer__(
        slf: Bound<'_, Self>,
        view: *mut ffi::Py_buffer,
        flags: c_int,
    ) -> PyResult<()> {
        crate::errors::guarded(None, || {
            let py = slf.py();
            let frame = match slf.get().event.frame() {
                Ok(frame) => frame,
                Err(failure) => return Err(errors::raise(py, failure)),
            };
            // SAFETY: Python passes a view to fill; the frame is owned by the event `slf` holds,
            // which the view keeps alive until it is released.
            unsafe { values::export_bytes(slf.as_any(), frame, view, flags) }
        })
    }

    /// The state of every cell of `column` of `part`.
    #[pyo3(signature = (column, part = Part::Rows))]
    fn states(&self, py: Python<'_>, column: usize, part: Part) -> PyResult<Vec<CellState>> {
        crate::errors::guarded(None, || {
            let cells = self.cells(py, part, column)?;
            let states = cells
                .iter()
                .map(|cell| CellState::from(host::CellState::from(*cell)))
                .collect();
            Ok(states)
        })
    }

    /// The cells of `column` of `part` as Python values: an `int`, `float`, `bool`, `str` or
    /// `bytes` for a scalar, the nanoseconds since the Unix epoch for a `DATETIME`, the signed
    /// nanoseconds of a `DURATION`, a `decimal.Decimal` for a `DECIMAL`, a `list` for a list,
    /// `None` for a null, and `REDACTED` for a value the server withheld.
    #[pyo3(signature = (column, part = Part::Rows))]
    fn column<'py>(
        &self,
        py: Python<'py>,
        column: usize,
        part: Part,
    ) -> PyResult<Bound<'py, PyList>> {
        crate::errors::guarded(None, || {
            let cells = self.cells(py, part, column)?;
            let decimal = match self.event.schema() {
                Ok(schema) => match schema.field(host::Part::from(part), column) {
                    Ok(field) => field.ty.innermost_decimal(),
                    Err(failure) => return Err(errors::raise(py, failure)),
                },
                Err(failure) => return Err(errors::raise(py, failure)),
            };
            let mut converted = Vec::with_capacity(cells.len());
            for cell in cells {
                converted.push(values::cell(py, cell, decimal)?);
            }
            PyList::new(py, converted)
        })
    }

    /// The values of a fixed-width `column` of `part`, in native byte order, one width per cell; a
    /// null or redacted cell is zero bytes.
    #[pyo3(signature = (column, part = Part::Rows))]
    fn fixed<'py>(
        &self,
        py: Python<'py>,
        column: usize,
        part: Part,
    ) -> PyResult<Bound<'py, PyBytes>> {
        crate::errors::guarded(None, || {
            let part = host::Part::from(part);
            let len = match self.event.fixed_len(part, column) {
                Ok(len) => len,
                Err(failure) => return Err(errors::raise(py, failure)),
            };
            PyBytes::new_with(py, len, |buffer| {
                match self.event.column_fixed(part, column, buffer) {
                    Ok(()) => Ok(()),
                    Err(failure) => Err(errors::raise(py, failure)),
                }
            })
        })
    }

    /// The values of a `STRING` or `BYTES` `column` of `part`: one offset per cell and a final
    /// end, starting at zero, and the concatenated values.
    #[pyo3(signature = (column, part = Part::Rows))]
    fn varlen<'py>(
        &self,
        py: Python<'py>,
        column: usize,
        part: Part,
    ) -> PyResult<(Vec<u64>, Bound<'py, PyBytes>)> {
        crate::errors::guarded(None, || {
            let part = host::Part::from(part);
            let len = match self.event.column_varlen_len(part, column) {
                Ok(len) => len,
                Err(failure) => return Err(errors::raise(py, failure)),
            };
            let cells = self.cells(py, Part::from(part), column)?.len();
            let Some(ends) = cells.checked_add(1) else {
                return Err(errors::invalid_argument(py, "column", "overflows"));
            };
            let mut offsets = vec![0_u64; ends];
            let data = PyBytes::new_with(py, len, |buffer| {
                match self.event.column_varlen(part, column, &mut offsets, buffer) {
                    Ok(()) => Ok(()),
                    Err(failure) => Err(errors::raise(py, failure)),
                }
            })?;
            Ok((offsets, data))
        })
    }

    /// A rows event's rows as one batch of its row fields, which reads its columns as Python
    /// values and exports itself through the Arrow PyCapsule interface. A sensitive field is
    /// nullable in it, and a value the server withheld is null there; `states` tells the two
    /// apart.
    fn rows(&self, py: Python<'_>) -> PyResult<Batch> {
        crate::errors::guarded(None, || match self.event.rows_batch() {
            Ok(batch) => Ok(Batch::new(nervix_primitives::sync::Arc::new(batch))),
            Err(failure) => Err(errors::raise(py, failure)),
        })
    }
}

/// Adds the subscription event classes to the module.
pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<Event>()?;
    module.add_class::<Subscription>()?;
    module.add_class::<RestorationFailure>()?;
    Ok(())
}
