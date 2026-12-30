//! Python's typed inspection metadata and independently retained verified Row frames.
//!
//! Layer: edges.
//! - **Owns.** Read-only Python inspection views, their schemas and buffer lifetimes.
//! - **Depends on.** The shared inspection owner, vocabulary and pyo3's buffer protocol.
//! - **Must not know.** State storage, paging decisions, cursor encoding or command routing.

use std::ffi::c_int;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_core::wire::{
    StateInspectionCounts, StateInspectionSection, StateInspectionUnit, StateTableBranchFailure,
    StateTableColumn, StateTablePage,
};
use nervix_client_host as host;
use nervix_primitives::sync::Arc;
use pyo3::{
    ffi,
    prelude::*,
    types::{PyBytes, PyMemoryView},
};

use crate::{
    enums::{
        InspectionBranchFailureReason, InspectionColumnScope, InspectionRejection, InspectionStage,
        InspectionUnitKind,
    },
    errors,
    schema::Schema,
    values,
};

/// One retained envelope. Child metadata views share this exact owner.
#[pyclass(frozen, module = "nervix_client", weakref)]
pub(crate) struct Inspection {
    owner: Arc<host::Inspection>,
}

impl Inspection {
    pub(crate) fn new(inspection: host::Inspection) -> Self {
        Self {
            owner: Arc::new(inspection),
        }
    }
}

#[pymethods]
impl Inspection {
    #[getter]
    fn domain(&self) -> PyResult<Option<&str>> {
        crate::errors::guarded_value(None, || self.owner.domain())
    }
    #[getter]
    fn entity_kind(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.owner.entity_kind())
    }
    #[getter]
    fn entity_name(&self) -> PyResult<Option<&str>> {
        crate::errors::guarded_value(None, || self.owner.entity_name())
    }
    #[getter]
    fn json(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.owner.json())
    }
    #[getter]
    fn rejection(&self) -> PyResult<Option<InspectionRejection>> {
        crate::errors::guarded_value(None, || {
            self.owner.rejection().map(InspectionRejection::from)
        })
    }
    #[getter]
    fn rejection_detail(&self) -> PyResult<Option<&str>> {
        crate::errors::guarded_value(None, || self.owner.rejection_detail())
    }
    #[getter]
    fn table(&self) -> PyResult<Option<InspectionTable>> {
        crate::errors::guarded_value(None, || {
            self.owner.table().map(|_| InspectionTable {
                owner: self.owner.clone(),
            })
        })
    }
    #[getter]
    fn counts(&self) -> PyResult<Option<InspectionCounts>> {
        crate::errors::guarded_value(None, || {
            self.owner
                .counts()
                .map(|counts| InspectionCounts { counts })
        })
    }
    #[getter]
    fn unit_count(&self) -> PyResult<Option<u64>> {
        crate::errors::guarded_value(None, || self.owner.unit_count())
    }
    #[getter]
    fn continuation(&self) -> PyResult<Option<&str>> {
        crate::errors::guarded_value(None, || self.owner.continuation())
    }
    #[getter]
    fn units(&self) -> PyResult<Vec<InspectionUnit>> {
        crate::errors::guarded_value(None, || {
            self.owner
                .units()
                .iter()
                .enumerate()
                .map(|(unit, _)| InspectionUnit {
                    owner: self.owner.clone(),
                    unit,
                })
                .collect()
        })
    }
}

#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct InspectionCounts {
    counts: StateInspectionCounts,
}

#[pymethods]
impl InspectionCounts {
    #[getter]
    fn branches(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.counts.branches)
    }
    #[getter]
    fn rows(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.counts.rows)
    }
    #[getter]
    fn bytes(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.counts.bytes)
    }
    #[getter]
    fn private_state_bytes(&self) -> PyResult<Option<u64>> {
        crate::errors::guarded_value(None, || {
            self.counts
                .resident_memory
                .map(|memory| memory.private_bytes)
        })
    }
    #[getter]
    fn shared_state_input_bytes(&self) -> PyResult<Option<u64>> {
        crate::errors::guarded_value(None, || {
            self.counts
                .resident_memory
                .map(|memory| memory.shared_input_bytes)
        })
    }
}

/// An index into immutable metadata, retaining its inspection after its parent is collected.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct InspectionUnit {
    owner: Arc<host::Inspection>,
    unit: usize,
}

impl InspectionUnit {
    fn data(&self) -> &StateInspectionUnit {
        self.owner
            .unit(self.unit)
            .assured("the view enumerated this immutable inspection's units")
    }
}

#[pymethods]
impl InspectionUnit {
    #[getter]
    fn kind(&self) -> PyResult<InspectionUnitKind> {
        crate::errors::guarded_value(None, || {
            self.owner
                .unit_kind(self.unit)
                .assured("the view's unit exists")
                .into()
        })
    }
    #[getter]
    fn index(&self) -> PyResult<Option<u64>> {
        crate::errors::guarded_value(None, || {
            self.owner
                .unit_index(self.unit)
                .assured("the view's unit exists")
        })
    }
    #[getter]
    fn owner(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.data().owner.as_str())
    }
    #[getter]
    fn replicas(&self) -> PyResult<Vec<String>> {
        crate::errors::guarded_value(None, || {
            self.data()
                .replicas
                .iter()
                .map(ToString::to_string)
                .collect()
        })
    }
    #[getter]
    fn origin_node(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.data().origin.node.node_id().as_str())
    }
    #[getter]
    fn origin_incarnation(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.data().origin.node.incarnation().get())
    }
    #[getter]
    fn origin_fingerprint<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyBytes>> {
        crate::errors::guarded_value(None, || PyBytes::new(py, &self.data().origin.fingerprint))
    }
    #[getter]
    fn origin_generation(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.data().origin.generation)
    }
    #[getter]
    fn origin_revision(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.data().origin.revision)
    }
    #[getter]
    fn origin_stage(&self) -> PyResult<InspectionStage> {
        crate::errors::guarded_value(None, || self.data().origin.stage.into())
    }
    #[getter]
    fn counts(&self) -> PyResult<InspectionCounts> {
        crate::errors::guarded_value(None, || InspectionCounts {
            counts: self.data().counts,
        })
    }
    #[getter]
    fn sections(&self) -> PyResult<Vec<InspectionSection>> {
        crate::errors::guarded_value(None, || {
            self.data()
                .sections
                .iter()
                .enumerate()
                .map(|(section, _)| InspectionSection {
                    owner: self.owner.clone(),
                    unit: self.unit,
                    section,
                })
                .collect()
        })
    }
}

#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct InspectionSection {
    owner: Arc<host::Inspection>,
    unit: usize,
    section: usize,
}

impl InspectionSection {
    fn data(&self) -> &StateInspectionSection {
        self.owner
            .section(self.unit, self.section)
            .assured("the view enumerated this immutable unit's sections")
    }
}

#[pymethods]
impl InspectionSection {
    #[getter]
    fn name(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.data().name.as_str())
    }
    #[getter]
    fn omitted_rows(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.data().omitted_rows)
    }
    #[getter]
    fn watermark_low(&self) -> PyResult<Option<u32>> {
        crate::errors::guarded_value(None, || self.data().watermarks.map(|columns| columns.low))
    }
    #[getter]
    fn watermark_high(&self) -> PyResult<Option<u32>> {
        crate::errors::guarded_value(None, || self.data().watermarks.map(|columns| columns.high))
    }
    #[getter]
    fn schema(&self) -> PyResult<Schema> {
        crate::errors::guarded_value(None, || {
            Schema::new(
                self.owner
                    .schema(self.unit, self.section)
                    .assured("the view's section exists"),
            )
        })
    }
    #[getter]
    fn frames(&self, py: Python<'_>) -> PyResult<Vec<InspectionFrame>> {
        crate::errors::guarded(None, || {
            let mut frames = Vec::with_capacity(self.data().frames.len());
            for index in 0..self.data().frames.len() {
                let frame = self
                    .owner
                    .row_frame(self.unit, self.section, index)
                    .map_err(|failure| errors::raise(py, failure))?;
                frames.push(InspectionFrame { frame });
            }
            Ok(frames)
        })
    }
}

/// A buffer retains precisely this verified frame and its schema, without its whole page.
#[pyclass(frozen, module = "nervix_client", weakref)]
pub(crate) struct InspectionFrame {
    frame: host::InspectionFrame,
}

#[pymethods]
impl InspectionFrame {
    #[getter]
    fn row_count(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.frame.row_count())
    }
    #[getter]
    fn schema(&self) -> PyResult<Schema> {
        crate::errors::guarded_value(None, || Schema::new(self.frame.schema()))
    }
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
            // SAFETY: the buffer keeps this immutable object alive, including the exact frame it owns.
            unsafe { values::export_bytes(slf.as_any(), slf.get().frame.bytes(), view, flags) }
        })
    }
}

#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct InspectionTable {
    owner: Arc<host::Inspection>,
}

impl InspectionTable {
    fn data(&self) -> &StateTablePage {
        self.owner
            .table()
            .assured("the view was constructed from an immutable flat state table")
    }
}

#[pymethods]
impl InspectionTable {
    #[getter]
    fn name(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.data().table.as_str())
    }
    #[getter]
    fn rows(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.data().rows)
    }
    #[getter]
    fn continuation(&self) -> PyResult<Option<&str>> {
        crate::errors::guarded_value(None, || self.data().continuation.as_deref())
    }
    #[getter]
    fn columns(&self) -> PyResult<Vec<InspectionColumn>> {
        crate::errors::guarded_value(None, || {
            self.data()
                .columns
                .iter()
                .enumerate()
                .map(|(column, _)| InspectionColumn {
                    owner: self.owner.clone(),
                    column,
                })
                .collect()
        })
    }
    #[getter]
    fn schema(&self) -> PyResult<Schema> {
        crate::errors::guarded_value(None, || {
            Schema::new(
                self.owner
                    .table_schema()
                    .assured("the view's flat state table has a schema"),
            )
        })
    }
    #[getter]
    fn frames(&self, py: Python<'_>) -> PyResult<Vec<InspectionFrame>> {
        crate::errors::guarded(None, || {
            let mut frames = Vec::with_capacity(self.data().frames.len());
            for index in 0..self.data().frames.len() {
                let frame = self
                    .owner
                    .table_row_frame(index)
                    .map_err(|failure| errors::raise(py, failure))?;
                frames.push(InspectionFrame { frame });
            }
            Ok(frames)
        })
    }
    #[getter]
    fn branch_failures(&self) -> PyResult<Vec<InspectionBranchFailure>> {
        crate::errors::guarded_value(None, || {
            self.data()
                .branch_failures
                .iter()
                .enumerate()
                .map(|(failure, _)| InspectionBranchFailure {
                    owner: self.owner.clone(),
                    failure,
                })
                .collect()
        })
    }
}

#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct InspectionBranchFailure {
    owner: Arc<host::Inspection>,
    failure: usize,
}

impl InspectionBranchFailure {
    fn data(&self) -> &StateTableBranchFailure {
        self.owner
            .table_branch_failures()
            .get(self.failure)
            .assured("the view enumerated this immutable state table's branch failures")
    }
}

#[pymethods]
impl InspectionBranchFailure {
    #[getter]
    fn branch_fingerprint<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyBytes>>> {
        crate::errors::guarded_value(None, || {
            self.data()
                .branch_fingerprint
                .map(|fp| PyBytes::new(py, fp.fingerprint()))
        })
    }
    #[getter]
    fn reason(&self) -> PyResult<InspectionBranchFailureReason> {
        crate::errors::guarded_value(None, || self.data().reason.into())
    }
    #[getter]
    fn detail(&self) -> PyResult<Option<&str>> {
        crate::errors::guarded_value(None, || self.data().detail.as_deref())
    }
}

#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct InspectionColumn {
    owner: Arc<host::Inspection>,
    column: usize,
}

impl InspectionColumn {
    fn data(&self) -> &StateTableColumn {
        self.owner
            .table_columns()
            .get(self.column)
            .assured("the view enumerated this immutable state table's columns")
    }
}

#[pymethods]
impl InspectionColumn {
    #[getter]
    fn scope(&self) -> PyResult<InspectionColumnScope> {
        crate::errors::guarded_value(None, || self.data().scope.into())
    }
    #[getter]
    fn name(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.data().field.name.as_str())
    }
    #[getter]
    fn display_name(&self) -> PyResult<String> {
        crate::errors::guarded_value(None, || self.data().display_name())
    }
}

pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<Inspection>()?;
    module.add_class::<InspectionCounts>()?;
    module.add_class::<InspectionUnit>()?;
    module.add_class::<InspectionSection>()?;
    module.add_class::<InspectionTable>()?;
    module.add_class::<InspectionColumn>()?;
    module.add_class::<InspectionBranchFailure>()?;
    module.add_class::<InspectionFrame>()?;
    Ok(())
}
