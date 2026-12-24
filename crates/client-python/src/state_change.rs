//! Python access to the independently retained report of a statement that changed a state table.
//!
//! Layer: edges.
//! - **Owns.** Read-only Python views of what the statement changed in each partition and of the
//!   branches on which it went wrong.
//! - **Depends on.** The shared host report and PyO3.
//! - **Must not know.** Command text, or how a change runs.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "projects state change reports to Python")
)]

use nervix_client_host as host;
use pyo3::prelude::*;

use crate::enums::{
    PartitionChangeOutcome, StateChangeCancellation, StateChangeFailure, StateChangeOperation,
};

pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<StateChangeReport>()?;
    module.add_class::<PartitionStateChange>()?;
    module.add_class::<FailedBranchChange>()
}

/// What a statement that changes a state table did, whether or not it finished.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct StateChangeReport {
    owner: host::StateChangeReport,
}

impl StateChangeReport {
    pub(crate) fn new(owner: host::StateChangeReport) -> Self {
        Self { owner }
    }
}

#[pymethods]
impl StateChangeReport {
    #[getter]
    fn entity_kind(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.owner.entity_kind())
    }

    #[getter]
    fn entity(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.owner.entity())
    }

    #[getter]
    fn table(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.owner.table())
    }

    #[getter]
    fn operation(&self) -> PyResult<StateChangeOperation> {
        crate::errors::guarded_value(None, || self.owner.operation().into())
    }

    #[getter]
    fn partitions(&self) -> PyResult<Vec<PartitionStateChange>> {
        crate::errors::guarded_value(None, || {
            self.owner
                .partitions()
                .iter()
                .map(|change| PartitionStateChange { change: *change })
                .collect()
        })
    }

    #[getter]
    fn failed_branches(&self) -> PyResult<Vec<FailedBranchChange>> {
        crate::errors::guarded_value(None, || {
            self.owner
                .failed_branches()
                .iter()
                .map(|failed| FailedBranchChange { failed: *failed })
                .collect()
        })
    }

    #[getter]
    fn failed_branches_not_shown(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.owner.failed_branches_not_shown())
    }
}

/// What the statement changed in one partition, whose number is `None` for a graph node that runs
/// as one unit.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct PartitionStateChange {
    change: host::PartitionStateChange,
}

#[pymethods]
impl PartitionStateChange {
    #[getter]
    fn partition(&self) -> PyResult<Option<u32>> {
        crate::errors::guarded_value(None, || self.change.partition())
    }

    #[getter]
    fn branches_examined(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.change.branches_examined())
    }

    #[getter]
    fn branches_changed(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.change.branches_changed())
    }

    #[getter]
    fn rows_changed(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.change.rows_changed())
    }

    #[getter]
    fn rows_in_flight(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.change.rows_in_flight())
    }

    #[getter]
    fn outcome(&self) -> PyResult<PartitionChangeOutcome> {
        crate::errors::guarded_value(None, || self.change.outcome().into())
    }

    #[getter]
    fn cancellation(&self) -> PyResult<Option<StateChangeCancellation>> {
        crate::errors::guarded_value(None, || self.change.cancellation().map(Into::into))
    }

    #[getter]
    fn failure(&self) -> PyResult<Option<StateChangeFailure>> {
        crate::errors::guarded_value(None, || self.change.failure().map(Into::into))
    }
}

/// One branch on which the change went wrong, named by its opaque 32-byte fingerprint, or by
/// nothing for a graph node without branches.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct FailedBranchChange {
    failed: host::FailedBranchChange,
}

#[pymethods]
impl FailedBranchChange {
    #[getter]
    fn partition(&self) -> PyResult<Option<u32>> {
        crate::errors::guarded_value(None, || self.failed.partition())
    }

    #[getter]
    fn branch(&self) -> PyResult<Option<&[u8]>> {
        crate::errors::guarded_value(None, || self.failed.branch().map(<[u8; 32]>::as_slice))
    }

    #[getter]
    fn failure(&self) -> PyResult<StateChangeFailure> {
        crate::errors::guarded_value(None, || self.failed.failure().into())
    }
}
