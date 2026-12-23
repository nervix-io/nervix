//! Python access to the independently retained report of a `SYNC`.
//!
//! Layer: edges.
//! - **Owns.** Read-only Python views of how a `SYNC` ended, how far each partition came and which
//!   states have no saved form.
//! - **Depends on.** The shared host report and PyO3.
//! - **Must not know.** Command text, or how a partition is saved or copied.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "projects a sync report to Python")
)]

use nervix_client_host as host;
use pyo3::prelude::*;

use crate::enums::{
    InspectionUnitKind, OwnershipStateComponent, PartitionSyncOutcome, SyncEnding, SyncFailure,
    SyncLevel, SyncWaitKind,
};

pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<SyncReport>()?;
    module.add_class::<PartitionSync>()?;
    module.add_class::<SyncWait>()?;
    module.add_class::<UnsavedStates>()
}

/// The states in the order a report lists them.
fn listed(states: &[host::OwnershipStateComponent]) -> Vec<OwnershipStateComponent> {
    states.iter().copied().map(Into::into).collect()
}

/// How a `SYNC` ended, how far each partition came, and what the domain keeps that no save covers.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct SyncReport {
    owner: host::SyncReport,
}

impl SyncReport {
    pub(crate) fn new(owner: host::SyncReport) -> Self {
        Self { owner }
    }
}

#[pymethods]
impl SyncReport {
    #[getter]
    fn domain(&self) -> &str {
        self.owner.domain()
    }

    #[getter]
    fn level(&self) -> SyncLevel {
        self.owner.level().into()
    }

    /// How many replicas of each partition the statement named, or `None` for a level that names
    /// no number.
    #[getter]
    fn level_replicas(&self) -> Option<u32> {
        self.owner.level_replicas()
    }

    #[getter]
    fn ending(&self) -> SyncEnding {
        self.owner.ending().into()
    }

    /// The `CANCEL AFTER` that passed, in nanoseconds, or `None` unless it ended the statement.
    #[getter]
    fn cancel_after_nanos(&self) -> Option<u64> {
        self.owner.cancel_after().map(host::nanos)
    }

    #[getter]
    fn partitions(&self) -> Vec<PartitionSync> {
        self.owner
            .partitions()
            .iter()
            .map(|partition| PartitionSync {
                partition: partition.clone(),
            })
            .collect()
    }

    #[getter]
    fn unsaved(&self) -> Vec<UnsavedStates> {
        self.owner
            .unsaved()
            .iter()
            .map(|entity| UnsavedStates {
                entity: entity.clone(),
            })
            .collect()
    }
}

/// One partition a `SYNC` covered, and how it ended.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct PartitionSync {
    partition: host::PartitionSync,
}

#[pymethods]
impl PartitionSync {
    #[getter]
    fn entity_kind(&self) -> &str {
        self.partition.entity_kind()
    }

    #[getter]
    fn entity(&self) -> &str {
        self.partition.entity()
    }

    #[getter]
    fn unit_kind(&self) -> InspectionUnitKind {
        self.partition.unit_kind().into()
    }

    /// The unit's number among the entity's partitions or instances, or `None` for its single unit.
    #[getter]
    fn unit_index(&self) -> Option<u64> {
        self.partition.unit_index()
    }

    /// The server that ran the partition last, or `None` while no server ran it.
    #[getter]
    fn owner(&self) -> Option<&str> {
        self.partition.owner()
    }

    /// How many replicas confirmed the partition's whole state at the level.
    #[getter]
    fn confirmed(&self) -> u32 {
        self.partition.confirmed
    }

    /// How many replicas had to confirm it.
    #[getter]
    fn asked(&self) -> u32 {
        self.partition.asked
    }

    #[getter]
    fn outcome(&self) -> PartitionSyncOutcome {
        self.partition.outcome().into()
    }

    /// What the partition was waiting for, or `None` unless it was cancelled.
    #[getter]
    fn waiting_for(&self) -> Option<SyncWait> {
        let wait = self.partition.waiting_for()?;
        Some(SyncWait { wait: wait.clone() })
    }

    /// Why the partition can no longer reach the level, or `None` unless it failed.
    #[getter]
    fn failure(&self) -> Option<SyncFailure> {
        self.partition.failure().map(Into::into)
    }
}

/// What a partition was waiting for when its `SYNC` ended.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct SyncWait {
    wait: host::SyncWait,
}

#[pymethods]
impl SyncWait {
    #[getter]
    fn kind(&self) -> SyncWaitKind {
        self.wait.kind().into()
    }

    /// The states that still had to be saved, or `None` for a wait that names none.
    #[getter]
    fn states(&self) -> Option<Vec<OwnershipStateComponent>> {
        self.wait.states().map(listed)
    }

    /// How many servers keep a copy, or `None` unless the partition waited for more of them.
    #[getter]
    fn assigned(&self) -> Option<u32> {
        self.wait.assigned()
    }

    /// The servers that had not confirmed their copies, or `None` for a wait that names none.
    #[getter]
    fn nodes(&self) -> Option<Vec<&str>> {
        let nodes = self.wait.nodes()?;
        Some(nodes.iter().map(|node| node.as_str()).collect())
    }
}

/// The states one graph node keeps that have no saved form.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct UnsavedStates {
    entity: host::UnsavedStates,
}

#[pymethods]
impl UnsavedStates {
    #[getter]
    fn entity_kind(&self) -> &str {
        self.entity.entity_kind()
    }

    #[getter]
    fn entity(&self) -> &str {
        self.entity.entity()
    }

    #[getter]
    fn states(&self) -> Vec<OwnershipStateComponent> {
        listed(self.entity.states())
    }
}
