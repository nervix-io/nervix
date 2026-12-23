//! Whether the states a unit publishes are all there to be looked up.
//!
//! Layer: data plane.
//! - **Owns.** What a page may conclude from a key it finds no published state for.
//! - **Depends on.** The unit's task and what it publishes about the branches it starts with.
//! - **Must not know.** What the states hold, how they are restored, or how a page travels.
//!
//! A deduplicator, a window processor and an inferencer publish each branch's state under the
//! branch's own key. A page looks a branch up there and never asks the unit for it. A key without
//! a state then means that the branch has none only while the unit runs and has loaded every
//! branch it starts with. Otherwise the state may only not be there yet, or not any more, and a
//! page that went on would leave its rows out.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the boundary declared above")
)]

use error_stack::Report;
use nervix_models::{NodeRef, NodeUnitRef};
use nervix_primitives::sync::watch;

use super::{ReadResult, StateTableRead};
use crate::runtime::{Runtime, UnitRestore, processor_state_inspection::ProcessorStatePageError};

/// A unit that has loaded the states of its branches.
pub(in crate::runtime) struct RestoredUnit {
    /// What the unit's task publishes for as long as it runs.
    restore: watch::Receiver<UnitRestore>,
}

impl RestoredUnit {
    /// The unit of `processor` that `read` asks, when this node runs it.
    pub(in crate::runtime) fn of(
        runtime: &Runtime,
        read: &StateTableRead<'_>,
        processor: &NodeRef,
    ) -> ReadResult<Self> {
        let execution = runtime
            .inner
            .executions
            .get(read.domain)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Unavailable))?;
        let task = execution
            .node_tasks
            .get(&NodeUnitRef::new(processor.clone(), read.unit))
            .ok_or_else(|| Report::new(ProcessorStatePageError::Unavailable))?;
        let unit = Self {
            restore: task.restore.clone(),
        };
        unit.confirm()?;
        Ok(unit)
    }

    /// Fails when the unit has not loaded its branches yet, or has ended. A page asks once more
    /// after its last lookup, because the states of a unit leave the node after its task has ended.
    pub(in crate::runtime) fn confirm(&self) -> ReadResult<()> {
        let runs = self.restore.has_changed().is_ok();
        if !runs || *self.restore.borrow() == UnitRestore::Pending {
            return Err(Report::new(ProcessorStatePageError::Unrestored));
        }
        Ok(())
    }
}
