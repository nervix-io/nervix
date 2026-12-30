//! Saving one unit's state on request, and holding a replica's copy of it at what its owner saved.
//!
//! Layer: data plane.
//!
//! - **Owns.** Asking the writers of one execution unit's state to save it at once, beside their own
//!   schedule, and the events a sync looks a unit up again after.
//! - **Depends on.** The save requests of the checkpoint replication crate, the node's executor and
//!   the announcements of what this server installs.
//! - **Must not know.** Plexus text, the statement that asks, transactions or consensus.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a sync asks each of a unit's writers for one save; no record path reaches it"
    )
)]

use meticulous::ResultExt as _;
use nervix_checkpoint_replication::{AskedSave, SaveAnswer, SaveRequests, SaveShare};
use nervix_execution::{CapacityWaits, Executor};
use nervix_models::{DomainName, NodeUnitRef};
use nervix_primitives::sync::{StdArc, watch};

use super::{
    DomainNodeUnitRef, Runtime, RuntimeStateKind, RuntimeStatePlacement,
    entity_drop::AppliedRuntimeRevisions, state_assignment::ScheduledStateAssignment,
};

mod copies;
#[cfg(test)]
mod fixtures;
mod owner;
#[cfg(all(test, feature = "shuttle"))]
mod shuttle_fixtures;

pub(in crate::runtime) use copies::{BranchRound, UnitCopies};
pub(crate) use owner::{SavedUnit, UnitSave, UnitSaveError};

/// Where a sync asks some of a unit's writers to save what they hold at once: the one writer of
/// the unit's Kafka offsets, relay rows, metric totals or branch list, or the writers of every
/// branch a processor unit runs.
///
/// It counts the writers and never names them, so a unit that runs a million branches keeps one
/// number for them.
#[derive(Debug, Clone, Default)]
pub(in crate::runtime) struct UnitSaves {
    requests: SaveRequests,
    /// Whether a writer that saves for a sync waits for a worker or for room in memory.
    capacity: CapacityWaits,
}

impl UnitSaves {
    /// Add a writer, which takes part for as long as it keeps the share.
    pub(in crate::runtime) fn join(&self) -> SaveShare {
        self.requests.join()
    }

    /// Ask every writer there is at this moment to save what it holds.
    pub(in crate::runtime) fn ask(&self) -> AskedUnitSave {
        AskedUnitSave {
            asked: self.requests.ask(),
            capacity: self.capacity.clone(),
        }
    }

    /// The handle on `executor` a writer saves through when a sync asked it to, so that whoever asked
    /// sees the save wait for capacity.
    pub(in crate::runtime) fn executor(&self, executor: &Executor) -> Executor {
        executor.reporting_waits_to(&self.capacity)
    }
}

/// A save asked of some of a unit's writers. Dropping it withdraws the save.
#[derive(Debug)]
#[must_use = "dropping an asked save withdraws it"]
pub(in crate::runtime) struct AskedUnitSave {
    asked: AskedSave,
    /// Whether one of the writers waits for a worker or for room in memory. Syncs that ask the same
    /// writers share it, as they share the save.
    capacity: CapacityWaits,
}

impl AskedUnitSave {
    /// How many writers were asked. A save that asked none says nothing about a state whose one
    /// writer is not running.
    pub(in crate::runtime) fn writers(&self) -> usize {
        self.asked.writers()
    }

    /// Wait until every writer that was asked has answered, or until one cannot any more. Dropping
    /// the wait loses nothing.
    pub(in crate::runtime) async fn answer(&self) -> SaveAnswer {
        self.asked.answer().await
    }

    /// Wait until a writer waits for capacity, when `waits` says that none did, or until none does
    /// any more.
    async fn capacity_wait_other_than(&self, waits: bool) {
        if waits {
            self.capacity.ended().await;
        } else {
            self.capacity.began().await;
        }
    }
}

/// Everything that can change which of a unit's states this server keeps, and through which tasks.
///
/// Whoever follows a unit subscribes first and looks the unit up afterwards, so a change in between
/// ends the wait at once.
struct UnitSignals {
    installations: Installations,
    /// Every state assignment this server publishes, which names the unit's owner and replicas.
    assignments: watch::Receiver<u64>,
    /// Every ingestor that started here, which follows the installation of its plan.
    ingestor_starts: watch::Receiver<()>,
}

/// What announces that this server installed another revision of a domain.
enum Installations {
    /// The installations of a domain this server knows.
    OfDomain(watch::Receiver<u64>),
    /// Every committed revision this server applied, one of which brings the domain here.
    OfAnyDomain(watch::Receiver<AppliedRuntimeRevisions>),
}

impl UnitSignals {
    fn subscribe(runtime: &Runtime, domain: &DomainName) -> Self {
        let installations = match runtime.installed_revisions(domain) {
            Some(installed) => Installations::OfDomain(installed),
            None => Installations::OfAnyDomain(runtime.inner.applied_runtime_revisions.subscribe()),
        };
        Self {
            installations,
            assignments: runtime.state_assignment_publications(),
            ingestor_starts: runtime.inner.ingestor_starts.subscribe(),
        }
    }

    /// Wait until one of them changed since they were subscribed to.
    async fn changed(&mut self) {
        let installed = async {
            match &mut self.installations {
                Installations::OfDomain(installed) => installed.changed().await,
                Installations::OfAnyDomain(applied) => applied.changed().await,
            }
        };
        let changed = nervix_primitives::select! {
            installed = installed => installed,
            assigned = self.assignments.changed() => assigned,
            started = self.ingestor_starts.changed() => started,
        };
        changed.assured(
            "the runtime whoever waits works for keeps every sender, a domain's entry included, \
             for as long as it lives",
        );
    }
}

impl Runtime {
    /// What the schedule this server installed says of `unit`'s state: its identity, its history,
    /// who runs it and who keeps copies.
    fn installed_assignment(
        &self,
        domain: &DomainName,
        unit: &NodeUnitRef,
    ) -> Option<StdArc<ScheduledStateAssignment>> {
        let unit = DomainNodeUnitRef::new(unit.node.in_domain(domain), unit.unit);
        self.inner
            .state_replication_routing
            .assignment_for_unit(&unit)?
            .load_full()
    }

    /// Where this server's own run of `unit` keeps the state of kind `state` the unit has once, or
    /// nothing while this server has installed no identity for it.
    fn run_unit_state(
        &self,
        domain: &DomainName,
        unit: &NodeUnitRef,
        state: RuntimeStateKind,
    ) -> Option<RuntimeStatePlacement> {
        let placed = self.run_state_placement_for_unit(
            domain,
            state,
            unit.node.kind,
            unit.node.identifier.clone(),
            unit.unit,
            None,
        );
        // The one thing a placement can lack is the identity the schedule gives the unit.
        placed.ok()
    }

    /// Where this server keeps its copy of the state of kind `state` that `unit` has once on its
    /// owner, or nothing while this server has installed no identity for it.
    fn copied_unit_state(
        &self,
        domain: &DomainName,
        unit: &NodeUnitRef,
        state: RuntimeStateKind,
    ) -> Option<RuntimeStatePlacement> {
        let placed = self.owner_state_placement_for_unit(
            domain,
            state,
            unit.node.kind,
            unit.node.identifier.clone(),
            unit.unit,
            None,
        );
        // As for a run of the unit, only its identity can be missing.
        placed.ok()
    }
}
