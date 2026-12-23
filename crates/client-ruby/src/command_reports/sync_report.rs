//! Ruby access to the independently retained report of a `SYNC`.
//!
//! Layer: edges.
//! - **Owns.** Read-only Ruby views of how a `SYNC` ended, how far each partition came and which
//!   states have no saved form.
//! - **Depends on.** The shared host report and Magnus.
//! - **Must not know.** Command text, or how a partition is saved or copied.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "projects a sync report to Ruby")
)]

use magnus::{DataTypeFunctions, Error, RArray, RModule, Ruby, TypedData, method, prelude::*};
use meticulous::ResultExt as _;
use nervix_client_host as host;

use crate::enums;

/// The stable values of the states, in the order a report lists them.
fn codes(states: &[host::OwnershipStateComponent]) -> Vec<i32> {
    states
        .iter()
        .copied()
        .map(enums::OwnershipStateComponent::code)
        .collect()
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::SyncReport", free_immediately)]
pub(crate) struct SyncReport {
    owner: host::SyncReport,
}

impl SyncReport {
    pub(crate) fn new(owner: host::SyncReport) -> Self {
        Self { owner }
    }

    fn domain(&self) -> &str {
        self.owner.domain()
    }

    fn level(&self) -> i32 {
        enums::SyncLevel::code(self.owner.level())
    }

    fn level_replicas(&self) -> Option<u32> {
        self.owner.level_replicas()
    }

    fn ending(&self) -> i32 {
        enums::SyncEnding::code(self.owner.ending())
    }

    fn cancel_after_nanos(&self) -> Option<u64> {
        self.owner.cancel_after().map(host::nanos)
    }

    fn partitions(&self) -> RArray {
        let ruby = Ruby::get().assured("a native Ruby getter holds the GVL");
        ruby.ary_from_iter(
            self.owner
                .partitions()
                .iter()
                .map(|partition| PartitionSync {
                    partition: partition.clone(),
                }),
        )
    }

    fn unsaved(&self) -> RArray {
        let ruby = Ruby::get().assured("a native Ruby getter holds the GVL");
        ruby.ary_from_iter(self.owner.unsaved().iter().map(|entity| UnsavedStates {
            entity: entity.clone(),
        }))
    }
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::PartitionSync", free_immediately)]
struct PartitionSync {
    partition: host::PartitionSync,
}

impl PartitionSync {
    fn entity_kind(&self) -> &str {
        self.partition.entity_kind()
    }

    fn entity(&self) -> &str {
        self.partition.entity()
    }

    fn unit_kind(&self) -> i32 {
        enums::InspectionUnitKind::code(self.partition.unit_kind())
    }

    fn unit_index(&self) -> Option<u64> {
        self.partition.unit_index()
    }

    fn owner(&self) -> Option<&str> {
        self.partition.owner()
    }

    fn confirmed(&self) -> u32 {
        self.partition.confirmed
    }

    fn asked(&self) -> u32 {
        self.partition.asked
    }

    fn outcome(&self) -> i32 {
        enums::PartitionSyncOutcome::code(self.partition.outcome())
    }

    fn waiting_for(&self) -> Option<SyncWait> {
        let wait = self.partition.waiting_for()?;
        Some(SyncWait { wait: wait.clone() })
    }

    fn failure(&self) -> Option<i32> {
        self.partition.failure().map(enums::SyncFailure::code)
    }
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::SyncWait", free_immediately)]
struct SyncWait {
    wait: host::SyncWait,
}

impl SyncWait {
    fn kind(&self) -> i32 {
        enums::SyncWaitKind::code(self.wait.kind())
    }

    fn states(&self) -> Option<Vec<i32>> {
        self.wait.states().map(codes)
    }

    fn assigned(&self) -> Option<u32> {
        self.wait.assigned()
    }

    fn nodes(&self) -> Option<Vec<String>> {
        let nodes = self.wait.nodes()?;
        Some(nodes.iter().map(|node| node.to_string()).collect())
    }
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::UnsavedStates", free_immediately)]
struct UnsavedStates {
    entity: host::UnsavedStates,
}

impl UnsavedStates {
    fn entity_kind(&self) -> &str {
        self.entity.entity_kind()
    }

    fn entity(&self) -> &str {
        self.entity.entity()
    }

    fn states(&self) -> Vec<i32> {
        codes(self.entity.states())
    }
}

pub(super) fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
    let report = crate::class(ruby, module, "SyncReport")?;
    report.define_method("domain", method!(SyncReport::domain, 0))?;
    report.define_method("level", method!(SyncReport::level, 0))?;
    report.define_method("level_replicas", method!(SyncReport::level_replicas, 0))?;
    report.define_method("ending", method!(SyncReport::ending, 0))?;
    report.define_method(
        "cancel_after_nanos",
        method!(SyncReport::cancel_after_nanos, 0),
    )?;
    report.define_method("partitions", method!(SyncReport::partitions, 0))?;
    report.define_method("unsaved", method!(SyncReport::unsaved, 0))?;
    let partition = crate::class(ruby, module, "PartitionSync")?;
    partition.define_method("entity_kind", method!(PartitionSync::entity_kind, 0))?;
    partition.define_method("entity", method!(PartitionSync::entity, 0))?;
    partition.define_method("unit_kind", method!(PartitionSync::unit_kind, 0))?;
    partition.define_method("unit_index", method!(PartitionSync::unit_index, 0))?;
    partition.define_method("owner", method!(PartitionSync::owner, 0))?;
    partition.define_method("confirmed", method!(PartitionSync::confirmed, 0))?;
    partition.define_method("asked", method!(PartitionSync::asked, 0))?;
    partition.define_method("outcome", method!(PartitionSync::outcome, 0))?;
    partition.define_method("waiting_for", method!(PartitionSync::waiting_for, 0))?;
    partition.define_method("failure", method!(PartitionSync::failure, 0))?;
    let wait = crate::class(ruby, module, "SyncWait")?;
    wait.define_method("kind", method!(SyncWait::kind, 0))?;
    wait.define_method("states", method!(SyncWait::states, 0))?;
    wait.define_method("assigned", method!(SyncWait::assigned, 0))?;
    wait.define_method("nodes", method!(SyncWait::nodes, 0))?;
    let unsaved = crate::class(ruby, module, "UnsavedStates")?;
    unsaved.define_method("entity_kind", method!(UnsavedStates::entity_kind, 0))?;
    unsaved.define_method("entity", method!(UnsavedStates::entity, 0))?;
    unsaved.define_method("states", method!(UnsavedStates::states, 0))?;
    Ok(())
}
