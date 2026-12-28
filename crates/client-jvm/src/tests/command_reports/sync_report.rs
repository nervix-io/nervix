//! The text of a complete sync report, which Java writes from its records and Rust from the
//! original.
//!
//! Layer: test harness.
//! - **Owns.** The text of every fact of a sync report, with the stable value of each enumeration.
//! - **Depends on.** The vocabulary's report.
//! - **Must not know.** The binding, or how a report travels.

use std::fmt::Write as _;

use meticulous::ResultExt as _;
use nervix_models::{
    OwnershipStateComponent, PartitionSyncOutcome, SyncCancellation, SyncEnding, SyncFailure,
    SyncLevel, SyncReplicas, SyncReport, SyncTarget, SyncWait, UnitKind,
};

/// Every fact of a sync report as Java writes it.
pub(super) fn synced_text(report: &SyncReport) -> String {
    let (level, replicas) = match report.level {
        SyncLevel::Durable(SyncTarget::Owner) => (1, None),
        SyncLevel::Durable(SyncTarget::Replicas(SyncReplicas::Count(count))) => (2, Some(count)),
        SyncLevel::Durable(SyncTarget::Replicas(SyncReplicas::All)) => (3, None),
        SyncLevel::InMemory(SyncReplicas::Count(count)) => (4, Some(count)),
        SyncLevel::InMemory(SyncReplicas::All) => (5, None),
    };
    let (ending, limit) = match report.ending {
        SyncEnding::Reached => (1, None),
        SyncEnding::Cancelled(SyncCancellation::Requested) => (2, None),
        SyncEnding::Cancelled(SyncCancellation::Limit { after }) => (3, Some(after.as_nanos())),
        SyncEnding::Cancelled(SyncCancellation::DomainStopped) => (4, None),
        SyncEnding::Cancelled(SyncCancellation::LeadershipLost) => (5, None),
        SyncEnding::Failed => (6, None),
    };
    let mut text = format!(
        "synced {} {level} {} {ending} {}\n",
        report.domain,
        or_null(replicas),
        or_null(limit)
    );
    for (partition, sync) in &report.partitions {
        let (unit, index) = match partition.unit.unit.kind() {
            UnitKind::Single => (1, None),
            UnitKind::Partition(index) => (2, Some(u64::from(index))),
            UnitKind::Instance(index) => (3, Some(index)),
        };
        let (outcome, wait, failure) = match &sync.outcome {
            PartitionSyncOutcome::Reached => (1, None, None),
            PartitionSyncOutcome::Cancelled { waiting_for } => {
                (2, Some(wait_text(waiting_for)), None)
            }
            PartitionSyncOutcome::Failed { reason } => {
                let reason = match reason {
                    SyncFailure::OwnerLost => 1,
                    SyncFailure::SaveFailed => 2,
                };
                (3, None, Some(reason))
            }
        };
        writeln!(
            text,
            "partition {} {} {unit} {} {} {} {} {outcome} {} {}",
            partition.unit.node.kind.keyword_phrase(),
            partition.unit.node.identifier,
            or_null(index),
            or_null(partition.owner.as_ref()),
            sync.confirmed,
            sync.asked,
            or_null(wait),
            or_null(failure)
        )
        .assured("writing to a String cannot fail");
    }
    for (entity, states) in &report.unsaved {
        writeln!(
            text,
            "unsaved {} {} {}",
            entity.kind.keyword_phrase(),
            entity.identifier,
            list(states.iter().copied().map(state_code))
        )
        .assured("writing to a String cannot fail");
    }
    text
}

/// A value, or what Java appends for a reference that is absent.
fn or_null(value: Option<impl ToString>) -> String {
    match value {
        Some(value) => value.to_string(),
        None => "null".to_owned(),
    }
}

/// A list as Java's own lists write themselves.
fn list(values: impl Iterator<Item = impl ToString>) -> String {
    let values: Vec<_> = values.map(|value| value.to_string()).collect();
    format!("[{}]", values.join(", "))
}

/// What a partition was waiting for: the kind, its states, the servers that keep a copy and the
/// servers it names.
fn wait_text(wait: &SyncWait) -> String {
    let (kind, states, assigned, nodes) = match wait {
        SyncWait::NoOwner => (1, None, None, None),
        SyncWait::Owner => (2, None, None, None),
        SyncWait::Save { states } => (3, Some(states), None, None),
        SyncWait::Capacity { states } => (4, Some(states), None, None),
        SyncWait::Servers { assigned } => (5, None, Some(assigned), None),
        SyncWait::Replicas { nodes } => (6, None, None, Some(nodes)),
    };
    let states = states.map(|states| list(states.iter().copied().map(state_code)));
    let nodes = nodes.map(|nodes| list(nodes.iter()));
    format!(
        "{kind}:{}:{}:{}",
        or_null(states),
        or_null(assigned),
        or_null(nodes)
    )
}

fn state_code(state: OwnershipStateComponent) -> u8 {
    match state {
        OwnershipStateComponent::BranchAggregated => 1,
        OwnershipStateComponent::BranchLifecycle => 2,
        OwnershipStateComponent::Deduplicator => 3,
        OwnershipStateComponent::KafkaOffsets => 4,
        OwnershipStateComponent::MaterializedRelay => 5,
        OwnershipStateComponent::WasmProcessor => 6,
        OwnershipStateComponent::WindowProcessor => 7,
        OwnershipStateComponent::Inferencer => 8,
        OwnershipStateComponent::ReordererRows => 9,
        OwnershipStateComponent::CorrelatorRecords => 10,
        OwnershipStateComponent::RequiredWaitMessages => 11,
        OwnershipStateComponent::EmitterUncommittedRecords => 12,
        OwnershipStateComponent::IcebergStagedRows => 13,
        OwnershipStateComponent::RateLimitAllowances => 14,
    }
}
