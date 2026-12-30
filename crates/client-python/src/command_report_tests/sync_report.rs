//! The text of a complete sync report, which Python writes from the classes' attributes and Rust
//! from the original.

use std::fmt::Write as _;

use meticulous::ResultExt as _;
use nervix_models::{
    OwnershipStateComponent, PartitionSyncOutcome, SyncCancellation, SyncEnding, SyncFailure,
    SyncLevel, SyncReplicas, SyncReport, SyncTarget, SyncWait, UnitKind,
};

/// Every fact of a sync report as the Python code writes it, with the name of each enumeration's
/// member.
pub(super) fn expected_text(report: &SyncReport) -> String {
    let (level, replicas) = match report.level {
        SyncLevel::Durable(SyncTarget::Owner) => ("DURABLE_TO_OWNER", None),
        SyncLevel::Durable(SyncTarget::Replicas(SyncReplicas::Count(count))) => {
            ("DURABLE_TO_REPLICAS", Some(count))
        }
        SyncLevel::Durable(SyncTarget::Replicas(SyncReplicas::All)) => {
            ("DURABLE_TO_ALL_REPLICAS", None)
        }
        SyncLevel::InMemory(SyncReplicas::Count(count)) => ("IN_MEMORY_TO_REPLICAS", Some(count)),
        SyncLevel::InMemory(SyncReplicas::All) => ("IN_MEMORY_TO_ALL_REPLICAS", None),
    };
    let (ending, limit) = match report.ending {
        SyncEnding::Reached => ("REACHED", None),
        SyncEnding::Cancelled(SyncCancellation::Requested) => ("CANCELLED_BY_REQUEST", None),
        SyncEnding::Cancelled(SyncCancellation::Limit { after }) => {
            ("CANCELLED_BY_LIMIT", Some(after.as_nanos()))
        }
        SyncEnding::Cancelled(SyncCancellation::DomainStopped) => ("CANCELLED_BY_STOP", None),
        SyncEnding::Cancelled(SyncCancellation::LeadershipLost) => {
            ("CANCELLED_BY_LEADERSHIP_LOSS", None)
        }
        SyncEnding::Failed => ("FAILED", None),
    };
    let mut text = format!(
        "synced {} {level} {} {ending} {}\n",
        report.domain,
        or_none(replicas),
        or_none(limit)
    );
    for (partition, sync) in &report.partitions {
        let (unit, index) = match partition.unit.unit.kind() {
            UnitKind::Single => ("SINGLE", None),
            UnitKind::Partition(index) => ("PARTITION", Some(u64::from(index))),
            UnitKind::Instance(index) => ("INSTANCE", Some(index)),
        };
        let (outcome, wait, failure) = match &sync.outcome {
            PartitionSyncOutcome::Reached => ("REACHED", None, None),
            PartitionSyncOutcome::Cancelled { waiting_for } => {
                ("CANCELLED", Some(wait_text(waiting_for)), None)
            }
            PartitionSyncOutcome::Failed { reason } => {
                let reason = match reason {
                    SyncFailure::OwnerLost => "OWNER_LOST",
                    SyncFailure::SaveFailed => "SAVE_FAILED",
                };
                ("FAILED", None, Some(reason))
            }
        };
        writeln!(
            text,
            "partition {} {} {unit} {} {} {} {} {outcome} {} {}",
            partition.unit.node.kind.keyword_phrase(),
            partition.unit.node.identifier,
            or_none(index),
            or_none(partition.owner.as_ref()),
            sync.confirmed,
            sync.asked,
            or_none(wait),
            or_none(failure)
        )
        .assured("writing to a String cannot fail");
    }
    for (entity, states) in &report.unsaved {
        writeln!(
            text,
            "unsaved {} {} {}",
            entity.kind.keyword_phrase(),
            entity.identifier,
            list(states.iter().map(state_name))
        )
        .assured("writing to a String cannot fail");
    }
    text
}

/// A value, or what Python writes for an attribute that is absent.
fn or_none(value: Option<impl ToString>) -> String {
    match value {
        Some(value) => value.to_string(),
        None => "None".to_owned(),
    }
}

/// A list of strings as Python writes it.
fn list(values: impl Iterator<Item = String>) -> String {
    let values: Vec<_> = values.map(|value| format!("'{value}'")).collect();
    format!("[{}]", values.join(", "))
}

/// What a partition was waiting for: the kind, its states, the servers that keep a copy and the
/// servers it names.
fn wait_text(wait: &SyncWait) -> String {
    let (kind, states, assigned, nodes) = match wait {
        SyncWait::NoOwner => ("NO_OWNER", None, None, None),
        SyncWait::Owner => ("OWNER", None, None, None),
        SyncWait::Save { states } => ("SAVE", Some(states), None, None),
        SyncWait::Capacity { states } => ("CAPACITY", Some(states), None, None),
        SyncWait::Servers { assigned } => ("SERVERS", None, Some(assigned), None),
        SyncWait::Replicas { nodes } => ("REPLICAS", None, None, Some(nodes)),
    };
    let states = states.map(|states| list(states.iter().map(state_name)));
    let nodes = nodes.map(|nodes| list(nodes.iter().map(|node| node.to_string())));
    format!(
        "{kind}:{}:{}:{}",
        or_none(states),
        or_none(assigned),
        or_none(nodes)
    )
}

fn state_name(state: &OwnershipStateComponent) -> String {
    state.as_ref().to_uppercase()
}
