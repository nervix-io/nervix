//! The corpus report's lines for how a `SYNC` ended.
//!
//! Layer: test harness.
//! - **Owns.** The spelling every implementation prints a sync report in.
//! - **Depends on.** The decoded report and the corpus' spelling of a unit.
//! - **Must not know.** The text a command's outcome renders the report as.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "spells the corpus' sync report")
)]

use std::collections::BTreeSet;

use nervix_models::{
    OwnershipStateComponent, PartitionSyncOutcome, SyncCancellation, SyncEnding, SyncLevel,
    SyncReplicas, SyncReport, SyncTarget, SyncWait,
};

use super::state_placement;

/// Prints the report, then every partition and every graph node with unsaved states in the order
/// the frame lists them.
pub(super) fn render_sync_report(report: &SyncReport, lines: &mut Vec<String>) {
    lines.push(format!(
        "SYNC domain={} level={} ending={}",
        report.domain,
        level(report.level),
        ending(report.ending)
    ));
    for (partition, sync) in &report.partitions {
        let owner = match &partition.owner {
            Some(owner) => owner.as_str(),
            None => "none",
        };
        lines.push(format!(
            "SYNC_PARTITION entity={:?}/{} unit={} owner={owner} confirmed={} asked={} outcome={}",
            partition.unit.node.kind,
            partition.unit.node.identifier,
            state_placement(partition.unit.unit),
            sync.confirmed,
            sync.asked,
            outcome(&sync.outcome)
        ));
    }
    for (entity, kept) in &report.unsaved {
        lines.push(format!(
            "UNSAVED entity={:?}/{} states={}",
            entity.kind,
            entity.identifier,
            states(kept)
        ));
    }
}

fn level(level: SyncLevel) -> String {
    match level {
        SyncLevel::Durable(SyncTarget::Owner) => "durable:owner".to_string(),
        SyncLevel::Durable(SyncTarget::Replicas(asked)) => {
            format!("durable:{}", replicas(asked))
        }
        SyncLevel::InMemory(asked) => format!("memory:{}", replicas(asked)),
    }
}

fn replicas(replicas: SyncReplicas) -> String {
    match replicas {
        SyncReplicas::Count(count) => format!("replicas:{count}"),
        SyncReplicas::All => "replicas:all".to_string(),
    }
}

fn ending(ending: SyncEnding) -> String {
    let cancellation = match ending {
        SyncEnding::Reached => return "reached".to_string(),
        SyncEnding::Failed => return "failed".to_string(),
        SyncEnding::Cancelled(cancellation) => cancellation,
    };
    match cancellation {
        SyncCancellation::Requested => "cancelled by=request".to_string(),
        SyncCancellation::Limit { after } => {
            format!("cancelled by=limit:{}", after.as_nanos())
        }
        SyncCancellation::DomainStopped => "cancelled by=stop".to_string(),
        SyncCancellation::LeadershipLost => "cancelled by=leadership".to_string(),
    }
}

fn outcome(outcome: &PartitionSyncOutcome) -> String {
    let waiting_for = match outcome {
        PartitionSyncOutcome::Reached => return "reached".to_string(),
        PartitionSyncOutcome::Failed { reason } => return format!("failed reason={reason:?}"),
        PartitionSyncOutcome::Cancelled { waiting_for } => waiting_for,
    };
    let waiting_for = match waiting_for {
        SyncWait::NoOwner => "no-owner".to_string(),
        SyncWait::Owner => "owner".to_string(),
        SyncWait::Save { states: unsaved } => format!("save:{}", states(unsaved)),
        SyncWait::Capacity { states: refused } => format!("capacity:{}", states(refused)),
        SyncWait::Servers { assigned } => format!("servers:{assigned}"),
        SyncWait::Replicas { nodes } => {
            let names: Vec<&str> = nodes.iter().map(|node| node.as_str()).collect();
            format!("replicas:{}", names.join(","))
        }
    };
    format!("cancelled waiting_for={waiting_for}")
}

fn states(states: &BTreeSet<OwnershipStateComponent>) -> String {
    let names: Vec<String> = states.iter().map(|state| format!("{state:?}")).collect();
    names.join(",")
}
