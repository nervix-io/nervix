//! A complete sync report rebuilt from the view every binding reads it through.
//!
//! Layer: test harness.
//! - **Owns.** Rebuilding a sync report from its view alone, and refusing a view that shows a value
//!   beside an ending, a level or a wait it does not belong to.
//! - **Depends on.** The production view.
//! - **Must not know.** Any host language, or how a report travels.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "rebuilds a sync report from its host view")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU32,
};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    ClusterNodeName, DomainName, NodeRef, NodeUnitRef, SyncCancellation, SyncReplicas, SyncTarget,
    SyncedPartition, Unit,
};

use super::{model_kind, model_name};
use crate::{
    InspectionUnitKind, OwnershipStateComponent, PartitionSync, PartitionSyncOutcome, SyncEnding,
    SyncFailure, SyncLevel, SyncReport, SyncWait, SyncWaitKind,
};

/// The report a sync view shows, checking that the view lists its entries once and in the report's
/// order.
pub(super) fn rebuilt_sync(report: &SyncReport) -> nervix_models::SyncReport {
    let mut partitions = BTreeMap::new();
    for shown in report.partitions() {
        let partition = SyncedPartition {
            unit: NodeUnitRef::new(
                NodeRef::new(model_kind(shown.entity_kind()), model_name(shown.entity())),
                unit(shown),
            ),
            owner: shown.owner().map(cluster_node),
        };
        if let Some((latest, _)) = partitions.last_key_value() {
            assert!(
                *latest < partition,
                "a view lists each partition once, in order"
            );
        }
        let sync = nervix_models::PartitionSync {
            confirmed: shown.confirmed,
            asked: shown.asked,
            outcome: outcome(shown),
        };
        partitions.insert(partition, sync);
    }
    let mut unsaved = BTreeMap::new();
    for shown in report.unsaved() {
        let entity = NodeRef::new(model_kind(shown.entity_kind()), model_name(shown.entity()));
        if let Some((latest, _)) = unsaved.last_key_value() {
            assert!(*latest < entity, "a view lists each entity once, in order");
        }
        unsaved.insert(entity, states(shown.states()));
    }
    nervix_models::SyncReport {
        domain: DomainName::parse(report.domain()).assured("a view names its domain validly"),
        level: level(report),
        ending: ending(report),
        partitions,
        unsaved,
    }
}

fn cluster_node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("a view names a server validly")
}

fn level(report: &SyncReport) -> nervix_models::SyncLevel {
    use nervix_models::SyncLevel::{Durable, InMemory};

    let counted = match report.level_replicas() {
        Some(count) => {
            let count = NonZeroU32::new(count).assured("a level names at least one replica");
            Some(SyncReplicas::Count(count))
        }
        None => None,
    };
    match (report.level(), counted) {
        (SyncLevel::DurableToOwner, None) => Durable(SyncTarget::Owner),
        (SyncLevel::DurableToReplicas, Some(count)) => Durable(SyncTarget::Replicas(count)),
        (SyncLevel::DurableToAllReplicas, None) => Durable(SyncTarget::Replicas(SyncReplicas::All)),
        (SyncLevel::InMemoryToReplicas, Some(count)) => InMemory(count),
        (SyncLevel::InMemoryToAllReplicas, None) => InMemory(SyncReplicas::All),
        (level, counted) => panic!("a view shows {level:?} with {counted:?}"),
    }
}

fn ending(report: &SyncReport) -> nervix_models::SyncEnding {
    let cancellation = match (report.ending(), report.cancel_after()) {
        (SyncEnding::Reached, None) => return nervix_models::SyncEnding::Reached,
        (SyncEnding::Failed, None) => return nervix_models::SyncEnding::Failed,
        (SyncEnding::CancelledByRequest, None) => SyncCancellation::Requested,
        (SyncEnding::CancelledByLimit, Some(after)) => SyncCancellation::Limit { after },
        (SyncEnding::CancelledByStop, None) => SyncCancellation::DomainStopped,
        (SyncEnding::CancelledByLeadershipLoss, None) => SyncCancellation::LeadershipLost,
        (ending, after) => panic!("a view shows {ending:?} with {after:?}"),
    };
    nervix_models::SyncEnding::Cancelled(cancellation)
}

fn unit(shown: &PartitionSync) -> Unit {
    match (shown.unit_kind(), shown.unit_index()) {
        (InspectionUnitKind::Single, None) => Unit::SINGLE,
        (InspectionUnitKind::Partition, Some(index)) => {
            Unit::partition(u32::try_from(index).assured("a partition's number is a u32"))
        }
        (InspectionUnitKind::Instance, Some(index)) => {
            Unit::try_instance(index).assured("a view numbers an instance within its range")
        }
        (kind, index) => panic!("a view shows the unit {kind:?} with {index:?}"),
    }
}

fn outcome(shown: &PartitionSync) -> nervix_models::PartitionSyncOutcome {
    match (shown.outcome(), shown.waiting_for(), shown.failure()) {
        (PartitionSyncOutcome::Reached, None, None) => nervix_models::PartitionSyncOutcome::Reached,
        (PartitionSyncOutcome::Cancelled, Some(wait), None) => {
            nervix_models::PartitionSyncOutcome::Cancelled {
                waiting_for: waiting_for(wait),
            }
        }
        (PartitionSyncOutcome::Failed, None, Some(failure)) => {
            nervix_models::PartitionSyncOutcome::Failed {
                reason: match failure {
                    SyncFailure::OwnerLost => nervix_models::SyncFailure::OwnerLost,
                    SyncFailure::SaveFailed => nervix_models::SyncFailure::SaveFailed,
                },
            }
        }
        (outcome, wait, failure) => {
            panic!("a view shows {outcome:?} with {wait:?} and {failure:?}")
        }
    }
}

fn waiting_for(wait: &SyncWait) -> nervix_models::SyncWait {
    match (wait.kind(), wait.states(), wait.assigned(), wait.nodes()) {
        (SyncWaitKind::NoOwner, None, None, None) => nervix_models::SyncWait::NoOwner,
        (SyncWaitKind::Owner, None, None, None) => nervix_models::SyncWait::Owner,
        (SyncWaitKind::Save, Some(shown), None, None) => nervix_models::SyncWait::Save {
            states: states(shown),
        },
        (SyncWaitKind::Capacity, Some(shown), None, None) => nervix_models::SyncWait::Capacity {
            states: states(shown),
        },
        (SyncWaitKind::Servers, None, Some(assigned), None) => {
            nervix_models::SyncWait::Servers { assigned }
        }
        (SyncWaitKind::Replicas, None, None, Some(shown)) => {
            let nodes: BTreeSet<_> = shown.iter().cloned().collect();
            assert!(
                nodes.iter().eq(shown),
                "a view lists each replica once, in order"
            );
            nervix_models::SyncWait::Replicas { nodes }
        }
        (kind, states, assigned, nodes) => {
            panic!("a view shows {kind:?} with {states:?}, {assigned:?} and {nodes:?}")
        }
    }
}

fn states(shown: &[OwnershipStateComponent]) -> BTreeSet<nervix_models::OwnershipStateComponent> {
    let mut states = BTreeSet::new();
    for state in shown.iter().copied().map(state) {
        if let Some(latest) = states.last() {
            assert!(*latest < state, "a view lists each state once, in order");
        }
        states.insert(state);
    }
    states
}

fn state(state: OwnershipStateComponent) -> nervix_models::OwnershipStateComponent {
    use nervix_models::OwnershipStateComponent as State;

    match state {
        OwnershipStateComponent::BranchAggregated => State::BranchAggregated,
        OwnershipStateComponent::BranchLifecycle => State::BranchLifecycle,
        OwnershipStateComponent::Deduplicator => State::Deduplicator,
        OwnershipStateComponent::KafkaOffsets => State::KafkaOffsets,
        OwnershipStateComponent::MaterializedRelay => State::MaterializedRelay,
        OwnershipStateComponent::WasmProcessor => State::WasmProcessor,
        OwnershipStateComponent::WindowProcessor => State::WindowProcessor,
        OwnershipStateComponent::Inferencer => State::Inferencer,
        OwnershipStateComponent::ReordererRows => State::ReordererRows,
        OwnershipStateComponent::CorrelatorRecords => State::CorrelatorRecords,
        OwnershipStateComponent::RequiredWaitMessages => State::RequiredWaitMessages,
        OwnershipStateComponent::EmitterUncommittedRecords => State::EmitterUncommittedRecords,
        OwnershipStateComponent::IcebergStagedRows => State::IcebergStagedRows,
        OwnershipStateComponent::RateLimitAllowances => State::RateLimitAllowances,
    }
}
