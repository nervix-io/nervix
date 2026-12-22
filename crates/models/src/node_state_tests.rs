use std::collections::BTreeSet;

use strum::IntoEnumIterator as _;

use crate::{
    ModelKind, OwnershipStateComponent, OwnershipStateReset, OwnershipStateResetCause,
    StateReplication,
};

#[test]
fn every_kind_declares_each_state_once_in_component_order() {
    for kind in ModelKind::iter() {
        let kept = kind.kept_states();
        assert!(
            kept.is_sorted_by(|left, right| left < right),
            "{kind:?} declares {kept:?} out of component order or twice"
        );
    }
}

#[test]
fn a_kind_keeps_state_exactly_when_it_is_a_graph_node() {
    for kind in ModelKind::iter() {
        assert_eq!(
            kind.kept_states().is_empty(),
            !kind.is_schedulable(),
            "{kind:?} is configuration exactly when it keeps nothing"
        );
    }
}

/// The replicated states each kind keeps, written out beside the declaration: a kind that keeps
/// another set recovers, hands off, backs up or describes itself otherwise.
#[test]
fn every_kind_keeps_exactly_its_own_replicated_states() {
    for kind in ModelKind::iter() {
        let kept = kind.kept_states();
        let branch_metrics =
            kind.is_schedulable() && !matches!(kind, ModelKind::Relay | ModelKind::Parametrizer);
        assert_eq!(
            kept.contains(&OwnershipStateComponent::BranchAggregated),
            branch_metrics,
            "{kind:?} aggregates branch metrics"
        );
        let branch_lifecycle = kind.is_processor()
            || matches!(
                kind,
                ModelKind::Ingestor | ModelKind::Reingestor | ModelKind::Parametrizer
            );
        assert_eq!(
            kind.keeps_branch_lifecycle(),
            branch_lifecycle,
            "{kind:?} keeps a branch lifecycle"
        );
        let mut own = BTreeSet::new();
        for component in kept {
            let shared = matches!(
                component,
                OwnershipStateComponent::BranchAggregated
                    | OwnershipStateComponent::BranchLifecycle
            );
            if component.replication().is_replicated() && !shared {
                own.insert(*component);
            }
        }
        let expected = match kind {
            ModelKind::Deduplicator => BTreeSet::from([OwnershipStateComponent::Deduplicator]),
            ModelKind::WasmProcessor => BTreeSet::from([OwnershipStateComponent::WasmProcessor]),
            ModelKind::WindowProcessor => {
                BTreeSet::from([OwnershipStateComponent::WindowProcessor])
            }
            ModelKind::Inferencer => BTreeSet::from([OwnershipStateComponent::Inferencer]),
            ModelKind::Correlator => BTreeSet::from([OwnershipStateComponent::CorrelatorRecords]),
            ModelKind::Relay => BTreeSet::from([OwnershipStateComponent::MaterializedRelay]),
            ModelKind::Ingestor => BTreeSet::from([OwnershipStateComponent::KafkaOffsets]),
            ModelKind::Schema
            | ModelKind::WireJsonSchema
            | ModelKind::WireCborSchema
            | ModelKind::WireAvroSchema
            | ModelKind::Codec
            | ModelKind::Client
            | ModelKind::Vhost
            | ModelKind::Parametrizer
            | ModelKind::Endpoint
            | ModelKind::SignalingProtocol
            | ModelKind::Generator
            | ModelKind::Reingestor
            | ModelKind::Lookup
            | ModelKind::Junction
            | ModelKind::Reorderer
            | ModelKind::Emitter
            | ModelKind::Placement
            | ModelKind::Udf => BTreeSet::new(),
        };
        assert_eq!(own, expected, "{kind:?} keeps its own replicated state");
    }
}

/// The states no replica keeps are known debt that only shrinks. Each names the open task that
/// gives it a replica, and a state added without a replica fails here.
#[test]
fn the_states_held_without_a_replica_are_exactly_the_known_gaps() {
    let mut gaps = Vec::new();
    for component in OwnershipStateComponent::iter() {
        if let StateReplication::HeldWithoutReplica { repair } = component.replication() {
            gaps.push((component, repair));
        }
    }
    assert_eq!(
        gaps,
        [
            (
                OwnershipStateComponent::ReordererRows,
                "https://app.clickup.com/t/1k5v1m77hfx"
            ),
            (
                OwnershipStateComponent::RequiredWaitMessages,
                "https://app.clickup.com/t/86bd1jt5r"
            ),
            (
                OwnershipStateComponent::EmitterUncommittedRecords,
                "https://app.clickup.com/t/86bd1jtd5"
            ),
            (
                OwnershipStateComponent::IcebergStagedRows,
                "https://app.clickup.com/t/86bd1juhh"
            ),
            (
                OwnershipStateComponent::RateLimitAllowances,
                "https://app.clickup.com/t/86bcxur83"
            ),
        ]
    );
}

/// Every state replicas keep has its archive section, but two: branch metrics, which a restored
/// entity starts afresh, and the records a correlator holds, the one recorded exception, which
/// <https://app.clickup.com/t/86bd1jt22> ends. A replicated state added without its section fails
/// here.
#[test]
fn a_backup_archives_every_replicated_state_but_branch_metrics_and_correlator_records() {
    let mut archived = BTreeSet::new();
    for component in OwnershipStateComponent::iter() {
        if component.is_archived() {
            archived.insert(component);
        }
    }
    assert_eq!(
        archived,
        BTreeSet::from([
            OwnershipStateComponent::BranchLifecycle,
            OwnershipStateComponent::Deduplicator,
            OwnershipStateComponent::KafkaOffsets,
            OwnershipStateComponent::MaterializedRelay,
            OwnershipStateComponent::WasmProcessor,
            OwnershipStateComponent::WindowProcessor,
            OwnershipStateComponent::Inferencer,
        ])
    );
}

#[test]
fn a_failover_reports_a_state_no_replica_keeps_as_kept_by_none() {
    for component in OwnershipStateComponent::iter() {
        let cause = match component.replication() {
            StateReplication::Replicated => OwnershipStateResetCause::InvalidCheckpoint,
            StateReplication::HeldWithoutReplica { .. } => OwnershipStateResetCause::NoReplica,
        };
        assert_eq!(
            component.failover_reset(OwnershipStateResetCause::InvalidCheckpoint),
            OwnershipStateReset { component, cause },
            "{component:?}"
        );
    }
}
