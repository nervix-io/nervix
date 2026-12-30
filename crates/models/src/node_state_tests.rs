use std::collections::BTreeSet;

use meticulous::OptionExt as _;
use strum::IntoEnumIterator as _;

use crate::{
    ModelKind, OwnershipStateComponent, OwnershipStateReset, OwnershipStateResetCause,
    ProcessorStateSection, StateChangeOperation, StateOrigin, StateReplication, StateTable,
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

/// The replicated states each kind keeps: a kind that keeps another set recovers, hands off, backs
/// up or describes itself otherwise.
#[test]
fn every_kind_keeps_exactly_its_replicated_states() {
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
            ModelKind::Reorderer => BTreeSet::from([OwnershipStateComponent::ReordererRows]),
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

/// Every state replicas keep has its archive section, but three: branch metrics, which a restored
/// entity starts afresh, and the rows a reorderer holds and the records a correlator holds, which
/// Graceful Lifecycle 05 (<https://app.clickup.com/t/86bd1jrzn>) and 06
/// (<https://app.clickup.com/t/86bd1jt22>) archive with their acknowledgements. A replicated state
/// added without its section fails here.
#[test]
fn a_backup_archives_every_replicated_state_but_branch_metrics_and_held_rows() {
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

/// The tables a statement reads of each kind, in the order an answer lists them. A name or an order
/// that changes here changes what operators type and what every client receives.
#[test]
fn every_kind_offers_exactly_its_own_state_tables() {
    for kind in ModelKind::iter() {
        let expected: &[&str] = match kind {
            ModelKind::Relay => &["record"],
            ModelKind::Deduplicator => &["keys"],
            ModelKind::Reorderer => &["pending"],
            ModelKind::Correlator => &["left", "right"],
            ModelKind::WindowProcessor => &["rows", "header", "accumulators"],
            ModelKind::Inferencer => &["header", "state"],
            ModelKind::WasmProcessor => &["header"],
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
            | ModelKind::Ingestor
            | ModelKind::Reingestor
            | ModelKind::Lookup
            | ModelKind::Junction
            | ModelKind::Emitter
            | ModelKind::Placement
            | ModelKind::Udf => &[],
        };
        let mut offered = Vec::new();
        for table in kind.state_tables() {
            offered.push(table.name());
            assert_eq!(
                kind.state_table(table.name()),
                Some(table),
                "{kind:?} resolves each table it offers"
            );
        }
        assert_eq!(offered, expected, "{kind:?}");
        assert_eq!(kind.state_table("unknown"), None, "{kind:?}");
    }
    assert_eq!(
        ModelKind::Correlator.state_table("keys"),
        None,
        "a kind resolves no table of another kind"
    );
}

/// A refusal names the state behind a table, so each table belongs to exactly one state of its kind,
/// and a table of another kind belongs to none.
#[test]
fn a_table_reads_one_state_of_its_own_kind() {
    for kind in ModelKind::iter() {
        for table in kind.state_tables() {
            let state = kind
                .state_read_as(table)
                .assured("a kind keeps the state each of its tables reads");
            assert!(kind.kept_states().contains(&state), "{kind:?} {table:?}");
            for other in kind.kept_states() {
                assert_eq!(
                    other.tables().contains(&table),
                    *other == state,
                    "{kind:?} reads {table:?} from one state"
                );
            }
        }
    }
    assert_eq!(
        ModelKind::Deduplicator.state_read_as(StateTable::Record),
        None
    );
}

#[test]
fn a_section_resolves_from_the_table_name_of_its_own_kind_alone() {
    for kind in ModelKind::iter() {
        for table in kind.state_tables() {
            let section = ProcessorStateSection::from_table_name(kind, table.name());
            match table {
                StateTable::Section(expected) => assert_eq!(section, Some(expected), "{kind:?}"),
                StateTable::Record => assert_eq!(section, None, "a relay's record is no section"),
            }
        }
    }
    assert_eq!(
        ProcessorStateSection::from_table_name(ModelKind::Deduplicator, "pending"),
        None
    );
}

/// Every state is either what a graph node's work built or messages it has still to deliver, and
/// deciding wrongly would let a statement destroy a message.
#[test]
fn exactly_the_states_that_hold_undelivered_messages_wait_to_be_sent() {
    let mut waiting = Vec::new();
    for component in OwnershipStateComponent::iter() {
        match component.origin() {
            StateOrigin::BuiltByWork => {}
            StateOrigin::WaitingToBeSent => waiting.push(component),
        }
    }
    assert_eq!(
        waiting,
        [
            OwnershipStateComponent::ReordererRows,
            OwnershipStateComponent::CorrelatorRecords,
            OwnershipStateComponent::RequiredWaitMessages,
            OwnershipStateComponent::EmitterUncommittedRecords,
            OwnershipStateComponent::IcebergStagedRows,
        ]
    );
}

#[test]
fn no_statement_changes_rows_that_wait_to_be_sent() {
    for component in OwnershipStateComponent::iter() {
        for table in component.tables() {
            for operation in StateChangeOperation::iter() {
                assert!(
                    component.origin() == StateOrigin::BuiltByWork || !table.accepts(operation),
                    "{component:?} holds messages, so {table:?} accepts no {operation:?}"
                );
            }
        }
    }
}

/// Every table a statement may change by `operation`, with the kind that keeps it.
fn tables_accepting(operation: StateChangeOperation) -> Vec<(ModelKind, StateTable)> {
    let mut accepting = Vec::new();
    for kind in ModelKind::iter() {
        for table in kind.state_tables() {
            if table.accepts(operation) {
                accepting.push((kind, table));
            }
        }
    }
    accepting
}

#[test]
fn exactly_a_relays_record_a_deduplicators_keys_and_an_inferencers_state_accept_a_delete() {
    assert_eq!(
        tables_accepting(StateChangeOperation::Delete),
        [
            (
                ModelKind::Inferencer,
                StateTable::Section(ProcessorStateSection::State)
            ),
            (ModelKind::Relay, StateTable::Record),
            (
                ModelKind::Deduplicator,
                StateTable::Section(ProcessorStateSection::Keys)
            ),
        ]
    );
}

#[test]
fn exactly_a_relays_record_and_an_inferencers_state_accept_an_update() {
    assert_eq!(
        tables_accepting(StateChangeOperation::Update),
        [
            (
                ModelKind::Inferencer,
                StateTable::Section(ProcessorStateSection::State)
            ),
            (ModelKind::Relay, StateTable::Record),
        ]
    );
}

#[test]
fn every_operation_begins_a_statement_with_its_own_keyword() {
    let mut keywords = BTreeSet::new();
    let mut operations = 0;
    for operation in StateChangeOperation::iter() {
        assert_eq!(
            operation.keyword(),
            operation.as_str().to_ascii_uppercase(),
            "the metric label and the keyword name one operation"
        );
        keywords.insert(operation.keyword());
        operations += 1;
    }
    assert_eq!(keywords.len(), operations);
}
