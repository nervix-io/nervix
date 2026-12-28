//! The retained sync report through the exported C ABI.

use std::{num::NonZeroU32, time::Duration};

use nervix_models::{
    NodeUnitRef, PartitionSync, PartitionSyncOutcome, SyncCancellation, SyncEnding, SyncFailure,
    SyncLevel, SyncReplicas, SyncTarget, SyncWait, SyncedPartition, Unit,
};

use super::*;
use crate::{
    InspectionUnitKind, SyncReport, SyncWaitKind, nx_outcome_sync_report,
    nx_sync_report_cancel_after, nx_sync_report_domain, nx_sync_report_ending, nx_sync_report_free,
    nx_sync_report_level, nx_sync_report_level_replicas, nx_sync_report_partition,
    nx_sync_report_partition_count, nx_sync_report_partition_failure,
    nx_sync_report_partition_owner, nx_sync_report_partition_unit, nx_sync_report_partition_wait,
    nx_sync_report_partition_wait_assigned, nx_sync_report_partition_wait_node,
    nx_sync_report_partition_wait_state, nx_sync_report_unsaved, nx_sync_report_unsaved_count,
    nx_sync_report_unsaved_state,
};

type State = nervix_models::OwnershipStateComponent;

/// How a partition ends when it was cancelled while it waited for `waiting_for`.
fn cancelled(waiting_for: SyncWait) -> PartitionSyncOutcome {
    PartitionSyncOutcome::Cancelled { waiting_for }
}

/// One partition of the window processor `collection_window` for each of `ends`, one replica short
/// of the two each asks for unless it reached the level. No server runs one that waits for an
/// owner.
fn windows(ends: Vec<PartitionSyncOutcome>) -> BTreeMap<SyncedPartition, PartitionSync> {
    let node = NodeRef::new(
        ModelKind::WindowProcessor,
        name::<ModelName>("collection_window"),
    );
    let mut partitions = BTreeMap::new();
    for (index, outcome) in (0_u32..).zip(ends) {
        let owner = match outcome {
            PartitionSyncOutcome::Cancelled {
                waiting_for: SyncWait::NoOwner,
            } => None,
            _ => Some(name("node-1")),
        };
        let confirmed = match outcome {
            PartitionSyncOutcome::Reached => 2,
            _ => 1,
        };
        partitions.insert(
            SyncedPartition {
                unit: NodeUnitRef::new(node.clone(), Unit::partition(index)),
                owner,
            },
            PartitionSync {
                confirmed,
                asked: 2,
                outcome,
            },
        );
    }
    partitions
}

/// The outcome of a `SYNC` at `level` that ended as `ending`, with these partitions and no state
/// that lacks a saved form.
fn synced(
    level: SyncLevel,
    ending: SyncEnding,
    partitions: BTreeMap<SyncedPartition, PartitionSync>,
) -> nervix_models::SyncReport {
    nervix_models::SyncReport {
        domain: name("tenant"),
        level,
        ending,
        partitions,
        unsaved: BTreeMap::new(),
    }
}

/// The report's handle, retained from an outcome that is freed at once.
fn retained(report: nervix_models::SyncReport) -> *mut SyncReport {
    let mut outcome = completed();
    outcome.sync_report = Some(Box::new(report));
    let outcome = Box::into_raw(Box::new(Outcome::new(outcome)));
    let mut handle: *mut SyncReport = ptr::null_mut();
    // SAFETY: the outcome is live until it is freed once here, and the output is writable.
    unsafe {
        succeeded(nx_outcome_sync_report(outcome, &mut handle));
        nx_outcome_free(outcome);
    }
    handle
}

#[test]
fn every_sync_report_enum_has_its_header_value() {
    let one = SyncReplicas::Count(NonZeroU32::MIN);
    for (level, value) in [
        (SyncLevel::Durable(SyncTarget::Owner), 1),
        (SyncLevel::Durable(SyncTarget::Replicas(one)), 2),
        (
            SyncLevel::Durable(SyncTarget::Replicas(SyncReplicas::All)),
            3,
        ),
        (SyncLevel::InMemory(one), 4),
        (SyncLevel::InMemory(SyncReplicas::All), 5),
    ] {
        assert_eq!(header_value(crate::SyncLevel::from(level)), value);
    }
    let limit = SyncCancellation::Limit {
        after: Duration::ZERO,
    };
    for (ending, value) in [
        (SyncEnding::Reached, 1),
        (SyncEnding::Cancelled(SyncCancellation::Requested), 2),
        (SyncEnding::Cancelled(limit), 3),
        (SyncEnding::Cancelled(SyncCancellation::DomainStopped), 4),
        (SyncEnding::Cancelled(SyncCancellation::LeadershipLost), 5),
        (SyncEnding::Failed, 6),
    ] {
        assert_eq!(header_value(crate::SyncEnding::from(ending)), value);
    }
    for (outcome, value) in [
        (crate::PartitionSyncOutcome::Reached, 1),
        (crate::PartitionSyncOutcome::Cancelled, 2),
        (crate::PartitionSyncOutcome::Failed, 3),
    ] {
        assert_eq!(header_value(outcome), value);
    }
    for (wait, value) in [
        (SyncWaitKind::NoOwner, 1),
        (SyncWaitKind::Owner, 2),
        (SyncWaitKind::Save, 3),
        (SyncWaitKind::Capacity, 4),
        (SyncWaitKind::Servers, 5),
        (SyncWaitKind::Replicas, 6),
    ] {
        assert_eq!(header_value(wait), value);
    }
    for (failure, value) in [(SyncFailure::OwnerLost, 1), (SyncFailure::SaveFailed, 2)] {
        assert_eq!(header_value(crate::SyncFailure::from(failure)), value);
    }
    for (state, value) in [
        (State::BranchAggregated, 1),
        (State::BranchLifecycle, 2),
        (State::Deduplicator, 3),
        (State::KafkaOffsets, 4),
        (State::MaterializedRelay, 5),
        (State::WasmProcessor, 6),
        (State::WindowProcessor, 7),
        (State::Inferencer, 8),
        (State::ReordererRows, 9),
        (State::CorrelatorRecords, 10),
        (State::RequiredWaitMessages, 11),
        (State::EmitterUncommittedRecords, 12),
        (State::IcebergStagedRows, 13),
        (State::RateLimitAllowances, 14),
    ] {
        assert_eq!(
            header_value(crate::OwnershipStateComponent::from(state)),
            value
        );
    }
    for (kind, value) in [
        (InspectionUnitKind::Single, 1),
        (InspectionUnitKind::Partition, 2),
        (InspectionUnitKind::Instance, 3),
    ] {
        assert_eq!(header_value(kind), value);
    }
}

#[test]
fn a_sync_report_names_its_level_and_ending_and_every_partition_after_its_outcome_is_freed() {
    let two = SyncReplicas::Count(NonZeroU32::MIN.saturating_add(1));
    let mut partitions = windows(vec![
        PartitionSyncOutcome::Reached,
        PartitionSyncOutcome::Failed {
            reason: SyncFailure::SaveFailed,
        },
    ]);
    let every_server = NodeRef::new(ModelKind::Ingestor, name::<ModelName>("orders_in"));
    let last_instance = Unit::try_instance(Unit::MAX_INSTANCE_INDEX)
        .assured("the last instance is inside the execution unit range");
    for (unit, server) in [
        (Unit::SINGLE, "node-1"),
        (Unit::SINGLE, "node-2"),
        (last_instance, "node-2"),
    ] {
        partitions.insert(
            SyncedPartition {
                unit: NodeUnitRef::new(every_server.clone(), unit),
                owner: Some(name(server)),
            },
            PartitionSync {
                confirmed: 0,
                asked: 0,
                outcome: PartitionSyncOutcome::Reached,
            },
        );
    }
    let report = retained(synced(
        SyncLevel::Durable(SyncTarget::Replicas(two)),
        SyncEnding::Failed,
        partitions,
    ));

    let mut entity_kind = ptr::null();
    let mut entity_kind_len = 0;
    let mut text = ptr::null();
    let mut text_len = 0;
    let mut replicas = 0;
    let mut nanos = 0;
    let mut outcome = crate::PartitionSyncOutcome::Cancelled;
    let mut confirmed = 0;
    let mut asked = 0;
    let mut unit = InspectionUnitKind::Single;
    let mut failure = crate::SyncFailure::OwnerLost;
    let mut wait = SyncWaitKind::NoOwner;
    // SAFETY: the handle is live until it is freed once below, and the outputs are writable.
    unsafe {
        nx_sync_report_domain(report, &mut text, &mut text_len);
        assert_eq!(borrowed(text, text_len), b"tenant");
        assert_eq!(
            nx_sync_report_level(report),
            crate::SyncLevel::DurableToReplicas
        );
        assert!(nx_sync_report_level_replicas(report, &mut replicas));
        assert_eq!(replicas, 2);
        assert_eq!(nx_sync_report_ending(report), crate::SyncEnding::Failed);
        assert!(!nx_sync_report_cancel_after(report, &mut nanos));

        /// One row a host reads: its entity, its outcome with its counts, its unit and its owner.
        struct Row {
            entity: (&'static [u8], &'static [u8]),
            outcome: (crate::PartitionSyncOutcome, u32, u32),
            unit: (InspectionUnitKind, Option<u64>),
            owner: &'static [u8],
        }
        let ingestor = |unit, owner| Row {
            entity: (b"INGESTOR", b"orders_in"),
            outcome: (crate::PartitionSyncOutcome::Reached, 0, 0),
            unit,
            owner,
        };
        let window = |outcome, number| Row {
            entity: (b"WINDOW PROCESSOR", b"collection_window"),
            outcome,
            unit: (InspectionUnitKind::Partition, Some(number)),
            owner: b"node-1",
        };
        let rows = [
            ingestor((InspectionUnitKind::Single, None), b"node-1"),
            ingestor((InspectionUnitKind::Single, None), b"node-2"),
            ingestor(
                (InspectionUnitKind::Instance, Some(Unit::MAX_INSTANCE_INDEX)),
                b"node-2",
            ),
            window((crate::PartitionSyncOutcome::Reached, 2, 2), 0),
            window((crate::PartitionSyncOutcome::Failed, 1, 2), 1),
        ];
        assert_eq!(nx_sync_report_partition_count(report), rows.len());
        for (index, row) in rows.iter().enumerate() {
            assert!(nx_sync_report_partition(
                report,
                index,
                &mut entity_kind,
                &mut entity_kind_len,
                &mut text,
                &mut text_len,
                &mut outcome,
                &mut confirmed,
                &mut asked,
            ));
            assert_eq!(borrowed(entity_kind, entity_kind_len), row.entity.0);
            assert_eq!(borrowed(text, text_len), row.entity.1);
            assert_eq!((outcome, confirmed, asked), row.outcome);

            // The number stays as the host left it for a unit that has none.
            const LEFT: u64 = 77;
            let mut number = LEFT;
            assert!(nx_sync_report_partition_unit(
                report,
                index,
                &mut unit,
                &mut number
            ));
            assert_eq!((unit, number), (row.unit.0, row.unit.1.unwrap_or(LEFT)));

            assert!(nx_sync_report_partition_owner(
                report,
                index,
                &mut text,
                &mut text_len
            ));
            assert_eq!(borrowed(text, text_len), row.owner);
            // Only a cancelled partition was still waiting, and only a failed one has a reason.
            assert!(!nx_sync_report_partition_wait(
                report,
                index,
                &mut wait,
                ptr::null_mut(),
                ptr::null_mut(),
            ));
            assert_eq!(
                nx_sync_report_partition_failure(report, index, &mut failure),
                outcome == crate::PartitionSyncOutcome::Failed
            );
        }
        assert_eq!(failure, crate::SyncFailure::SaveFailed);

        // Nothing is read past the last partition.
        let past = rows.len();
        assert!(!nx_sync_report_partition(
            report,
            past,
            &mut entity_kind,
            &mut entity_kind_len,
            &mut text,
            &mut text_len,
            &mut outcome,
            &mut confirmed,
            &mut asked,
        ));
        assert!(!nx_sync_report_partition_unit(
            report,
            past,
            &mut unit,
            ptr::null_mut()
        ));
        assert!(!nx_sync_report_partition_owner(
            report,
            past,
            &mut text,
            &mut text_len
        ));
        assert!(!nx_sync_report_partition_failure(
            report,
            past,
            &mut failure
        ));
        assert_eq!(nx_sync_report_unsaved_count(report), 0);
        nx_sync_report_free(report);
    }
}

#[test]
fn each_cancelled_partition_names_what_it_waited_for() {
    let report = retained(synced(
        SyncLevel::InMemory(SyncReplicas::All),
        SyncEnding::Cancelled(SyncCancellation::DomainStopped),
        windows(vec![
            cancelled(SyncWait::NoOwner),
            cancelled(SyncWait::Owner),
            cancelled(SyncWait::Save {
                states: BTreeSet::from([State::WindowProcessor, State::BranchAggregated]),
            }),
            cancelled(SyncWait::Capacity {
                states: BTreeSet::from([State::BranchLifecycle]),
            }),
            cancelled(SyncWait::Servers { assigned: 1 }),
            cancelled(SyncWait::Replicas {
                nodes: BTreeSet::from([name("node-3"), name("node-2")]),
            }),
        ]),
    ));
    /// What a wait names: its kind, its states, its servers and how many servers keep a copy.
    struct Expected {
        kind: SyncWaitKind,
        states: &'static [crate::OwnershipStateComponent],
        nodes: &'static [&'static [u8]],
        assigned: Option<u32>,
    }
    let names_nothing = |kind| Expected {
        kind,
        states: &[],
        nodes: &[],
        assigned: None,
    };
    let expected = [
        names_nothing(SyncWaitKind::NoOwner),
        names_nothing(SyncWaitKind::Owner),
        Expected {
            states: &[
                crate::OwnershipStateComponent::BranchAggregated,
                crate::OwnershipStateComponent::WindowProcessor,
            ],
            ..names_nothing(SyncWaitKind::Save)
        },
        Expected {
            states: &[crate::OwnershipStateComponent::BranchLifecycle],
            ..names_nothing(SyncWaitKind::Capacity)
        },
        Expected {
            assigned: Some(1),
            ..names_nothing(SyncWaitKind::Servers)
        },
        Expected {
            nodes: &[b"node-2", b"node-3"],
            ..names_nothing(SyncWaitKind::Replicas)
        },
    ];

    let mut kind = SyncWaitKind::NoOwner;
    let mut states = 0;
    let mut nodes = 0;
    let mut assigned = 0;
    let mut state = crate::OwnershipStateComponent::RateLimitAllowances;
    let mut failure = crate::SyncFailure::OwnerLost;
    let mut text = ptr::null();
    let mut text_len = 0;
    // SAFETY: the handle is live until it is freed once below, and the outputs are writable.
    unsafe {
        assert_eq!(nx_sync_report_partition_count(report), expected.len());
        for (index, wait) in expected.iter().enumerate() {
            assert!(nx_sync_report_partition_wait(
                report,
                index,
                &mut kind,
                &mut states,
                &mut nodes
            ));
            assert_eq!(kind, wait.kind);
            assert_eq!((states, nodes), (wait.states.len(), wait.nodes.len()));
            for (position, waited) in wait.states.iter().enumerate() {
                assert!(nx_sync_report_partition_wait_state(
                    report, index, position, &mut state
                ));
                assert_eq!(state, *waited);
            }
            assert!(!nx_sync_report_partition_wait_state(
                report, index, states, &mut state
            ));
            for (position, node) in wait.nodes.iter().enumerate() {
                assert!(nx_sync_report_partition_wait_node(
                    report,
                    index,
                    position,
                    &mut text,
                    &mut text_len
                ));
                assert_eq!(borrowed(text, text_len), *node);
            }
            assert!(!nx_sync_report_partition_wait_node(
                report,
                index,
                nodes,
                &mut text,
                &mut text_len
            ));
            assert_eq!(
                nx_sync_report_partition_wait_assigned(report, index, &mut assigned),
                wait.assigned.is_some()
            );
            if let Some(servers) = wait.assigned {
                assert_eq!(assigned, servers);
            }
            // The first of them has no server, and none of them failed.
            assert_eq!(
                nx_sync_report_partition_owner(report, index, &mut text, &mut text_len),
                index != 0
            );
            assert!(!nx_sync_report_partition_failure(
                report,
                index,
                &mut failure
            ));
        }
        let past = expected.len();
        assert!(!nx_sync_report_partition_wait(
            report,
            past,
            &mut kind,
            &mut states,
            &mut nodes
        ));
        assert!(!nx_sync_report_partition_wait_state(
            report, past, 0, &mut state
        ));
        assert!(!nx_sync_report_partition_wait_node(
            report,
            past,
            0,
            &mut text,
            &mut text_len
        ));
        assert!(!nx_sync_report_partition_wait_assigned(
            report,
            past,
            &mut assigned
        ));
        nx_sync_report_free(report);
    }
}

#[test]
fn only_a_counted_level_names_its_replicas_and_only_a_passed_limit_its_length() {
    let most = SyncReplicas::Count(NonZeroU32::MAX);
    let longest = SyncCancellation::Limit {
        after: Duration::from_nanos(u64::MAX),
    };
    for (level, counted, ending, limit) in [
        (
            SyncLevel::Durable(SyncTarget::Owner),
            None,
            SyncEnding::Reached,
            None,
        ),
        (
            SyncLevel::Durable(SyncTarget::Replicas(SyncReplicas::All)),
            None,
            SyncEnding::Cancelled(SyncCancellation::Requested),
            None,
        ),
        (
            SyncLevel::InMemory(most),
            Some(u32::MAX),
            SyncEnding::Cancelled(longest),
            Some(u64::MAX),
        ),
        (
            SyncLevel::InMemory(SyncReplicas::All),
            None,
            SyncEnding::Cancelled(SyncCancellation::LeadershipLost),
            None,
        ),
    ] {
        let report = retained(synced(level, ending, BTreeMap::new()));
        let mut replicas = 0;
        let mut nanos = 0;
        // SAFETY: the handle is live until it is freed once here, and the outputs are writable.
        unsafe {
            assert_eq!(nx_sync_report_level(report), level.into());
            assert_eq!(nx_sync_report_ending(report), ending.into());
            assert_eq!(
                nx_sync_report_level_replicas(report, &mut replicas),
                counted.is_some()
            );
            assert_eq!(replicas, counted.unwrap_or(0));
            assert_eq!(
                nx_sync_report_cancel_after(report, &mut nanos),
                limit.is_some()
            );
            assert_eq!(nanos, limit.unwrap_or(0));
            assert_eq!(nx_sync_report_partition_count(report), 0);
            nx_sync_report_free(report);
        }
    }
}

#[test]
fn a_sync_report_lists_every_state_with_no_saved_form() {
    let mut report = synced(
        SyncLevel::Durable(SyncTarget::Owner),
        SyncEnding::Reached,
        BTreeMap::new(),
    );
    report.unsaved = BTreeMap::from([
        (
            NodeRef::new(ModelKind::Ingestor, name::<ModelName>("orders_in")),
            BTreeSet::from([State::RateLimitAllowances]),
        ),
        (
            NodeRef::new(ModelKind::Emitter, name::<ModelName>("published")),
            BTreeSet::from([State::IcebergStagedRows, State::EmitterUncommittedRecords]),
        ),
    ]);
    let report = retained(report);
    let mut entity_kind = ptr::null();
    let mut entity_kind_len = 0;
    let mut entity = ptr::null();
    let mut entity_len = 0;
    let mut states = 0;
    let mut state = crate::OwnershipStateComponent::BranchAggregated;
    // SAFETY: the handle is live until it is freed once below, and the outputs are writable.
    unsafe {
        let expected: [(&[u8], &[u8], &[crate::OwnershipStateComponent]); 2] = [
            (
                b"EMITTER",
                b"published",
                &[
                    crate::OwnershipStateComponent::EmitterUncommittedRecords,
                    crate::OwnershipStateComponent::IcebergStagedRows,
                ],
            ),
            (
                b"INGESTOR",
                b"orders_in",
                &[crate::OwnershipStateComponent::RateLimitAllowances],
            ),
        ];
        assert_eq!(nx_sync_report_unsaved_count(report), expected.len());
        for (index, (kind, name, kept)) in expected.into_iter().enumerate() {
            assert!(nx_sync_report_unsaved(
                report,
                index,
                &mut entity_kind,
                &mut entity_kind_len,
                &mut entity,
                &mut entity_len,
                &mut states,
            ));
            assert_eq!(borrowed(entity_kind, entity_kind_len), kind);
            assert_eq!(borrowed(entity, entity_len), name);
            assert_eq!(states, kept.len());
            for (position, unsaved) in kept.iter().enumerate() {
                assert!(nx_sync_report_unsaved_state(
                    report, index, position, &mut state
                ));
                assert_eq!(state, *unsaved);
            }
            assert!(!nx_sync_report_unsaved_state(
                report, index, states, &mut state
            ));
        }
        assert!(!nx_sync_report_unsaved(
            report,
            2,
            &mut entity_kind,
            &mut entity_kind_len,
            &mut entity,
            &mut entity_len,
            &mut states,
        ));
        assert!(!nx_sync_report_unsaved_state(report, 2, 0, &mut state));
        nx_sync_report_free(report);
    }
}
