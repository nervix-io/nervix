//! What the client makes of the outcomes and notices a server sends.
//!
//! Test harness outside the product layer order.
//! - **Owns.** Assertions that a wire outcome keeps every member in the client's outcome, that an
//!   attach to a finished transaction holds nothing, and that a notice keeps its kind and error.
//! - **Depends on.** The wire outcomes and the fixtures of the parent tests.
//! - **Must not know.** A server; nothing here reaches a network.

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use meticulous::ResultExt as _;
use nervix_client_wire::{
    AttachDisposition, AttachOutcome, CommandDisposition, Diagnostic, LeaderRedirect,
    NodeEndpoints, NoticeKind, NoticeLevel, OutcomeOrigin, ServerNotice, SourceSpan,
};
use nervix_models::{
    ClusterNodeName, DomainStopReport, DropReport, FailedBranchChanges, MessageErrorClass,
    ModelKind, ModelName, NodeRef, NodeStopReport, NodeUnitRef, OwnershipStateComponent,
    PartitionChangeOutcome, PartitionStateChange, PartitionSync, PartitionSyncOutcome,
    ProcessorStateSection, ReportedError, ResourceDescription, ResourceName,
    StateChangeCancellation, StateChangeCounts, StateChangeOperation, StateChangeReport,
    StateTable, StopEnding, StopReport, StopRequestId, SyncCancellation, SyncEnding, SyncLevel,
    SyncReplicas, SyncReport, SyncWait, SyncedPartition, TransactionLifecycle, TransactionPosition,
    TransactionStatus, Unit,
};
use url::Url;

use super::{completed, domain, open_transaction, reference, wire_outcome};
use crate::{CommandOutcome, ServerEvent};

#[test]
fn wire_outcomes_convert_into_public_outcomes() {
    let leader = NodeEndpoints {
        node: ClusterNodeName::parse("node-2").assured("the test node name is valid"),
        grpc_uri: Some(Url::parse("http://127.0.0.1:47393").assured("a literal URL")),
        web_console_uri: None,
    };
    let mut refused = wire_outcome(
        "command-1",
        CommandDisposition::NotLeader(LeaderRedirect {
            leader: Some(leader.clone()),
        }),
        "parse failed",
    );
    refused.diagnostics = vec![Diagnostic {
        message: "bad token".to_string(),
        span: Some(SourceSpan::new(3, 7).assured("the span starts before it ends")),
    }];
    refused.transaction = Some(open_transaction("tx-1", 2));
    let description = ResourceDescription {
        resource: ResourceName::parse("bundle").assured("the test resource name is valid"),
        latest_version: None,
        versions: Vec::new(),
        usages: Vec::new(),
    };
    refused.resource = Some(Box::new(description.clone()));

    let outcome = CommandOutcome::from(refused);

    assert!(!outcome.succeeded());
    assert!(!outcome.already_existed());
    assert_eq!(outcome.execution_reference, Some(reference("command-1")));
    assert_eq!(outcome.origin, Some(OutcomeOrigin::Executed));
    assert_eq!(
        outcome.disposition,
        CommandDisposition::NotLeader(LeaderRedirect {
            leader: Some(leader)
        })
    );
    assert_eq!(outcome.message, "parse failed");
    assert_eq!(outcome.diagnostics.len(), 1);
    assert_eq!(outcome.transaction, Some(open_transaction("tx-1", 2)));
    assert_eq!(outcome.subscription, None);
    assert_eq!(outcome.resource_upload, None);
    assert_eq!(outcome.resource.as_deref(), Some(&description));

    let existing = CommandOutcome::from(wire_outcome(
        "command-2",
        CommandDisposition::Completed {
            already_existed: true,
        },
        "exists",
    ));
    assert!(existing.succeeded());
    assert!(existing.already_existed());

    let server = ServerEvent::from(ServerNotice {
        level: NoticeLevel::Warning,
        kind: NoticeKind::ControlPlane,
        message: "watch out".to_string(),
        error: None,
    });
    assert_eq!(
        server,
        ServerEvent {
            level: NoticeLevel::Warning,
            kind: NoticeKind::ControlPlane,
            message: "watch out".to_string(),
            error: None,
        }
    );

    let reported = ReportedError {
        class: MessageErrorClass::REFUSED,
        node: NodeRef::new(
            ModelKind::Emitter,
            ModelName::parse("orders_db").assured("a valid emitter name"),
        ),
    };
    let runtime = ServerEvent::from(ServerNotice {
        level: NoticeLevel::Error,
        kind: NoticeKind::Runtime,
        message: "emitter 'orders_db' message error in domain 'shop': refused".to_string(),
        error: Some(reported.clone()),
    });
    assert_eq!(runtime.error, Some(reported));
}

#[test]
fn an_outcome_carries_the_reports_of_a_drop_and_of_a_stop() {
    let mut drop_report = DropReport::of([NodeRef::new(
        ModelKind::Reorderer,
        ModelName::parse("held").assured("the test entity name is valid"),
    )]);
    drop_report
        .unreported
        .insert(ClusterNodeName::parse("node-3").assured("the test node name is valid"));
    let stop_report = StopReport {
        domain: domain("orders"),
        ending: StopEnding::Enforced {
            by: StopRequestId::Operator(reference("command-4")),
        },
        teardown: DomainStopReport {
            nodes: BTreeMap::from([(
                ClusterNodeName::parse("node-1").assured("the test node name is valid"),
                NodeStopReport::Unreported,
            )]),
        },
    };
    let mut reported = wire_outcome("command-3", completed(), "reported");
    reported.drop_report = Some(Box::new(drop_report.clone()));
    reported.stop_report = Some(Box::new(stop_report.clone()));

    let reported = CommandOutcome::from(reported);

    assert_eq!(reported.drop_report.as_deref(), Some(&drop_report));
    assert_eq!(reported.stop_report.as_deref(), Some(&stop_report));
    let plain = CommandOutcome::from(wire_outcome("command-5", completed(), "done"));
    assert_eq!(plain.drop_report, None);
    assert_eq!(plain.stop_report, None);
    assert_eq!(plain.sync_report, None);
}

#[test]
fn a_failed_outcome_still_carries_how_far_its_sync_came() {
    let window = NodeRef::new(
        ModelKind::WindowProcessor,
        ModelName::parse("totals").assured("the test entity name is valid"),
    );
    let replica = ClusterNodeName::parse("node-2").assured("the test node name is valid");
    let sync_report = SyncReport {
        domain: domain("orders"),
        level: SyncLevel::InMemory(SyncReplicas::All),
        ending: SyncEnding::Cancelled(SyncCancellation::Limit {
            after: Duration::from_millis(1_500),
        }),
        partitions: BTreeMap::from([(
            SyncedPartition {
                unit: NodeUnitRef::new(window, Unit::SINGLE),
                owner: Some(
                    ClusterNodeName::parse("node-1").assured("the test node name is valid"),
                ),
            },
            PartitionSync {
                confirmed: 1,
                asked: 2,
                outcome: PartitionSyncOutcome::Cancelled {
                    waiting_for: SyncWait::Replicas {
                        nodes: BTreeSet::from([replica]),
                    },
                },
            },
        )]),
        unsaved: BTreeMap::from([(
            NodeRef::new(
                ModelKind::Emitter,
                ModelName::parse("receipts").assured("the test entity name is valid"),
            ),
            BTreeSet::from([OwnershipStateComponent::EmitterUncommittedRecords]),
        )]),
    };
    let mut cancelled = wire_outcome("command-6", CommandDisposition::Failed, "cancelled");
    cancelled.sync_report = Some(Box::new(sync_report.clone()));

    let cancelled = CommandOutcome::from(cancelled);

    assert!(!cancelled.succeeded());
    assert_eq!(cancelled.sync_report.as_deref(), Some(&sync_report));
}

#[test]
fn a_cancelled_state_change_keeps_what_it_changed_beside_its_failure() {
    let report = StateChangeReport {
        target: NodeRef::new(
            ModelKind::Deduplicator,
            ModelName::parse("seen_txns").assured("the test entity name is valid"),
        ),
        table: nervix_models::ChangedStateTable::Builtin(StateTable::Section(
            ProcessorStateSection::Keys,
        )),
        operation: StateChangeOperation::Delete,
        partitions: vec![
            PartitionStateChange {
                unit: Unit::partition(0),
                counts: StateChangeCounts::of_branch(4, 0),
                outcome: PartitionChangeOutcome::Applied,
            },
            PartitionStateChange {
                unit: Unit::partition(1),
                counts: StateChangeCounts::default(),
                outcome: PartitionChangeOutcome::Cancelled(StateChangeCancellation::LimitPassed),
            },
        ],
        failed_branches: FailedBranchChanges::default(),
    };
    let mut cancelled = wire_outcome("command-6", CommandDisposition::Failed, "cancelled");
    cancelled.state_change = Some(Box::new(report.clone()));

    let cancelled = CommandOutcome::from(cancelled);

    assert!(!cancelled.succeeded());
    assert_eq!(cancelled.state_change.as_deref(), Some(&report));
    let plain = CommandOutcome::from(wire_outcome("command-7", completed(), "done"));
    assert_eq!(plain.state_change, None);
}

#[test]
fn an_attach_to_a_finished_transaction_reports_its_final_status_without_holding_it() {
    let committed = TransactionStatus::new(
        "tx-1".to_string(),
        domain("tenant"),
        TransactionLifecycle::Committed,
        TransactionPosition::new(1),
        1,
    )
    .assured("a committed transaction that applied everything is consistent");

    let outcome = CommandOutcome::from(AttachOutcome {
        disposition: AttachDisposition::AlreadyFinished(committed.clone()),
        message: "transaction 'tx-1' finished with outcome COMMITTED".to_string(),
        diagnostics: Vec::new(),
    });

    assert!(!outcome.succeeded());
    assert_eq!(outcome.transaction, Some(committed));
    assert_eq!(
        outcome.message,
        "transaction 'tx-1' finished with outcome COMMITTED"
    );
}
