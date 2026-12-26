//! Retained drop, stop and sync reports through the exported C ABI.

mod sync_report;

use std::collections::{BTreeMap, BTreeSet};

use nervix_models::{
    ClusterNodeName, DomainStopReport, ModelKind, ModelName, NodeRef, NodeStopReport, StopCut,
    StopRequestId,
};

use super::*;
use crate::{
    DiscardedWorkKind, DropReport, StopCutKind, StopCutReason, StopEnding, StopReport, SyncReport,
    nx_drop_report_discarded, nx_drop_report_entity, nx_drop_report_entity_count,
    nx_drop_report_free, nx_drop_report_unreported_count, nx_drop_report_unreported_node,
    nx_outcome_drop_report, nx_outcome_stop_report, nx_outcome_sync_report, nx_stop_report_cut,
    nx_stop_report_domain, nx_stop_report_ending, nx_stop_report_enforcing_request,
    nx_stop_report_free, nx_stop_report_node, nx_stop_report_node_count, nx_sync_report_free,
};

fn completed() -> CommandOutcome {
    command_outcome(
        CommandDisposition::Completed {
            already_existed: false,
        },
        false,
    )
}

/// The outcome of a drop of a reorderer that held rows and of a relay that held nothing, which one
/// node did not report.
fn dropped() -> Outcome {
    let reorderer = NodeRef::new(ModelKind::Reorderer, name::<ModelName>("counted"));
    let relay = NodeRef::new(ModelKind::Relay, name::<ModelName>("summaries"));
    let mut outcome = completed();
    outcome.drop_report = Some(Box::new(nervix_models::DropReport {
        entities: BTreeMap::from([
            (
                reorderer,
                BTreeMap::from([
                    (nervix_models::DiscardedWorkKind::HeldRows, 4),
                    (
                        nervix_models::DiscardedWorkKind::UnprocessedMessages,
                        u64::MAX,
                    ),
                ]),
            ),
            (relay, BTreeMap::new()),
        ]),
        unreported: BTreeSet::from([name::<ClusterNodeName>("node-3")]),
    }));
    Outcome::new(outcome)
}

/// The outcome of a stop that ended as `ending`, which cut one publish on one node, nothing on
/// another, and was not reported by a third.
fn stopped(ending: nervix_models::StopEnding) -> Outcome {
    let nodes = BTreeMap::from([
        (
            name::<ClusterNodeName>("node-1"),
            NodeStopReport::Reported {
                cuts: [
                    StopCut {
                        entity: NodeRef::new(ModelKind::Emitter, name::<ModelName>("published")),
                        kind: nervix_models::StopCutKind::PublishOnTheWire,
                        items: 7,
                    },
                    StopCut {
                        entity: NodeRef::new(ModelKind::Reorderer, name::<ModelName>("counted")),
                        kind: nervix_models::StopCutKind::ReordererRows,
                        items: u64::MAX,
                    },
                ]
                .into_iter()
                .collect(),
            },
        ),
        (
            name::<ClusterNodeName>("node-2"),
            NodeStopReport::Reported {
                cuts: nervix_models::StopCuts::default(),
            },
        ),
        (
            name::<ClusterNodeName>("node-3"),
            NodeStopReport::Unreported,
        ),
    ]);
    let mut outcome = completed();
    outcome.stop_report = Some(Box::new(nervix_models::StopReport {
        domain: name("tenant"),
        ending,
        teardown: DomainStopReport { nodes },
    }));
    Outcome::new(outcome)
}

/// The bytes a borrowing accessor wrote.
///
/// # Safety
/// `data` and `len` came from one accessor of a handle that is still live.
unsafe fn borrowed<'a>(data: *const u8, len: usize) -> &'a [u8] {
    // SAFETY: the caller passes one accessor's bytes, which its live handle owns.
    unsafe { slice::from_raw_parts(data, len) }
}

#[test]
fn every_report_enum_has_its_header_value() {
    for (kind, value) in [
        (nervix_models::DiscardedWorkKind::UndeliveredRecords, 1),
        (nervix_models::DiscardedWorkKind::HeldRows, 2),
        (nervix_models::DiscardedWorkKind::WaitingRecords, 3),
        (nervix_models::DiscardedWorkKind::WaitingMessages, 4),
        (nervix_models::DiscardedWorkKind::RetainedPayloads, 5),
        (nervix_models::DiscardedWorkKind::RelayMessages, 6),
        (nervix_models::DiscardedWorkKind::UnprocessedMessages, 7),
    ] {
        assert_eq!(header_value(DiscardedWorkKind::from(kind)), value);
    }
    for (kind, value) in [
        (nervix_models::StopCutKind::NodeWorkInMotion, 1),
        (nervix_models::StopCutKind::RelayBatchesInMotion, 2),
        (nervix_models::StopCutKind::RelayAdmitting, 3),
        (nervix_models::StopCutKind::EmitterRecordsInMotion, 4),
        (nervix_models::StopCutKind::PublishOnTheWire, 5),
        (nervix_models::StopCutKind::ReordererRows, 6),
        (nervix_models::StopCutKind::CorrelatorRecords, 7),
        (nervix_models::StopCutKind::RequiredWaitMessages, 8),
        (nervix_models::StopCutKind::EmitterUndelivered, 9),
        (nervix_models::StopCutKind::BranchLimitEntry, 10),
        (nervix_models::StopCutKind::RelayBatches, 11),
        (nervix_models::StopCutKind::NodeBatches, 12),
        (nervix_models::StopCutKind::IngestorPauseBuffer, 13),
    ] {
        assert_eq!(header_value(StopCutKind::from(kind)), value);
    }
    for (reason, value) in [
        (nervix_models::StopCutReason::Enforcement, 1),
        (nervix_models::StopCutReason::NotSavedYet, 2),
        (nervix_models::StopCutReason::SessionEnded, 3),
    ] {
        assert_eq!(header_value(StopCutReason::from(reason)), value);
    }
    for (ending, value) in [
        (StopEnding::Completed, 1),
        (StopEnding::EnforcedByOperator, 2),
        (StopEnding::EnforcedByLicensing, 3),
    ] {
        assert_eq!(header_value(ending), value);
    }
}

#[test]
fn a_drop_report_lists_every_entity_kind_count_and_node_after_its_outcome_is_freed() {
    let outcome = Box::into_raw(Box::new(dropped()));
    let mut report: *mut DropReport = ptr::null_mut();
    let mut kind = ptr::null();
    let mut kind_len = 0;
    let mut entity = ptr::null();
    let mut entity_len = 0;
    let mut discarded = 0;
    let mut work = DiscardedWorkKind::HeldRows;
    let mut items = 0;
    // SAFETY: handles are live, outputs writable, and each returned handle is freed once below.
    unsafe {
        succeeded(nx_outcome_drop_report(outcome, &mut report));
        nx_outcome_free(outcome);

        assert_eq!(nx_drop_report_entity_count(report), 2);
        assert!(nx_drop_report_entity(
            report,
            0,
            &mut kind,
            &mut kind_len,
            &mut entity,
            &mut entity_len,
            &mut discarded,
        ));
        assert_eq!(borrowed(kind, kind_len), b"RELAY");
        assert_eq!(borrowed(entity, entity_len), b"summaries");
        assert_eq!(discarded, 0);
        assert!(!nx_drop_report_discarded(
            report, 0, 0, &mut work, &mut items
        ));

        assert!(nx_drop_report_entity(
            report,
            1,
            &mut kind,
            &mut kind_len,
            &mut entity,
            &mut entity_len,
            &mut discarded,
        ));
        assert_eq!(borrowed(kind, kind_len), b"REORDERER");
        assert_eq!(borrowed(entity, entity_len), b"counted");
        assert_eq!(discarded, 2);
        assert!(nx_drop_report_discarded(
            report, 1, 0, &mut work, &mut items
        ));
        assert_eq!((work, items), (DiscardedWorkKind::HeldRows, 4));
        assert!(nx_drop_report_discarded(
            report, 1, 1, &mut work, &mut items
        ));
        assert_eq!(
            (work, items),
            (DiscardedWorkKind::UnprocessedMessages, u64::MAX)
        );
        assert!(!nx_drop_report_discarded(
            report, 1, 2, &mut work, &mut items
        ));
        assert!(!nx_drop_report_discarded(
            report, 2, 0, &mut work, &mut items
        ));
        assert!(!nx_drop_report_entity(
            report,
            2,
            &mut kind,
            &mut kind_len,
            &mut entity,
            &mut entity_len,
            &mut discarded,
        ));
        // Every out-parameter of an accessor is optional.
        assert!(nx_drop_report_entity(
            report,
            1,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
        ));

        assert_eq!(nx_drop_report_unreported_count(report), 1);
        assert!(nx_drop_report_unreported_node(
            report,
            0,
            &mut entity,
            &mut entity_len
        ));
        assert_eq!(borrowed(entity, entity_len), b"node-3");
        assert!(!nx_drop_report_unreported_node(
            report,
            1,
            &mut entity,
            &mut entity_len
        ));
        nx_drop_report_free(report);
    }
}

#[test]
fn a_stop_report_names_its_ending_and_every_cut_after_its_outcome_is_freed() {
    let reference = CommandExecutionReference::parse("reference-2").assured("a valid reference");
    let outcome = Box::into_raw(Box::new(stopped(nervix_models::StopEnding::Enforced {
        by: StopRequestId::Operator(reference),
    })));
    let mut report: *mut StopReport = ptr::null_mut();
    let mut text = ptr::null();
    let mut text_len = 0;
    let mut reported = false;
    let mut cuts = 0;
    let mut entity_kind = ptr::null();
    let mut entity_kind_len = 0;
    let mut kind = StopCutKind::NodeBatches;
    let mut reason = StopCutReason::SessionEnded;
    let mut items = 0;
    // SAFETY: handles are live, outputs writable, and each returned handle is freed once below.
    unsafe {
        succeeded(nx_outcome_stop_report(outcome, &mut report));
        nx_outcome_free(outcome);

        nx_stop_report_domain(report, &mut text, &mut text_len);
        assert_eq!(borrowed(text, text_len), b"tenant");
        assert_eq!(
            nx_stop_report_ending(report),
            StopEnding::EnforcedByOperator
        );
        assert!(nx_stop_report_enforcing_request(
            report,
            &mut text,
            &mut text_len
        ));
        assert_eq!(borrowed(text, text_len), b"reference-2");

        assert_eq!(nx_stop_report_node_count(report), 3);
        let expected: [(&[u8], bool, usize); 3] = [
            (b"node-1", true, 2),
            (b"node-2", true, 0),
            (b"node-3", false, 0),
        ];
        for (index, (node, node_reported, node_cuts)) in expected.into_iter().enumerate() {
            assert!(nx_stop_report_node(
                report,
                index,
                &mut text,
                &mut text_len,
                &mut reported,
                &mut cuts,
            ));
            assert_eq!(borrowed(text, text_len), node);
            assert_eq!((reported, cuts), (node_reported, node_cuts));
        }
        assert!(!nx_stop_report_node(
            report,
            3,
            &mut text,
            &mut text_len,
            &mut reported,
            &mut cuts,
        ));

        assert!(nx_stop_report_cut(
            report,
            0,
            0,
            &mut entity_kind,
            &mut entity_kind_len,
            &mut text,
            &mut text_len,
            &mut kind,
            &mut reason,
            &mut items,
        ));
        assert_eq!(borrowed(entity_kind, entity_kind_len), b"EMITTER");
        assert_eq!(borrowed(text, text_len), b"published");
        assert_eq!(
            (kind, reason, items),
            (StopCutKind::PublishOnTheWire, StopCutReason::Enforcement, 7)
        );
        assert!(nx_stop_report_cut(
            report,
            0,
            1,
            &mut entity_kind,
            &mut entity_kind_len,
            &mut text,
            &mut text_len,
            &mut kind,
            &mut reason,
            &mut items,
        ));
        assert_eq!(borrowed(entity_kind, entity_kind_len), b"REORDERER");
        assert_eq!(
            (kind, reason, items),
            (
                StopCutKind::ReordererRows,
                StopCutReason::NotSavedYet,
                u64::MAX
            )
        );
        // A node that cut nothing, one that did not report and one outside the list have no cut.
        for node in [1, 2, 3] {
            assert!(!nx_stop_report_cut(
                report,
                node,
                0,
                &mut entity_kind,
                &mut entity_kind_len,
                &mut text,
                &mut text_len,
                &mut kind,
                &mut reason,
                &mut items,
            ));
        }
        nx_stop_report_free(report);
    }
}

#[test]
fn only_a_stop_an_operator_enforced_names_the_enforcing_request() {
    for (ending, expected) in [
        (nervix_models::StopEnding::Completed, StopEnding::Completed),
        (
            nervix_models::StopEnding::Enforced {
                by: StopRequestId::Licensing,
            },
            StopEnding::EnforcedByLicensing,
        ),
    ] {
        let outcome = Box::into_raw(Box::new(stopped(ending)));
        let mut report: *mut StopReport = ptr::null_mut();
        let mut text = ptr::null();
        let mut text_len = 0;
        // SAFETY: handles are live, outputs writable, and each returned handle is freed once.
        unsafe {
            succeeded(nx_outcome_stop_report(outcome, &mut report));
            assert_eq!(nx_stop_report_ending(report), expected);
            assert!(!nx_stop_report_enforcing_request(
                report,
                &mut text,
                &mut text_len
            ));
            nx_stop_report_free(report);
            nx_outcome_free(outcome);
        }
    }
}

#[test]
fn an_outcome_without_a_report_refuses_it_and_every_release_accepts_no_handle() {
    let outcome = Box::into_raw(Box::new(Outcome::new(completed())));
    let mut drop_report: *mut DropReport = ptr::null_mut();
    let mut stop_report: *mut StopReport = ptr::null_mut();
    let mut sync_report: *mut SyncReport = ptr::null_mut();
    // SAFETY: the outcome is live until it is freed, and a missing handle is a refusal under test.
    unsafe {
        assert_eq!(
            failure_kind(nx_outcome_drop_report(outcome, &mut drop_report)),
            FailureKind::InvalidArgument
        );
        assert_eq!(
            failure_kind(nx_outcome_stop_report(outcome, &mut stop_report)),
            FailureKind::InvalidArgument
        );
        assert_eq!(
            failure_kind(nx_outcome_sync_report(outcome, &mut sync_report)),
            FailureKind::InvalidArgument
        );
        for (failure, expected) in [
            (
                nx_outcome_drop_report(ptr::null(), &mut drop_report),
                FailureKind::InvalidArgument,
            ),
            (
                nx_outcome_drop_report(outcome, ptr::null_mut()),
                FailureKind::InvalidArgument,
            ),
            (
                nx_outcome_stop_report(ptr::null(), &mut stop_report),
                FailureKind::InvalidArgument,
            ),
            (
                nx_outcome_stop_report(outcome, ptr::null_mut()),
                FailureKind::InvalidArgument,
            ),
            (
                nx_outcome_sync_report(ptr::null(), &mut sync_report),
                FailureKind::InvalidArgument,
            ),
            (
                nx_outcome_sync_report(outcome, ptr::null_mut()),
                FailureKind::InvalidArgument,
            ),
        ] {
            assert_eq!(failure_kind(failure), expected);
        }
        assert!(drop_report.is_null());
        assert!(stop_report.is_null());
        assert!(sync_report.is_null());
        nx_drop_report_free(ptr::null_mut());
        nx_stop_report_free(ptr::null_mut());
        nx_sync_report_free(ptr::null_mut());
        nx_outcome_free(outcome);
    }
}
