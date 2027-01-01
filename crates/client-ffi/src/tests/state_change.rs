//! The retained state change report through the exported C ABI.

use nervix_models::{
    BranchKeyFingerprint, FailedBranchChange, FailedBranchChanges, ModelKind, ModelName, NodeRef,
    PartitionStateChange, ProcessorStateSection, StateChangeCounts, StateTable, Unit,
};

use super::*;
use crate::{
    PartitionChangeOutcome, StateChangeCancellation, StateChangeFailure, StateChangeOperation,
    StateChangeReport, nx_outcome_state_change, nx_state_change_report_entity,
    nx_state_change_report_failed_branch, nx_state_change_report_failed_branch_count,
    nx_state_change_report_failed_branch_fingerprint,
    nx_state_change_report_failed_branches_not_shown, nx_state_change_report_free,
    nx_state_change_report_operation, nx_state_change_report_partition,
    nx_state_change_report_partition_count, nx_state_change_report_partition_outcome,
    nx_state_change_report_table,
};

fn reporting(report: Option<nervix_models::StateChangeReport>) -> *mut Outcome {
    let mut outcome = command_outcome(CommandDisposition::Failed, false);
    outcome.state_change = report.map(Box::new);
    Box::into_raw(Box::new(Outcome::new(outcome)))
}

/// A deletion of deduplicator keys that finished in partition 0, passed its limit in partition 1
/// and failed on one branch of partition 2.
fn deletion() -> nervix_models::StateChangeReport {
    let partition = |number, branches, outcome| PartitionStateChange {
        unit: Unit::partition(number),
        counts: StateChangeCounts {
            branches_examined: branches,
            branches_changed: 2,
            rows_changed: 5,
            rows_in_flight: u64::MAX,
        },
        outcome,
    };
    let mut failed_branches = FailedBranchChanges::default();
    failed_branches.add(FailedBranchChange {
        unit: Unit::partition(2),
        branch: Some(BranchKeyFingerprint::new([0xab; 32])),
        failure: nervix_models::StateChangeFailure::ConditionFailed,
    });
    nervix_models::StateChangeReport {
        target: NodeRef::new(ModelKind::Deduplicator, name::<ModelName>("dedup_txns")),
        table: nervix_models::ChangedStateTable::Builtin(StateTable::Section(
            ProcessorStateSection::Keys,
        )),
        operation: nervix_models::StateChangeOperation::Delete,
        partitions: vec![
            partition(0, 7, nervix_models::PartitionChangeOutcome::Applied),
            partition(
                1,
                8,
                nervix_models::PartitionChangeOutcome::Cancelled(
                    nervix_models::StateChangeCancellation::LimitPassed,
                ),
            ),
            partition(
                2,
                9,
                nervix_models::PartitionChangeOutcome::Failed(
                    nervix_models::StateChangeFailure::ConditionFailed,
                ),
            ),
        ],
        failed_branches,
    }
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
fn every_state_change_enum_has_its_header_value() {
    for (operation, value) in [
        (nervix_models::StateChangeOperation::Delete, 1),
        (nervix_models::StateChangeOperation::Update, 2),
    ] {
        assert_eq!(header_value(StateChangeOperation::from(operation)), value);
    }
    for (outcome, value) in [
        (PartitionChangeOutcome::Applied, 1),
        (PartitionChangeOutcome::Cancelled, 2),
        (PartitionChangeOutcome::Failed, 3),
    ] {
        assert_eq!(header_value(outcome), value);
    }
    for (cause, value) in [
        (nervix_models::StateChangeCancellation::Requested, 1),
        (nervix_models::StateChangeCancellation::LimitPassed, 2),
        (nervix_models::StateChangeCancellation::TargetChanged, 3),
    ] {
        assert_eq!(header_value(StateChangeCancellation::from(cause)), value);
    }
    for (failure, value) in [
        (nervix_models::StateChangeFailure::ConditionFailed, 1),
        (nervix_models::StateChangeFailure::RowsTooLarge, 2),
        (nervix_models::StateChangeFailure::Interrupted, 3),
        (nervix_models::StateChangeFailure::Refused, 4),
        (nervix_models::StateChangeFailure::AssignmentFailed, 5),
        (nervix_models::StateChangeFailure::GuestRefused, 6),
        (nervix_models::StateChangeFailure::GuestTrapped, 7),
        (nervix_models::StateChangeFailure::GuestLimitExceeded, 8),
        (nervix_models::StateChangeFailure::GuestInvalidReply, 9),
        (nervix_models::StateChangeFailure::GuestFailed, 10),
    ] {
        assert_eq!(header_value(StateChangeFailure::from(failure)), value);
    }
}

#[test]
fn a_report_names_every_partition_and_failed_branch_after_its_outcome_is_freed() {
    let outcome = reporting(Some(deletion()));
    let mut report: *mut StateChangeReport = ptr::null_mut();
    let mut text = ptr::null();
    let mut text_len = 0;
    let mut other = ptr::null();
    let mut other_len = 0;
    let mut numbered = false;
    let mut partition = u32::MAX;
    let mut counts = [0_u64; 4];
    // SAFETY: handles are live, outputs writable, and each returned handle is freed once below.
    unsafe {
        succeeded(nx_outcome_state_change(outcome, &mut report));
        nx_outcome_free(outcome);

        nx_state_change_report_entity(report, &mut text, &mut text_len, &mut other, &mut other_len);
        assert_eq!(borrowed(text, text_len), b"DEDUPLICATOR");
        assert_eq!(borrowed(other, other_len), b"dedup_txns");
        nx_state_change_report_table(report, &mut text, &mut text_len);
        assert_eq!(borrowed(text, text_len), b"keys");
        assert_eq!(
            nx_state_change_report_operation(report),
            StateChangeOperation::Delete
        );

        assert_eq!(nx_state_change_report_partition_count(report), 3);
        for (index, examined) in [7, 8, 9].into_iter().enumerate() {
            let [branches, changed, rows, in_flight] = &mut counts;
            assert!(nx_state_change_report_partition(
                report,
                index,
                &mut numbered,
                &mut partition,
                branches,
                changed,
                rows,
                in_flight,
            ));
            assert!(numbered);
            assert_eq!(usize::try_from(partition).assured("a small number"), index);
            assert_eq!(counts, [examined, 2, 5, u64::MAX]);
        }

        // Only the reason that belongs to an outcome is written beside it.
        let mut ending = PartitionChangeOutcome::Failed;
        let mut cause = StateChangeCancellation::Requested;
        let mut failure = StateChangeFailure::Refused;
        for (index, expected) in [
            (
                PartitionChangeOutcome::Applied,
                StateChangeCancellation::Requested,
                StateChangeFailure::Refused,
            ),
            (
                PartitionChangeOutcome::Cancelled,
                StateChangeCancellation::LimitPassed,
                StateChangeFailure::Refused,
            ),
            (
                PartitionChangeOutcome::Failed,
                StateChangeCancellation::LimitPassed,
                StateChangeFailure::ConditionFailed,
            ),
        ]
        .into_iter()
        .enumerate()
        {
            assert!(nx_state_change_report_partition_outcome(
                report,
                index,
                &mut ending,
                &mut cause,
                &mut failure,
            ));
            assert_eq!((ending, cause, failure), expected);
        }

        assert_eq!(nx_state_change_report_failed_branch_count(report), 1);
        assert!(nx_state_change_report_failed_branch(
            report,
            0,
            &mut numbered,
            &mut partition,
            &mut failure,
        ));
        assert_eq!(
            (numbered, partition, failure),
            (true, 2, StateChangeFailure::ConditionFailed)
        );
        assert!(nx_state_change_report_failed_branch_fingerprint(
            report,
            0,
            &mut text,
            &mut text_len,
        ));
        assert_eq!(borrowed(text, text_len), [0xab; 32]);
        assert_eq!(nx_state_change_report_failed_branches_not_shown(report), 0);

        // Every out-parameter of an accessor is optional, and an index outside a list has no entry.
        assert!(nx_state_change_report_partition(
            report,
            0,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
        ));
        assert!(!nx_state_change_report_partition(
            report,
            3,
            &mut numbered,
            &mut partition,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
        ));
        assert!(!nx_state_change_report_partition_outcome(
            report,
            3,
            &mut ending,
            &mut cause,
            &mut failure,
        ));
        assert!(!nx_state_change_report_failed_branch(
            report,
            1,
            &mut numbered,
            &mut partition,
            &mut failure,
        ));
        assert!(!nx_state_change_report_failed_branch_fingerprint(
            report,
            1,
            &mut text,
            &mut text_len,
        ));
        nx_state_change_report_free(report);
    }
}

#[test]
fn a_graph_node_that_runs_as_one_unit_numbers_no_partition_and_names_no_branch() {
    let mut failed_branches = FailedBranchChanges::default();
    failed_branches.add(FailedBranchChange {
        unit: Unit::SINGLE,
        branch: None,
        failure: nervix_models::StateChangeFailure::AssignmentFailed,
    });
    let outcome = reporting(Some(nervix_models::StateChangeReport {
        target: NodeRef::new(ModelKind::Relay, name::<ModelName>("profiles")),
        table: nervix_models::ChangedStateTable::Builtin(StateTable::Record),
        operation: nervix_models::StateChangeOperation::Update,
        partitions: vec![PartitionStateChange {
            unit: Unit::SINGLE,
            counts: StateChangeCounts::of_branch(0, 0),
            outcome: nervix_models::PartitionChangeOutcome::Failed(
                nervix_models::StateChangeFailure::AssignmentFailed,
            ),
        }],
        failed_branches,
    }));
    let mut report: *mut StateChangeReport = ptr::null_mut();
    let mut numbered = true;
    let mut partition = u32::MAX;
    let mut failure = StateChangeFailure::Refused;
    let mut text = ptr::null();
    let mut text_len = 0;
    // SAFETY: handles are live, outputs writable, and each returned handle is freed once below.
    unsafe {
        succeeded(nx_outcome_state_change(outcome, &mut report));
        assert_eq!(
            nx_state_change_report_operation(report),
            StateChangeOperation::Update
        );
        assert!(nx_state_change_report_partition(
            report,
            0,
            &mut numbered,
            &mut partition,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
        ));
        assert_eq!((numbered, partition), (false, 0));
        assert!(nx_state_change_report_failed_branch(
            report,
            0,
            &mut numbered,
            &mut partition,
            &mut failure,
        ));
        assert_eq!(
            (numbered, partition, failure),
            (false, 0, StateChangeFailure::AssignmentFailed)
        );
        assert!(!nx_state_change_report_failed_branch_fingerprint(
            report,
            0,
            &mut text,
            &mut text_len,
        ));
        nx_state_change_report_free(report);
        nx_outcome_free(outcome);
    }
}

#[test]
fn an_outcome_without_a_state_change_refuses_its_report() {
    let outcome = reporting(None);
    let mut report: *mut StateChangeReport = ptr::null_mut();
    // SAFETY: the outcome is live until it is freed, and a missing handle is a refusal under test.
    unsafe {
        for failure in [
            nx_outcome_state_change(outcome, &mut report),
            nx_outcome_state_change(outcome, ptr::null_mut()),
            nx_outcome_state_change(ptr::null(), &mut report),
        ] {
            assert_eq!(failure_kind(failure), FailureKind::InvalidArgument);
        }
        assert!(report.is_null());
        nx_state_change_report_free(ptr::null_mut());
        nx_outcome_free(outcome);
    }
}
