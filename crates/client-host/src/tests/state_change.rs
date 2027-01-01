//! A complete state change report rebuilt from the view every binding reads it through.
//!
//! Layer: test harness.
//! - **Owns.** Rebuilding a state change report from its view alone.
//! - **Depends on.** The production view and the vocabulary's test generators.
//! - **Must not know.** Any host language, or how a report travels.

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_arbitrary::{Arbitrary, Domain};
use nervix_models::{BranchKeyFingerprint, FailedBranchChanges, NodeRef, StateChangeCounts, Unit};

use super::command_reports::{completed, model_kind, model_name};
use crate::{
    Outcome, PartitionChangeOutcome, StateChangeCancellation, StateChangeFailure,
    StateChangeOperation, StateChangeReport,
};

fn cancellation(cause: StateChangeCancellation) -> nervix_models::StateChangeCancellation {
    match cause {
        StateChangeCancellation::Requested => nervix_models::StateChangeCancellation::Requested,
        StateChangeCancellation::LimitPassed => nervix_models::StateChangeCancellation::LimitPassed,
        StateChangeCancellation::TargetChanged => {
            nervix_models::StateChangeCancellation::TargetChanged
        }
    }
}

fn failure(failure: StateChangeFailure) -> nervix_models::StateChangeFailure {
    match failure {
        StateChangeFailure::ConditionFailed => nervix_models::StateChangeFailure::ConditionFailed,
        StateChangeFailure::RowsTooLarge => nervix_models::StateChangeFailure::RowsTooLarge,
        StateChangeFailure::Interrupted => nervix_models::StateChangeFailure::Interrupted,
        StateChangeFailure::Refused => nervix_models::StateChangeFailure::Refused,
        StateChangeFailure::AssignmentFailed => nervix_models::StateChangeFailure::AssignmentFailed,
        StateChangeFailure::GuestRefused => nervix_models::StateChangeFailure::GuestRefused,
        StateChangeFailure::GuestTrapped => nervix_models::StateChangeFailure::GuestTrapped,
        StateChangeFailure::GuestLimitExceeded => {
            nervix_models::StateChangeFailure::GuestLimitExceeded
        }
        StateChangeFailure::GuestInvalidReply => {
            nervix_models::StateChangeFailure::GuestInvalidReply
        }
        StateChangeFailure::GuestFailed => nervix_models::StateChangeFailure::GuestFailed,
    }
}

fn unit(partition: Option<u32>) -> Unit {
    match partition {
        Some(partition) => Unit::partition(partition),
        None => Unit::SINGLE,
    }
}

/// The report a view shows, checking that a reason stands only beside the outcome it explains.
fn rebuilt(report: &StateChangeReport) -> nervix_models::StateChangeReport {
    let target = NodeRef::new(
        model_kind(report.entity_kind()),
        model_name(report.entity()),
    );
    let table = if target.kind == nervix_models::ModelKind::WasmProcessor {
        nervix_models::ChangedStateTable::Guest(
            nervix_models::FieldName::parse(report.table())
                .assured("a WASM guest table view names a valid identifier"),
        )
    } else {
        nervix_models::ChangedStateTable::Builtin(
            target
                .kind
                .state_table(report.table())
                .assured("a view names a table of its graph node's kind"),
        )
    };
    let operation = match report.operation() {
        StateChangeOperation::Delete => nervix_models::StateChangeOperation::Delete,
        StateChangeOperation::Update => nervix_models::StateChangeOperation::Update,
    };
    let mut partitions = Vec::new();
    for change in report.partitions() {
        let outcome = match (change.outcome(), change.cancellation(), change.failure()) {
            (PartitionChangeOutcome::Applied, None, None) => {
                nervix_models::PartitionChangeOutcome::Applied
            }
            (PartitionChangeOutcome::Cancelled, Some(cause), None) => {
                nervix_models::PartitionChangeOutcome::Cancelled(cancellation(cause))
            }
            (PartitionChangeOutcome::Failed, None, Some(reason)) => {
                nervix_models::PartitionChangeOutcome::Failed(failure(reason))
            }
            mixed => panic!("a view shows a reason beside another outcome: {mixed:?}"),
        };
        partitions.push(nervix_models::PartitionStateChange {
            unit: unit(change.partition()),
            counts: StateChangeCounts {
                branches_examined: change.branches_examined(),
                branches_changed: change.branches_changed(),
                rows_changed: change.rows_changed(),
                rows_in_flight: change.rows_in_flight(),
            },
            outcome,
        });
    }
    let failed = report
        .failed_branches()
        .iter()
        .map(|failed| nervix_models::FailedBranchChange {
            unit: unit(failed.partition()),
            branch: failed.branch().copied().map(BranchKeyFingerprint::new),
            failure: failure(failed.failure()),
        })
        .collect();
    nervix_models::StateChangeReport {
        target,
        table,
        operation,
        partitions,
        failed_branches: FailedBranchChanges::listed(failed, report.failed_branches_not_shown())
            .assured("a view lists its failed branches as the report does"),
    }
}

#[test]
fn an_outcome_without_a_state_change_shows_none() {
    assert!(Outcome::new(completed()).state_change().is_none());
}

#[test]
fn bolero_state_change_views_preserve_complete_reports() {
    bolero::check!().with_type::<[u8; 512]>().for_each(|input| {
        let report = Arbitrary::new(input, Domain::Vocabulary).state_change_report();
        let mut command = completed();
        command.state_change = Some(Box::new(report.clone()));
        let outcome = Outcome::new(command);
        let shown = outcome
            .state_change()
            .assured("the outcome carries its report");
        // A view stays whole once its outcome is gone.
        drop(outcome);
        assert_eq!(rebuilt(&shown), report);
    });
}
