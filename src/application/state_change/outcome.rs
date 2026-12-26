//! How a statement that changed a state table is answered and recorded.
//!
//! Layer: control plane.
//! - **Owns.** The text of the answer, which is read from the report the statement returns beside
//!   it, whether the command counts as completed, and the one log line of the statement.
//! - **Depends on.** The report of the statement.
//! - **Must not know.** How the rows were changed, the session protocol's encoding, or the
//!   condition and the `SET` list the statement had: neither the answer nor the log repeats them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::collections::BTreeMap;

use nervix_models::{
    DomainName, FailedBranchChange, PartitionChangeOutcome, PartitionStateChange,
    StateChangeCancellation, StateChangeCounts, StateChangeFailure, StateChangeOperation,
    StateChangeReport, Unit,
};
use tracing::info;

use crate::application::command_result::{CommandDisposition, CommandResult};

/// The answer of a statement that ended with `report`. It counts as completed only when every
/// partition applied the change.
pub(super) fn state_change_result(report: StateChangeReport) -> CommandResult {
    let disposition = if report.is_applied() {
        CommandDisposition::Completed {
            already_existed: false,
        }
    } else {
        CommandDisposition::Failed
    };
    CommandResult {
        state_change: Some(Box::new(report.clone())),
        ..CommandResult::new(disposition, answer_text(&report))
    }
}

/// Records the statement's end once. No value of a row and no literal of the statement is logged.
pub(super) fn log_state_change(domain: &DomainName, report: &StateChangeReport) {
    let totals = report.totals();
    let endings = PartitionEndings::of(report);
    info!(
        domain = domain.as_str(),
        kind = report.target.kind.as_str(),
        node = report.target.identifier.as_str(),
        table = report.table.name(),
        operation = report.operation.as_str(),
        partitions = report.partitions.len(),
        cancelled_partitions = endings.cancelled.values().map(Vec::len).sum::<usize>(),
        failed_partitions = endings.failed.values().map(Vec::len).sum::<usize>(),
        branches_examined = totals.branches_examined,
        branches_changed = totals.branches_changed,
        rows_changed = totals.rows_changed,
        rows_in_flight = totals.rows_in_flight,
        "a statement changed the rows of a state table"
    );
}

/// The report as text. The first line says how the statement ended and what it changed in all. A
/// graph node that runs in partitions adds one line for each, and every failed branch the report
/// names adds one more.
fn answer_text(report: &StateChangeReport) -> String {
    let mut lines = vec![summary_line(report)];
    for change in &report.partitions {
        if let Some(partition) = change.unit.partition_index() {
            lines.push(partition_line(partition, report.operation, change));
        }
    }
    for failed in report.failed_branches.shown() {
        if let Some(line) = failed_branch_line(failed) {
            lines.push(line);
        }
    }
    let not_shown = report.failed_branches.not_shown();
    if not_shown > 0 {
        lines.push(format!(
            "{} not listed",
            counted(not_shown, "more failed branch")
        ));
    }
    lines.join("\n")
}

fn summary_line(report: &StateChangeReport) -> String {
    let mut clauses = Vec::new();
    let endings = PartitionEndings::of(report);
    for (cause, units) in &endings.cancelled {
        clauses.push(ending_clause("cancelled", units, report, cause.describe()));
    }
    for (failure, units) in &endings.failed {
        clauses.push(ending_clause("failed", units, report, failure.describe()));
    }
    let totals = report.totals();
    clauses.push(format!(
        "{} {} of table '{}' of {} '{}' {}",
        past_tense(report.operation),
        counted(totals.rows_changed, "row"),
        report.table.name(),
        report.target.kind.as_str(),
        report.target.identifier.as_str(),
        branches_text(totals)
    ));
    clauses.extend(in_flight_clause(totals));
    clauses.join("; ")
}

/// How many partitions ended for one reason. A graph node that runs as one unit has no partition to
/// count.
fn ending_clause(ending: &str, units: &[Unit], report: &StateChangeReport, reason: &str) -> String {
    let partitioned = units.iter().any(|unit| unit.partition_index().is_some());
    if !partitioned {
        return format!("{ending}: {reason}");
    }
    let partitions = report.partitions.len();
    let noun = if partitions == 1 {
        "partition"
    } else {
        "partitions"
    };
    format!(
        "{ending} in {} of {partitions} {noun}: {reason}",
        units.len()
    )
}

fn partition_line(
    partition: u32,
    operation: StateChangeOperation,
    change: &PartitionStateChange,
) -> String {
    let mut clauses = vec![format!(
        "partition {partition}: {} {} {}",
        past_tense(operation),
        counted(change.counts.rows_changed, "row"),
        branches_text(change.counts)
    )];
    clauses.extend(in_flight_clause(change.counts));
    match change.outcome {
        PartitionChangeOutcome::Applied => {}
        PartitionChangeOutcome::Cancelled(cause) => {
            clauses.push(format!("cancelled: {}", cause.describe()));
        }
        PartitionChangeOutcome::Failed(failure) => {
            clauses.push(format!("failed: {}", failure.describe()));
        }
    }
    clauses.join("; ")
}

fn branches_text(counts: StateChangeCounts) -> String {
    format!(
        "in {} of {}",
        counts.branches_changed,
        counted(counts.branches_examined, "examined branch")
    )
}

fn in_flight_clause(counts: StateChangeCounts) -> Option<String> {
    if counts.rows_in_flight == 0 {
        return None;
    }
    Some(format!(
        "left {} alone, because their messages are in flight",
        counted(counts.rows_in_flight, "row")
    ))
}

/// A branch the change failed on, named by the fingerprint of its key and never by its values. A
/// graph node without branches has none to name: its unit's own ending tells what failed.
fn failed_branch_line(failed: &FailedBranchChange) -> Option<String> {
    let branch = failed.branch?;
    let reason = failed.failure.describe();
    Some(match failed.unit.partition_index() {
        Some(partition) => format!("branch {branch} of partition {partition} failed: {reason}"),
        None => format!("branch {branch} failed: {reason}"),
    })
}

/// What a statement that makes `operation` did to the rows it changed.
pub(super) const fn past_tense(operation: StateChangeOperation) -> &'static str {
    match operation {
        StateChangeOperation::Delete => "deleted",
        StateChangeOperation::Update => "updated",
    }
}

fn counted(count: u64, one: &str) -> String {
    if count == 1 {
        return format!("1 {one}");
    }
    match one.strip_suffix("ch") {
        Some(_) => format!("{count} {one}es"),
        None => format!("{count} {one}s"),
    }
}

/// The partitions that did not apply the change, by why they did not, in unit order.
#[derive(Default)]
struct PartitionEndings {
    cancelled: BTreeMap<StateChangeCancellation, Vec<Unit>>,
    failed: BTreeMap<StateChangeFailure, Vec<Unit>>,
}

impl PartitionEndings {
    fn of(report: &StateChangeReport) -> Self {
        let mut endings = Self::default();
        for partition in &report.partitions {
            match partition.outcome {
                PartitionChangeOutcome::Applied => {}
                PartitionChangeOutcome::Cancelled(cause) => {
                    endings
                        .cancelled
                        .entry(cause)
                        .or_default()
                        .push(partition.unit);
                }
                PartitionChangeOutcome::Failed(failure) => {
                    endings
                        .failed
                        .entry(failure)
                        .or_default()
                        .push(partition.unit);
                }
            }
        }
        endings
    }
}

#[cfg(test)]
#[path = "outcome_tests.rs"]
mod tests;
