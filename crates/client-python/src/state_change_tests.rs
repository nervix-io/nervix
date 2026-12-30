//! Complete state change reports through the Python classes.

use std::fmt::Write as _;

use meticulous::ResultExt as _;
use nervix_arbitrary::{Arbitrary, Domain};
use nervix_client_core::{CommandDisposition, CommandOutcome};
use nervix_client_host as host;
use nervix_models::{PartitionChangeOutcome, StateChangeReport, Unit};
use pyo3::prelude::*;

fn outcome(report: StateChangeReport) -> host::Outcome {
    host::Outcome::new(CommandOutcome {
        execution_reference: None,
        origin: None,
        disposition: CommandDisposition::Failed,
        message: String::new(),
        diagnostics: Vec::new(),
        statements: Vec::new(),
        transaction: None,
        transaction_admission: None,
        inspection: None,
        state: None,
        entity_labels: None,
        node_inspection: None,
        resource: None,
        subscription: None,
        resource_upload: None,
        backup: None,
        restore: None,
        drop_report: None,
        stop_report: None,
        state_change: Some(Box::new(report)),
        memory_warnings: None,
        domain_memory: None,
        cluster_status: None,
        sync_report: None,
        user_inspection: None,
    })
}

/// A partition's number as Python writes it.
fn partition(unit: Unit) -> String {
    match unit.partition_index() {
        Some(partition) => partition.to_string(),
        None => "None".to_string(),
    }
}

/// Every fact of a report as the Python code writes it from the classes' attributes, with the name
/// of each enumeration's member.
fn expected_text(report: &StateChangeReport) -> String {
    let mut text = format!(
        "{} {} {} {}\n",
        report.operation.keyword(),
        report.target.kind.keyword_phrase(),
        report.target.identifier,
        report.table.name()
    );
    for change in &report.partitions {
        let ending = match change.outcome {
            PartitionChangeOutcome::Applied => "APPLIED None None".to_string(),
            PartitionChangeOutcome::Cancelled(cause) => {
                format!("CANCELLED {} None", cause.as_str().to_uppercase())
            }
            PartitionChangeOutcome::Failed(failure) => {
                format!("FAILED None {}", failure.as_str().to_uppercase())
            }
        };
        writeln!(
            text,
            "partition {} {} {} {} {} {ending}",
            partition(change.unit),
            change.counts.branches_examined,
            change.counts.branches_changed,
            change.counts.rows_changed,
            change.counts.rows_in_flight
        )
        .assured("writing to a String cannot fail");
    }
    for failed in report.failed_branches.shown() {
        let branch = match failed.branch {
            Some(branch) => branch.to_string(),
            None => "None".to_string(),
        };
        writeln!(
            text,
            "failed {} {branch} {}",
            partition(failed.unit),
            failed.failure.as_str().to_uppercase()
        )
        .assured("writing to a String cannot fail");
    }
    writeln!(text, "not shown {}", report.failed_branches.not_shown())
        .assured("writing to a String cannot fail");
    text
}

#[test]
fn bolero_state_change_reports_reach_python_complete() {
    bolero::check!()
        .with_iterations(128)
        .with_max_len(512)
        .for_each(|input: &[u8]| {
            let report = Arbitrary::new(input, Domain::Vocabulary).state_change_report();
            let expected = expected_text(&report);
            let outcome = outcome(report);
            let changed = outcome
                .state_change()
                .map(crate::state_change::StateChangeReport::new);
            drop(outcome);
            super::run_with(
                c"
def member(value):
    return 'None' if value is None else str(value).rpartition('.')[2]

assert isinstance(changed, nx.StateChangeReport)
lines = [f'{member(changed.operation)} {changed.entity_kind} {changed.entity} {changed.table}']
for change in changed.partitions:
    assert isinstance(change, nx.PartitionStateChange)
    lines.append(
        f'partition {change.partition} {change.branches_examined} {change.branches_changed}'
        f' {change.rows_changed} {change.rows_in_flight}'
        f' {member(change.outcome)} {member(change.cancellation)} {member(change.failure)}'
    )
for failed in changed.failed_branches:
    assert isinstance(failed, nx.FailedBranchChange)
    branch = None if failed.branch is None else failed.branch.hex()
    lines.append(f'failed {failed.partition} {branch} {member(failed.failure)}')
lines.append(f'not shown {changed.failed_branches_not_shown}')
text = ''.join(line + chr(10) for line in lines)
assert text == expected, f'{text!r} is not {expected!r}'
",
                |py, globals| {
                    globals.set_item(
                        "changed",
                        changed.map(|report| Bound::new(py, report)).transpose()?,
                    )?;
                    globals.set_item("expected", expected)
                },
            );
        });
}
