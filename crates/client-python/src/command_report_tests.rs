//! Complete drop and stop reports through the Python classes.

use std::fmt::Write as _;

use meticulous::ResultExt as _;
use nervix_arbitrary::{Arbitrary, Domain};
use nervix_client_core::{CommandDisposition, CommandOutcome};
use nervix_client_host as host;
use nervix_models::{DropReport, NodeStopReport, StopEnding, StopReport, StopRequestId};
use pyo3::prelude::*;

/// A completed command that reported nothing.
pub(super) fn completed() -> CommandOutcome {
    CommandOutcome {
        execution_reference: None,
        origin: None,
        disposition: CommandDisposition::Completed {
            already_existed: false,
        },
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
        state_change: None,
        memory_warnings: None,
        cluster_status: None,
        user_inspection: None,
    }
}

fn outcome(drop_report: DropReport, stop_report: StopReport) -> host::Outcome {
    let mut outcome = completed();
    outcome.drop_report = Some(Box::new(drop_report));
    outcome.stop_report = Some(Box::new(stop_report));
    host::Outcome::new(outcome)
}

/// Every fact of both reports as the Python code writes it from the classes' attributes, with the
/// name of each enumeration's member.
fn expected_text(drop_report: &DropReport, stop_report: &StopReport) -> String {
    let mut text = String::new();
    for (entity, discarded) in &drop_report.entities {
        write!(
            text,
            "dropped {} {}",
            entity.kind.keyword_phrase(),
            entity.identifier
        )
        .assured("writing to a String cannot fail");
        for (kind, items) in discarded {
            write!(text, " {}={items}", kind.as_str().to_uppercase())
                .assured("writing to a String cannot fail");
        }
        text.push('\n');
    }
    for node in &drop_report.unreported {
        writeln!(text, "unreported {node}").assured("writing to a String cannot fail");
    }
    let (ending, request) = match &stop_report.ending {
        StopEnding::Completed => ("COMPLETED", "None"),
        StopEnding::Enforced {
            by: StopRequestId::Operator(reference),
        } => ("ENFORCED_BY_OPERATOR", reference.as_str()),
        StopEnding::Enforced {
            by: StopRequestId::Licensing,
        } => ("ENFORCED_BY_LICENSING", "None"),
    };
    writeln!(text, "stopped {} {ending} {request}", stop_report.domain)
        .assured("writing to a String cannot fail");
    for (node, teardown) in &stop_report.teardown.nodes {
        let cuts = match teardown {
            NodeStopReport::Reported { cuts } => cuts,
            NodeStopReport::Unreported => {
                writeln!(text, "node {node} unreported").assured("writing to a String cannot fail");
                continue;
            }
        };
        writeln!(text, "node {node}").assured("writing to a String cannot fail");
        for cut in cuts.list() {
            let reason = match cut.kind.reason() {
                nervix_models::StopCutReason::Enforcement => "ENFORCEMENT",
                nervix_models::StopCutReason::NotSavedYet => "NOT_SAVED_YET",
                nervix_models::StopCutReason::SessionEnded => "SESSION_ENDED",
            };
            writeln!(
                text,
                "cut {} {} {} {reason} {}",
                cut.entity.kind.keyword_phrase(),
                cut.entity.identifier,
                cut.kind.as_str().to_uppercase(),
                cut.items
            )
            .assured("writing to a String cannot fail");
        }
    }
    text
}

fn check(input: &[u8]) {
    let mut arbitrary = Arbitrary::new(input, Domain::Vocabulary);
    let drop_report = arbitrary.drop_report();
    let stop_report = arbitrary.stop_report();
    let expected = expected_text(&drop_report, &stop_report);
    let outcome = outcome(drop_report, stop_report);
    let dropped = outcome
        .drop_report()
        .map(crate::command_reports::DropReport::new);
    let stopped = outcome
        .stop_report()
        .map(crate::command_reports::StopReport::new);
    drop(outcome);
    super::run_with(
        c"
def member(value):
    return str(value).rpartition('.')[2]

lines = []
for entity in dropped.entities:
    assert isinstance(entity, nx.DroppedEntity)
    works = ''.join(f' {member(kind)}={items}' for kind, items in entity.discarded.items())
    lines.append(f'dropped {entity.kind} {entity.name}{works}')
for node in dropped.unreported:
    lines.append(f'unreported {node}')
lines.append(f'stopped {stopped.domain} {member(stopped.ending)} {stopped.enforcing_request}')
for node in stopped.nodes:
    assert isinstance(node, nx.StopNode)
    if node.cuts is None:
        lines.append(f'node {node.node} unreported')
        continue
    lines.append(f'node {node.node}')
    for cut in node.cuts:
        assert isinstance(cut, nx.StopCut)
        lines.append(
            f'cut {cut.entity_kind} {cut.entity} {member(cut.kind)} {member(cut.reason)} {cut.items}'
        )
text = ''.join(line + chr(10) for line in lines)
assert text == expected, f'{text!r} is not {expected!r}'
",
        |py, globals| {
            globals.set_item("dropped", dropped.map(|report| Bound::new(py, report)).transpose()?)?;
            globals.set_item("stopped", stopped.map(|report| Bound::new(py, report)).transpose()?)?;
            globals.set_item("expected", expected)
        },
    );
}

#[test]
fn bolero_command_reports_reach_python_complete() {
    bolero::check!()
        .with_iterations(128)
        .with_max_len(512)
        .for_each(|input: &[u8]| check(input));
}
