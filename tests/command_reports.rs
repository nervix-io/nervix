//! The typed drop and stop reports a command's outcome carries beside its message.
//!
//! Outside the layer order: a harness module.
//! - **Owns.** Reading both reports from the last client outcome, and the lines a scenario lists
//!   their facts as.
//! - **Depends on.** The scenario world and the Rust client's typed outcome.
//! - **Must not know.** How a node collects a report, or the text an answer renders it as.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "observes typed command reports through public sessions"
    )
)]

use std::collections::{BTreeMap, BTreeSet};

use cucumber::{gherkin::Step, then};
use meticulous::OptionExt as _;
use nervix_client_core::{CommandOutcome, OutcomeOrigin};
use nervix_models::{DropReport, NodeRef, NodeStopReport, StopEnding, StopReport, StopRequestId};

use crate::{ScenarioWorld, docstring, expand_placeholders};

fn last_outcome(world: &ScenarioWorld) -> &CommandOutcome {
    world
        .last_client_outcome
        .as_ref()
        .expect("a preceding step read a command's outcome through a client")
}

fn last_drop_report(world: &ScenarioWorld) -> &DropReport {
    let outcome = last_outcome(world);
    outcome.drop_report.as_deref().unwrap_or_else(|| {
        panic!(
            "the last command carried no drop report: {}",
            outcome.message
        )
    })
}

fn last_stop_report(world: &ScenarioWorld) -> &StopReport {
    let outcome = last_outcome(world);
    outcome.stop_report.as_deref().unwrap_or_else(|| {
        panic!(
            "the last command carried no stop report: {}",
            outcome.message
        )
    })
}

fn entity_name(entity: &NodeRef) -> String {
    format!("{} {}", entity.kind.as_str(), entity.identifier.as_str())
}

/// The lines a step lists, without blank ones, in text order.
fn listed(world: &ScenarioWorld, step: &Step) -> Vec<String> {
    let mut lines = expand_placeholders(world, docstring(step))
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_string)
        .collect::<Vec<_>>();
    lines.sort();
    lines
}

/// Compares the typed drop report of the last client outcome with one line per dropped entity,
/// `<kind> <name>: <discarded kind> <count>, ...` or `<kind> <name>: nothing`, and
/// `unreported: <node>, ...` when a node did not report.
#[then("the typed drop report is")]
fn then_typed_drop_report_is(world: &mut ScenarioWorld, #[step] step: &Step) {
    let report = last_drop_report(world);
    let mut lines = Vec::new();
    for (entity, discarded) in &report.entities {
        let mut works = Vec::new();
        for (kind, items) in discarded {
            works.push(format!("{} {items}", kind.as_str()));
        }
        let works = if works.is_empty() {
            "nothing".to_string()
        } else {
            works.join(", ")
        };
        lines.push(format!("{}: {works}", entity_name(entity)));
    }
    if !report.unreported.is_empty() {
        let nodes = report
            .unreported
            .iter()
            .map(|node| node.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        lines.push(format!("unreported: {nodes}"));
    }
    lines.sort();
    assert_eq!(lines, listed(world, step));
}

#[then("the last command carries no drop report")]
fn then_last_command_carries_no_drop_report(world: &mut ScenarioWorld) {
    let outcome = last_outcome(world);
    assert!(
        outcome.drop_report.is_none(),
        "the last command dropped no entity that runs on nodes: {:?}",
        outcome.drop_report
    );
}

#[then("the last command carries no stop report")]
fn then_last_command_carries_no_stop_report(world: &mut ScenarioWorld) {
    let outcome = last_outcome(world);
    assert!(
        outcome.stop_report.is_none(),
        "the last command ended no stop: {:?}",
        outcome.stop_report
    );
}

/// The domain of `report` as `domain: <domain>` and its ending as `completed`,
/// `enforced by this command`, `enforced by another command` or `enforced by licensing`, where this
/// command is the one `outcome` answers.
fn stop_ending_lines(outcome: &CommandOutcome, report: &StopReport) -> Vec<String> {
    let ending = match &report.ending {
        StopEnding::Completed => "completed",
        StopEnding::Enforced {
            by: StopRequestId::Operator(reference),
        } if Some(reference) == outcome.execution_reference.as_ref() => "enforced by this command",
        StopEnding::Enforced {
            by: StopRequestId::Operator(_),
        } => "enforced by another command",
        StopEnding::Enforced {
            by: StopRequestId::Licensing,
        } => "enforced by licensing",
    };
    vec![
        format!("domain: {}", report.domain.as_str()),
        ending.to_string(),
    ]
}

/// The count of every `<kind> <name>: <cut kind>` of `report`, over its nodes. The answer of
/// `outcome` names each cut in its text too.
fn stop_cut_totals(outcome: &CommandOutcome, report: &StopReport) -> BTreeMap<String, u64> {
    let mut cuts = BTreeMap::<String, u64>::new();
    for node_report in report.teardown.nodes.values() {
        let NodeStopReport::Reported { cuts: node_cuts } = node_report else {
            continue;
        };
        for cut in node_cuts {
            let entity = NodeRef::new(cut.entity_kind, cut.entity.clone());
            let text = format!(
                "{} '{}': {} ({})",
                entity.kind.as_str(),
                entity.identifier.as_str(),
                cut.kind.describe(),
                cut.items
            );
            assert!(
                outcome.message.contains(&text),
                "the answer's text has no {text:?}: {}",
                outcome.message
            );
            let cut_kind = format!("{}: {}", entity_name(&entity), cut.kind.as_str());
            let total = cuts.entry(cut_kind).or_default();
            *total = total
                .checked_add(cut.items)
                .assured("one scenario's cuts are fewer than u64::MAX");
        }
    }
    cuts
}

/// Compares the typed stop report of the last client outcome with its domain, its ending and one
/// `<kind> <name>: <cut kind> <count>` line per entity and kind, summed over the nodes.
#[then("the typed stop report is")]
fn then_typed_stop_report_is(world: &mut ScenarioWorld, #[step] step: &Step) {
    let outcome = last_outcome(world);
    let report = last_stop_report(world);
    let mut lines = stop_ending_lines(outcome, report);
    for (cut_kind, items) in stop_cut_totals(outcome, report) {
        lines.push(format!("{cut_kind} {items}"));
    }
    lines.sort();
    assert_eq!(lines, listed(world, step));
}

/// Compares the typed stop report of the last client outcome with its domain, its ending and one
/// `<kind> <name>: <cut kind>` line per entity and kind it cut, however much. An enforcement counts
/// an entity's work once per state of motion, so how much it counts depends on where it caught the
/// work.
#[then("the typed stop report without counts is")]
fn then_typed_stop_report_without_counts_is(world: &mut ScenarioWorld, #[step] step: &Step) {
    let outcome = last_outcome(world);
    let report = last_stop_report(world);
    let mut lines = stop_ending_lines(outcome, report);
    for (cut_kind, items) in stop_cut_totals(outcome, report) {
        assert_ne!(items, 0, "a report lists no empty cut: {cut_kind}");
        lines.push(cut_kind);
    }
    lines.sort();
    assert_eq!(lines, listed(world, step));
}

/// The nodes the typed stop report of the last client outcome lists as reported.
#[then("the typed stop report has a report of every node")]
fn then_typed_stop_report_covers_every_node(world: &mut ScenarioWorld) {
    let report = last_stop_report(world);
    let mut reported = BTreeSet::new();
    for (node, node_report) in &report.teardown.nodes {
        assert!(
            matches!(node_report, NodeStopReport::Reported { .. }),
            "{node} did not report: {report:?}"
        );
        reported.insert(node.as_str().to_string());
    }
    let nodes = world
        .cluster()
        .node_ids()
        .into_iter()
        .collect::<BTreeSet<_>>();
    assert_eq!(reported, nodes);
}

#[then("the last command outcome is recovered from its earlier attempt")]
fn then_last_command_outcome_is_recovered(world: &mut ScenarioWorld) {
    assert_eq!(
        last_outcome(world).origin,
        Some(OutcomeOrigin::Recovered),
        "{:?}",
        last_outcome(world)
    );
}
