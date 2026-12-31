//! The typed drop, stop and sync reports a command's outcome carries beside its message.
//!
//! Outside the layer order: a harness module.
//! - **Owns.** Reading each report from the last client outcome, and the lines a scenario lists its
//!   facts as.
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
use nervix_models::{
    DropReport, NodeRef, NodeStopReport, PartitionSync, PartitionSyncOutcome, StopCutReason,
    StopEnding, StopReport, StopRequestId, SyncCancellation, SyncEnding, SyncReport,
};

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

fn last_sync_report(world: &ScenarioWorld) -> &SyncReport {
    let outcome = last_outcome(world);
    outcome.sync_report.as_deref().unwrap_or_else(|| {
        panic!(
            "the last command carried no sync report: {}",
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
/// `outcome` names each entity once, with every kind it lost, in its text too.
fn stop_cut_totals(outcome: &CommandOutcome, report: &StopReport) -> BTreeMap<String, u64> {
    let mut cuts = BTreeMap::<String, u64>::new();
    for node_report in report.teardown.nodes.values() {
        let NodeStopReport::Reported { cuts: node_cuts } = node_report else {
            continue;
        };
        for (entity, kinds) in node_cuts.entities() {
            for reason in [
                StopCutReason::Enforcement,
                StopCutReason::NotSavedYet,
                StopCutReason::SessionEnded,
            ] {
                let mut counts = Vec::new();
                for (kind, items) in kinds {
                    if kind.reason() == reason {
                        counts.push(format!("{} ({items})", kind.describe()));
                    }
                }
                if counts.is_empty() {
                    continue;
                }
                let text = format!(
                    "{} '{}': {}",
                    entity.kind.as_str(),
                    entity.identifier.as_str(),
                    counts.join(", ")
                );
                assert!(
                    outcome.message.contains(&text),
                    "the answer's text has no {text:?}: {}",
                    outcome.message
                );
            }
            for (kind, items) in kinds {
                let cut_kind = format!("{}: {}", entity_name(entity), kind.as_str());
                let total = cuts.entry(cut_kind).or_default();
                *total = total
                    .checked_add(*items)
                    .assured("one scenario's cuts are fewer than u64::MAX");
            }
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

/// How `ending` reads in a scenario: `reached`, `failed`, or `cancelled` with why.
fn sync_ending_line(ending: SyncEnding) -> String {
    let ending = match ending {
        SyncEnding::Reached => "reached".to_string(),
        SyncEnding::Failed => "failed".to_string(),
        SyncEnding::Cancelled(SyncCancellation::Requested) => "cancelled on request".to_string(),
        SyncEnding::Cancelled(SyncCancellation::Limit { after }) => {
            format!("cancelled after {}", humantime::format_duration(after))
        }
        SyncEnding::Cancelled(SyncCancellation::DomainStopped) => {
            "cancelled by the stop of the domain".to_string()
        }
        SyncEnding::Cancelled(SyncCancellation::LeadershipLost) => {
            "cancelled by the loss of the leadership".to_string()
        }
    };
    format!("ending: {ending}")
}

/// How one partition ended, without the server that ran it. How many replicas had a copy is up to
/// their speed, so the text names only how many were asked for.
fn partition_sync_text(partition: &PartitionSync) -> String {
    let PartitionSync {
        confirmed,
        asked,
        outcome,
    } = partition;
    match outcome {
        PartitionSyncOutcome::Reached => {
            assert!(
                confirmed >= asked,
                "a partition reached the level with {confirmed} of {asked} replicas"
            );
            format!("reached, {asked} asked")
        }
        PartitionSyncOutcome::Cancelled { waiting_for } => {
            assert!(
                *asked == 0 || confirmed < asked,
                "a partition was cancelled with {confirmed} of {asked} replicas"
            );
            format!("cancelled, {asked} asked, waiting for {waiting_for}")
        }
        PartitionSyncOutcome::Failed { reason } => format!("failed, {reason}"),
    }
}

/// One line for every unit of `report` and way it ended, with the number of servers that ran it
/// when several did, as a graph node that listens on every server has.
fn sync_partition_lines(outcome: &CommandOutcome, report: &SyncReport) -> Vec<String> {
    let mut servers = BTreeMap::<String, u64>::new();
    for (partition, sync) in &report.partitions {
        let node = &partition.unit.node;
        let text = format!("{} '{}'", node.kind.as_str(), node.identifier.as_str());
        assert!(
            outcome.message.contains(&text),
            "the answer's text has no {text}: {}",
            outcome.message
        );
        let ran = match &partition.owner {
            Some(_) => "",
            None => " without a server",
        };
        let line = format!(
            "{}{}{ran}: {}",
            entity_name(node),
            partition.unit.unit.label_suffix(),
            partition_sync_text(sync)
        );
        let count = servers.entry(line).or_default();
        *count = count
            .checked_add(1)
            .assured("one scenario's cluster has far fewer than u64::MAX servers");
    }
    let mut lines = Vec::new();
    for (line, count) in servers {
        lines.push(match count {
            1 => line,
            several => format!("{line}, on {several} servers"),
        });
    }
    lines
}

/// Compares the typed sync report of the last client outcome with these lines, in any order:
///
/// - `domain: <domain>`, `level: <level>` and `ending: <how it ended>`;
/// - for every partition `<kind> <name>[ partition <n>| instance <n>]: <how it ended>`, with
///   `, on <n> servers` for a graph node that several servers run;
/// - for every graph node with a state no save covers `not saved: <kind> <name>: <state>, ...`.
#[then("the typed sync report is")]
fn then_typed_sync_report_is(world: &mut ScenarioWorld, #[step] step: &Step) {
    let outcome = last_outcome(world);
    let report = last_sync_report(world);
    assert_eq!(
        outcome.succeeded(),
        report.ending.is_reached(),
        "a SYNC succeeds exactly when every partition reached its level: {}",
        outcome.message
    );
    let mut lines = vec![
        format!("domain: {}", report.domain.as_str()),
        format!("level: {}", report.level),
        sync_ending_line(report.ending),
    ];
    lines.extend(sync_partition_lines(outcome, report));
    for (node, states) in &report.unsaved {
        let states = states.iter().map(AsRef::as_ref).collect::<Vec<&str>>();
        lines.push(format!(
            "not saved: {}: {}",
            entity_name(node),
            states.join(", ")
        ));
    }
    lines.sort();
    assert_eq!(lines, listed(world, step));
}

/// Checks only how the sync ended, for a scenario in which what each partition waited for depends
/// on how far the event that ended it had come.
#[then(expr = "the typed sync report says the sync was {string}")]
fn then_typed_sync_report_says(world: &mut ScenarioWorld, ending: String) {
    let report = last_sync_report(world);
    assert_eq!(sync_ending_line(report.ending), format!("ending: {ending}"));
}

/// Checks that the typed sync report has the entity once, on the server that ran it last.
#[then(expr = "the typed sync report has {word} {string} once, on node {string}")]
fn then_typed_sync_report_has_entity_once_on_node(
    world: &mut ScenarioWorld,
    kind: String,
    name: String,
    node: String,
) {
    let name = expand_placeholders(world, &name);
    let node = expand_placeholders(world, &node);
    let mut owners = Vec::new();
    for partition in last_sync_report(world).partitions.keys() {
        let entity = &partition.unit.node;
        if entity.kind.as_str() == kind && entity.identifier.as_str() == name {
            owners.push(partition.owner.as_ref().map(|owner| owner.as_str()));
        }
    }
    assert_eq!(owners, vec![Some(node.as_str())]);
}

#[then("the last command carries no sync report")]
fn then_last_command_carries_no_sync_report(world: &mut ScenarioWorld) {
    let outcome = last_outcome(world);
    assert!(
        outcome.sync_report.is_none(),
        "the last command synced no domain: {:?}",
        outcome.sync_report
    );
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
