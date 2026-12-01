//! How a stop's answer, and a stopping or stopped domain's description, present the stop.
//!
//! Layer: control plane.
//! - **Owns.** The text that says how a stop ended, which request enforced it, what its teardown
//!   cut per node and entity, and what a stopping domain waits for. The answer of an ended stop is
//!   read from the report the statement returns beside it.
//! - **Depends on.** The stop report, the committed stop records and the owner's waits.
//! - **Must not know.** How the stop drained, or the session protocol's encoding.

use nervix_consensus::StopRequestWithdrawal;
use nervix_interconnect::domain_stop::StopWaitEntry;
use nervix_models::{
    CommandExecutionReference, DomainName, DomainStopCause, DomainStopReport, DomainStopping,
    NodeRef, NodeStopReport, StopCutReason, StopCuts, StopEnding, StopReport, StopRequestId,
    WaitLimit,
};

use super::{NodeStopWaits, StopWaits};

fn entity_text(entity: &NodeRef) -> String {
    format!("{} '{}'", entity.kind.as_str(), entity.identifier.as_str())
}

/// The cuts of one node the teardown made for `reason`, entity by entity: each entity once, with
/// every kind it lost and how much of it.
fn node_cuts_text(cuts: &StopCuts, reason: StopCutReason) -> Option<String> {
    let mut entities = Vec::new();
    for (entity, kinds) in cuts.entities() {
        let mut counts = Vec::new();
        for (kind, items) in kinds {
            if kind.reason() == reason {
                counts.push(format!("{} ({items})", kind.describe()));
            }
        }
        if !counts.is_empty() {
            entities.push(format!("{}: {}", entity_text(entity), counts.join(", ")));
        }
    }
    (!entities.is_empty()).then(|| entities.join(", "))
}

fn wait_text(entry: &StopWaitEntry) -> String {
    match &entry.entity {
        Some(entity) => format!(
            "{}: {} ({})",
            entity_text(entity),
            entry.kind.describe(),
            entry.items
        ),
        None => format!("{} ({})", entry.kind.describe(), entry.items),
    }
}

/// The cuts of every reporting node that the teardown made for `reason`, node by node:
/// `node: entity, entity; node: entity`.
fn report_text(report: &DomainStopReport, reason: StopCutReason) -> Option<String> {
    let mut nodes = Vec::new();
    for (node, node_report) in &report.nodes {
        let NodeStopReport::Reported { cuts } = node_report else {
            continue;
        };
        if let Some(entities) = node_cuts_text(cuts, reason) {
            nodes.push(format!("{node}: {entities}"));
        }
    }
    (!nodes.is_empty()).then(|| nodes.join("; "))
}

fn unreported_text(report: &DomainStopReport) -> Option<String> {
    let unreported = report
        .nodes
        .iter()
        .filter(|(_, node_report)| matches!(node_report, NodeStopReport::Unreported))
        .map(|(node, _)| node.to_string())
        .collect::<Vec<_>>();
    (!unreported.is_empty()).then(|| unreported.join(", "))
}

/// What the teardown of a stop that ended as `ending` cut, as one clause per reason.
fn cut_clauses(ending: &StopEnding, report: Option<&DomainStopReport>) -> Vec<String> {
    let Some(report) = report else {
        return vec!["what its teardown cut is not reported yet".to_string()];
    };
    let mut clauses = Vec::new();
    if let Some(moving) = report_text(report, StopCutReason::Enforcement) {
        // A completed stop waited for all motion, so nobody enforced what it found moving: that
        // moved again after its drain had rested.
        let cut = match ending {
            StopEnding::Enforced { .. } => "cut by enforcement",
            StopEnding::Completed => "cut while still in motion",
        };
        clauses.push(format!("{cut}: {moving}"));
    }
    if let Some(held) = report_text(report, StopCutReason::NotSavedYet) {
        clauses.push(format!("cut because it cannot be saved yet: {held}"));
    }
    if let Some(retained) = report_text(report, StopCutReason::SessionEnded) {
        clauses.push(format!("discarded with the ingestor session: {retained}"));
    }
    if let Some(unreported) = unreported_text(report) {
        clauses.push(format!("not reported by {unreported}"));
    }
    clauses
}

fn requester_text(id: &StopRequestId, own: Option<&StopRequestId>) -> String {
    match (id, own) {
        (StopRequestId::Licensing, _) => "the licensing stop".to_string(),
        (id, Some(own)) if id == own => format!("this request '{id}'"),
        (id, _) => format!("request '{id}'"),
    }
}

/// How the stop ended and what its teardown cut, as the answer of request `own` and the
/// description of the stopped domain put it. The cuts are absent until every node reported them.
pub(in crate::application) fn ending_text(
    ending: &StopEnding,
    teardown: Option<&DomainStopReport>,
    own: Option<&StopRequestId>,
) -> String {
    let how = match ending {
        StopEnding::Completed => "every message in motion finished".to_string(),
        StopEnding::Enforced { by } => format!(
            "{} enforced the stop and ended its tasks at once",
            requester_text(by, own)
        ),
    };
    let mut clauses = vec![how];
    clauses.extend(cut_clauses(ending, teardown));
    clauses.join("; ")
}

/// The answer of request `own`, whose stop ended as `report` tells.
pub(in crate::application) fn stopped_answer(
    report: &StopReport,
    own: Option<&StopRequestId>,
) -> String {
    format!(
        "stopped domain '{}': {}",
        report.domain.as_str(),
        ending_text(&report.ending, Some(&report.teardown), own)
    )
}

/// What the stop waits for, in motion, node by node.
pub(in crate::application) fn waits_text(waits: &StopWaits) -> String {
    let mut nodes = Vec::new();
    for (node, node_waits) in &waits.nodes {
        match node_waits {
            NodeStopWaits::Observed(entries) => {
                let moving = entries
                    .iter()
                    .filter(|entry| entry.kind.in_motion())
                    .map(wait_text)
                    .collect::<Vec<_>>();
                if !moving.is_empty() {
                    nodes.push(format!("{node}: {}", moving.join(", ")));
                }
            }
            NodeStopWaits::Unanswered => nodes.push(format!("{node}: no answer")),
        }
    }
    if nodes.is_empty() {
        return "the round that confirms nothing is still moving".to_string();
    }
    nodes.join("; ")
}

/// The held work the stop will cut, node by node, if any.
pub(in crate::application) fn held_text(waits: &StopWaits) -> Option<String> {
    let mut nodes = Vec::new();
    for (node, node_waits) in &waits.nodes {
        let NodeStopWaits::Observed(entries) = node_waits else {
            continue;
        };
        let held = entries
            .iter()
            .filter(|entry| !entry.kind.in_motion())
            .map(wait_text)
            .collect::<Vec<_>>();
        if !held.is_empty() {
            nodes.push(format!("{node}: {}", held.join(", ")));
        }
    }
    (!nodes.is_empty()).then(|| nodes.join("; "))
}

/// The answer of a request that `withdrawal` withdrew.
pub(in crate::application) fn cancelled_answer(
    domain: &DomainName,
    withdrawal: &StopRequestWithdrawal,
    limit: Option<WaitLimit>,
    waits: Option<&StopWaits>,
) -> String {
    let how = match (withdrawal, limit) {
        (StopRequestWithdrawal::Command(command), _) => {
            format!("by the CANCEL requested as '{command}'")
        }
        (StopRequestWithdrawal::Clause, Some(limit)) => {
            format!("after {}", humantime::format_duration(limit.after()))
        }
        (StopRequestWithdrawal::Clause, None) => "by its clause".to_string(),
    };
    let waiting = match waits {
        Some(waits) => waits_text(waits),
        None => "the work in motion".to_string(),
    };
    format!(
        "the stop of domain '{}' was cancelled {how}: the request was withdrawn while the stop \
         was waiting for {waiting}",
        domain.as_str(),
    )
}

/// The answer of the `CANCEL` that withdrew `request`, whose stop goes on for `remaining`.
pub(in crate::application) fn cancel_answer(
    domain: &DomainName,
    request: &CommandExecutionReference,
    remaining: &[StopRequestId],
) -> String {
    if remaining.is_empty() {
        return format!(
            "cancelled STOP '{request}': the stop of domain '{}' is called off and the domain \
             runs on",
            domain.as_str()
        );
    }
    let mut others = Vec::with_capacity(remaining.len());
    for other in remaining {
        others.push(requester_text(other, None));
    }
    format!(
        "cancelled STOP '{request}': domain '{}' keeps stopping for {}",
        domain.as_str(),
        others.join(", ")
    )
}

/// The answer of the `ENFORCE` that ended the stop that held `request`.
pub(in crate::application) fn enforce_answer(
    report: &StopReport,
    request: &CommandExecutionReference,
) -> String {
    format!(
        "enforced STOP '{request}': {}",
        stopped_answer(report, None)
    )
}

/// A stopping domain's requests, as its description lists them.
pub(in crate::application) fn requests_text(stopping: &DomainStopping) -> String {
    let mut requests = Vec::new();
    if let Some(reason) = stopping.licensing {
        requests.push(format!("licensing ({reason})"));
    }
    for (reference, request) in &stopping.operators {
        let clause = match request.limit {
            Some(limit) => format!(" {limit}"),
            None => String::new(),
        };
        requests.push(format!(
            "'{}'{clause} since {}",
            reference.as_str(),
            request.requested_at.as_datetime().to_rfc3339()
        ));
    }
    requests.join(", ")
}

/// Why the domain stops or stopped, as its description names it.
pub(in crate::application) fn cause_text(cause: DomainStopCause) -> Option<String> {
    match cause {
        DomainStopCause::Operator => None,
        DomainStopCause::Licensing(reason) => Some(format!("stopped by licensing: {reason}")),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use meticulous::ResultExt as _;
    use nervix_models::{
        ClusterNodeName, CommandExecutionReference, ModelKind, ModelName, NodeRef, StopCutKind,
    };

    use super::*;

    fn entity(kind: ModelKind, name: &str) -> NodeRef {
        NodeRef::new(
            kind,
            ModelName::parse(name).verified("the test entity names are valid literals"),
        )
    }

    fn node(name: &str) -> ClusterNodeName {
        ClusterNodeName::parse(name).verified("the test node names are valid literals")
    }

    fn report(nodes: impl IntoIterator<Item = (&'static str, StopCuts)>) -> DomainStopReport {
        DomainStopReport {
            nodes: BTreeMap::from_iter(
                nodes
                    .into_iter()
                    .map(|(name, cuts)| (node(name), NodeStopReport::Reported { cuts })),
            ),
        }
    }

    fn enforced() -> StopEnding {
        StopEnding::Enforced {
            by: StopRequestId::Operator(
                CommandExecutionReference::parse("enforcing-stop")
                    .verified("the test reference is a valid literal"),
            ),
        }
    }

    #[test]
    fn an_entity_is_listed_once_with_every_state_it_was_cut_in() {
        let published = entity(ModelKind::Emitter, "published");
        let outgoing = entity(ModelKind::Relay, "outgoing");
        let mut cuts = StopCuts::default();
        // Added out of order, as a node's view is read.
        cuts.add(outgoing, StopCutKind::RelayBatchesInMotion, 2);
        cuts.add(published.clone(), StopCutKind::PublishOnTheWire, 1);
        cuts.add(published.clone(), StopCutKind::NodeWorkInMotion, 1);
        cuts.add(published, StopCutKind::EmitterRecordsInMotion, 5);
        assert_eq!(
            cut_clauses(&enforced(), Some(&report([("node-1", cuts)]))),
            [
                "cut by enforcement: node-1: emitter 'published': steps and batches in hand (1), \
                 records still to publish (5), publishes on the wire (1), relay 'outgoing': \
                 batches being delivered (2)"
            ]
        );
    }

    #[test]
    fn each_reason_has_a_clause_and_each_node_its_own_list() {
        let published = entity(ModelKind::Emitter, "published");
        let ordered = entity(ModelKind::Reorderer, "ordered");
        let paused = entity(ModelKind::Ingestor, "paused");
        let outgoing = entity(ModelKind::Relay, "outgoing");
        let mut first = StopCuts::default();
        first.add(published, StopCutKind::PublishOnTheWire, 1);
        first.add(ordered, StopCutKind::ReordererRows, 4);
        let mut second = StopCuts::default();
        second.add(outgoing, StopCutKind::RelayAdmitting, 1);
        second.add(paused, StopCutKind::IngestorPauseBuffer, 2);
        let report = report([("node-1", first), ("node-2", second)]);
        assert_eq!(
            cut_clauses(&enforced(), Some(&report)),
            [
                "cut by enforcement: node-1: emitter 'published': publishes on the wire (1); \
                 node-2: relay 'outgoing': a relay admitting a batch (1)",
                "cut because it cannot be saved yet: node-1: reorderer 'ordered': rows a \
                 reorderer holds (4)",
                "discarded with the ingestor session: node-2: ingestor 'paused': payloads an \
                 ingestor's pause buffer retained (2)",
            ]
        );
    }

    #[test]
    fn a_clause_of_work_in_motion_says_whether_an_enforcement_cut_it() {
        let mut cuts = StopCuts::default();
        cuts.add(
            entity(ModelKind::Emitter, "published"),
            StopCutKind::PublishOnTheWire,
            1,
        );
        let report = report([("node-1", cuts)]);
        assert_eq!(
            ending_text(&enforced(), Some(&report), None),
            "request 'enforcing-stop' enforced the stop and ended its tasks at once; cut by \
             enforcement: node-1: emitter 'published': publishes on the wire (1)"
        );
        // Nobody enforced a completed stop: its drain rested, and a retry published after that.
        assert_eq!(
            ending_text(&StopEnding::Completed, Some(&report), None),
            "every message in motion finished; cut while still in motion: node-1: emitter \
             'published': publishes on the wire (1)"
        );
    }
}
