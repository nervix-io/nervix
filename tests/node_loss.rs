//! Public observations of the verdict that one run of a node is lost.
//!
//! Outside the layer order: a harness module.
//! - **Owns.** Reading through `SHOW NODES` which runs a node reports lost and which nodes it
//!   reports live, waiting for a verdict to appear, to hold and to end, and counting through a
//!   node's metrics the verdict changes its loss judge proposed and the health probes it completed
//!   meanwhile.
//! - **Depends on.** The scenario world, the cluster harness, the public session interface and the
//!   node's metrics endpoint.
//! - **Must not know.** Consensus stores, what a probe found, or gossip.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "observes recorded node loss verdicts through public sessions"
    )
)]

use std::{collections::BTreeMap, time::Duration};

use cucumber::then;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{Timestamp, parse_duration_text};

use crate::{
    ScenarioWorld, cluster_description_block,
    common::{
        phase_deadline::PhaseDeadline, status_request::STATUS_REQUEST_TIMEOUT,
        unit_placement::ScheduledPlacement,
    },
    expand_placeholders, run_plexus_commands_on_node,
};

/// How often a wait on a verdict reads it again.
const POLL_INTERVAL: Duration = Duration::from_millis(250);

/// The verdict changes a node's loss judge proposed, by ruling and by how consensus answered them.
const NODE_LOSS_PROPOSALS: &str = "nervix_control_plane_node_loss_proposals_total";

/// The typed requests a node completed; its health probes are the `liveness` ones.
const INTERCONNECT_REQUESTS: &str = "nervix_interconnect_requests_total";

/// How long a node may take for each round of its health probes a step waits for, on a loaded host.
const PROBE_ROUND_BOUND: Duration = Duration::from_secs(10);

/// The verdict one node reports about another: the run it judges, when the leader recorded it and
/// the leader term that recorded it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ReportedLoss {
    incarnation: u64,
    since: String,
    term: u64,
}

/// What one node's `SHOW NODES` says about another node.
#[derive(Debug)]
struct ReportedNode {
    live: bool,
    /// The verdict recorded about the node's run, absent while the node is not lost.
    loss: Option<ReportedLoss>,
}

impl ReportedNode {
    fn of_row(row: &serde_json::Value) -> Self {
        let live = row
            .pointer("/live")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or_else(|| panic!("every listed node says whether it is live: {row}"));
        let lost = row
            .pointer("/lost")
            .unwrap_or_else(|| panic!("every listed node says whether it is lost: {row}"));
        Self {
            live,
            loss: ReportedLoss::of_json(lost),
        }
    }
}

impl ReportedLoss {
    fn of_json(lost: &serde_json::Value) -> Option<Self> {
        if lost.is_null() {
            return None;
        }
        let incarnation = lost
            .pointer("/incarnation")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or_else(|| panic!("a reported loss names its run: {lost}"));
        let since = lost
            .pointer("/since")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_else(|| panic!("a reported loss says since when: {lost}"))
            .to_string();
        let term = lost
            .pointer("/term")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or_else(|| panic!("a reported loss names its leader term: {lost}"));
        Some(Self {
            incarnation,
            since,
            term,
        })
    }

    /// When the leader recorded the verdict.
    fn recorded_at(&self) -> Timestamp {
        self.since
            .parse()
            .unwrap_or_else(|error| panic!("'{}' is no RFC 3339 time: {error}", self.since))
    }
}

impl ScenarioWorld {
    /// What `reader` reports about every node, from its own answer and no other node's.
    async fn reported_nodes(&self, reader: &str) -> Result<BTreeMap<String, ReportedNode>, String> {
        let mut session = self
            .cluster()
            .open_session(reader, "")
            .await
            .map_err(|error| format!("'{reader}' opened no session: {error:#}"))?;
        let result = session
            .run_command_result("SHOW NODES FORMAT JSON;")
            .await
            .map_err(|error| format!("'{reader}' answered no outcome: {error:#}"))?;
        let outcome = nervix_client_core::CommandOutcome::from(result);
        if !outcome.succeeded() {
            return Err(format!(
                "'{reader}' refused the inspection: {}",
                outcome.message
            ));
        }
        let document: serde_json::Value = serde_json::from_str(&outcome.message)
            .unwrap_or_else(|error| panic!("SHOW NODES answered no JSON document: {error}"));
        let rows = document
            .pointer("/nodes")
            .and_then(serde_json::Value::as_array)
            .unwrap_or_else(|| panic!("SHOW NODES lists its nodes: {document}"));
        let mut nodes = BTreeMap::new();
        for row in rows {
            let name = row
                .pointer("/name")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_else(|| panic!("every listed node is named: {row}"));
            nodes.insert(name.to_string(), ReportedNode::of_row(row));
        }
        Ok(nodes)
    }

    /// What `reader` reports about `node`, which it must list.
    async fn reported_node(&self, reader: &str, node: &str) -> Result<ReportedNode, String> {
        let mut nodes = self.reported_nodes(reader).await?;
        Ok(nodes
            .remove(node)
            .unwrap_or_else(|| panic!("'{reader}' does not list node '{node}'")))
    }

    /// The verdict about `node` a step of this scenario saw first.
    fn saved_loss(&self, node: &str) -> &ReportedLoss {
        self.reported_losses
            .get(node)
            .verified("a step reported the node lost before its verdict is compared")
    }

    /// Asserts that every placement the scenario saved is on its saved owner, as `reader` shows it.
    async fn assert_saved_placements(&mut self, reader: &str) {
        assert!(
            !self.saved_healthy_placements.is_empty(),
            "placements must be saved before observing their owners"
        );
        let status = self
            .cluster()
            .status_text(reader, PhaseDeadline::after(STATUS_REQUEST_TIMEOUT))
            .await
            .unwrap_or_else(|error| panic!("cluster status on '{reader}' failed: {error:#}"));
        for placement in &self.saved_healthy_placements {
            let current = ScheduledPlacement::from_status(
                &status,
                &self.domain,
                &placement.kind,
                &placement.name,
            );
            assert_eq!(
                current.and_then(|current| current.owner),
                Some(placement.owner.as_str()),
                "'{reader}' moved saved work off its owner: {status}"
            );
        }
        self.last_command_output = Some(status);
    }

    /// The verdict changes the loss judge of `node` proposed so far, those consensus answered with
    /// `outcome` or, without one, every one.
    async fn node_loss_proposals(&self, node: &str, outcome: Option<&str>) -> f64 {
        let labels = match outcome {
            Some(outcome) => vec![format!("outcome=\"{outcome}\"")],
            None => Vec::new(),
        };
        self.cluster()
            .sum_observability_metric(node, NODE_LOSS_PROPOSALS, &labels)
            .await
            .unwrap_or_else(|error| {
                panic!("'{node}' did not expose the proposals of its loss judge: {error}")
            })
    }

    /// The health probes `node` completed so far, answered or failed.
    async fn completed_health_probes(&self, node: &str) -> f64 {
        self.cluster()
            .sum_observability_metric(
                node,
                INTERCONNECT_REQUESTS,
                &[String::from("operation=\"liveness\"")],
            )
            .await
            .unwrap_or_else(|error| panic!("'{node}' did not expose its health probes: {error}"))
    }

    /// Reads the loss of `node` on `reader` until `accepts` holds for it.
    async fn wait_for_loss(
        &self,
        reader: &str,
        node: &str,
        duration: &str,
        accepts: impl Fn(Option<&ReportedLoss>) -> bool,
    ) -> Option<ReportedLoss> {
        let observation = PhaseDeadline::after(
            parse_duration_text(duration).assured("the scenario duration is valid"),
        );
        loop {
            nervix_primitives::task::consume_budget().await;
            let answer = self.reported_node(reader, node).await;
            if let Ok(reported) = &answer
                && accepts(reported.loss.as_ref())
            {
                return reported.loss.clone();
            }
            assert!(
                !observation.has_passed(),
                "'{reader}' did not report the expected loss of '{node}' within {duration}. last \
                 answer: {answer:?}"
            );
            observation.pause(POLL_INTERVAL).await;
        }
    }
}

#[then(expr = "within {string} node {string} reports node {string} lost")]
async fn node_reports_node_lost(
    world: &mut ScenarioWorld,
    duration: String,
    reader: String,
    node: String,
) {
    let reader = expand_placeholders(world, &reader);
    let node = expand_placeholders(world, &node);
    let loss = world
        .wait_for_loss(&reader, &node, &duration, |loss| loss.is_some())
        .await
        .verified("the wait accepts only a reported loss");
    world.reported_losses.insert(node, loss);
}

/// The verdict was recorded only after the whole failure that justified it: no sooner than
/// `minimum` after the scenario made the node's health probes fail.
#[then(
    expr = "node {string} was recorded lost no sooner than {string} after its health probes failed"
)]
async fn node_was_recorded_lost_no_sooner_than(
    world: &mut ScenarioWorld,
    node: String,
    minimum: String,
) {
    let node = expand_placeholders(world, &node);
    let minimum = parse_duration_text(&minimum).assured("the scenario duration is valid");
    let failed_at = world
        .health_fault_started_at
        .verified("the health fault starts before the loss is timed");
    let recorded_ago = Timestamp::now()
        .into_datetime()
        .signed_duration_since(world.saved_loss(&node).recorded_at().into_datetime())
        .to_std()
        .assured("a verdict is recorded before it is read");
    let failed_ago = failed_at.elapsed();
    let judged_after = failed_ago
        .checked_sub(recorded_ago)
        .assured("a verdict is recorded after the failure it judges");
    assert!(
        judged_after >= minimum,
        "'{node}' was recorded lost {judged_after:?} after its health probes failed"
    );
}

/// The count never passes `expected` on the way: a judge that proposed once more than the step
/// allows fails it as soon as the count shows it.
#[then(expr = "within {string} node {string} counts {int} {word} node loss proposal(s)")]
async fn node_counts_node_loss_proposals(
    world: &mut ScenarioWorld,
    duration: String,
    node: String,
    expected: u32,
    outcome: String,
) {
    let node = expand_placeholders(world, &node);
    let expected = f64::from(expected);
    let observation = PhaseDeadline::after(
        parse_duration_text(&duration).assured("the scenario duration is valid"),
    );
    loop {
        nervix_primitives::task::consume_budget().await;
        let counted = world.node_loss_proposals(&node, Some(&outcome)).await;
        assert!(
            counted <= expected,
            "'{node}' counted {counted} {outcome} node loss proposals, more than {expected}"
        );
        if counted >= expected {
            return;
        }
        assert!(
            !observation.has_passed(),
            "'{node}' counted {counted} {outcome} node loss proposals within {duration}, not \
             {expected}"
        );
        observation.pause(POLL_INTERVAL).await;
    }
}

/// The node's health probes are the measured events: each changes what its loss judge judges by,
/// and none of them may cost a proposal. The node probes every other member in each round.
#[then(expr = "node {string} sends no node loss proposal over {int} rounds of its health probes")]
async fn node_sends_no_node_loss_proposal_over_probe_rounds(
    world: &mut ScenarioWorld,
    node: String,
    rounds: u32,
) {
    let node = expand_placeholders(world, &node);
    let peers = world
        .cluster()
        .node_ids()
        .len()
        .checked_sub(1)
        .verified("the cluster lists the node the step observes");
    let peers = u32::try_from(peers).assured("a scenario cluster has a handful of nodes");
    let wanted = f64::from(
        rounds
            .checked_mul(peers)
            .assured("a step waits for a handful of probe rounds"),
    );
    let bound = PROBE_ROUND_BOUND
        .checked_mul(rounds)
        .assured("a step waits for a handful of probe rounds");
    let proposed = world.node_loss_proposals(&node, None).await;
    let probed = world.completed_health_probes(&node).await;
    let observation = PhaseDeadline::after(bound);
    loop {
        nervix_primitives::task::consume_budget().await;
        // Read after the probes, so the proposals a probe causes are seen with it.
        let completed = world.completed_health_probes(&node).await - probed;
        let proposals = world.node_loss_proposals(&node, None).await - proposed;
        assert!(
            proposals <= 0.0,
            "'{node}' sent {proposals} node loss proposals while it completed {completed} health \
             probes"
        );
        if completed >= wanted {
            crate::append_cucumber_log_line(&format!(
                "'{node}' sent no node loss proposal while it completed {completed} health probes"
            ));
            return;
        }
        assert!(
            !observation.has_passed(),
            "'{node}' completed {completed} of {wanted} health probes within {bound:?}"
        );
        observation.pause(POLL_INTERVAL).await;
    }
}

#[then(expr = "within {string} node {string} reports node {string} not lost")]
async fn node_reports_node_not_lost(
    world: &mut ScenarioWorld,
    duration: String,
    reader: String,
    node: String,
) {
    let reader = expand_placeholders(world, &reader);
    let node = expand_placeholders(world, &node);
    world
        .wait_for_loss(&reader, &node, &duration, |loss| loss.is_none())
        .await;
}

#[then(
    expr = "node {string} withdraws the loss of node {string} within {string} of taking \
            leadership from node {string}"
)]
async fn new_leader_withdraws_loss(
    world: &mut ScenarioWorld,
    successor: String,
    lost: String,
    duration: String,
    previous: String,
) {
    let successor = expand_placeholders(world, &successor);
    let lost = expand_placeholders(world, &lost);
    let previous = expand_placeholders(world, &previous);
    let requested = nervix_primitives::time::Instant::now();
    world
        .cluster()
        .move_leadership(&previous, &successor)
        .await
        .expect("leadership transferred to the requested node");
    let observed = nervix_primitives::time::Instant::now();
    world
        .wait_for_loss(&successor, &lost, &duration, |loss| loss.is_none())
        .await;
    crate::append_cucumber_log_line(&format!(
        "withdrawal observed {:?} after requesting transfer and {:?} after the new leader \
         reported itself",
        requested.elapsed(),
        observed.elapsed(),
    ));
}

/// Runtime coordination counts on every node `reader` reports live, whether or not gossip lists it.
#[then(expr = "within {string} node {string} reports node {string} live")]
async fn node_reports_node_live(
    world: &mut ScenarioWorld,
    duration: String,
    reader: String,
    node: String,
) {
    let reader = expand_placeholders(world, &reader);
    let node = expand_placeholders(world, &node);
    let observation = PhaseDeadline::after(
        parse_duration_text(&duration).assured("the scenario duration is valid"),
    );
    loop {
        nervix_primitives::task::consume_budget().await;
        let answer = world.reported_node(&reader, &node).await;
        if let Ok(reported) = &answer
            && reported.live
        {
            return;
        }
        assert!(
            !observation.has_passed(),
            "'{reader}' did not report '{node}' live within {duration}. last answer: {answer:?}"
        );
        observation.pause(POLL_INTERVAL).await;
    }
}

#[then(expr = "within {string} node {string} reports the same loss of node {string}")]
async fn node_reports_the_same_loss(
    world: &mut ScenarioWorld,
    duration: String,
    reader: String,
    node: String,
) {
    let reader = expand_placeholders(world, &reader);
    let node = expand_placeholders(world, &node);
    let saved = world.saved_loss(&node).clone();
    world
        .wait_for_loss(&reader, &node, &duration, |loss| loss == Some(&saved))
        .await;
}

#[then(expr = "for {string} node {string} keeps reporting the same loss of node {string}")]
async fn node_keeps_reporting_the_same_loss(
    world: &mut ScenarioWorld,
    duration: String,
    reader: String,
    node: String,
) {
    let reader = expand_placeholders(world, &reader);
    let node = expand_placeholders(world, &node);
    let saved = world.saved_loss(&node).clone();
    let observation = PhaseDeadline::after(
        parse_duration_text(&duration).assured("the scenario duration is valid"),
    );
    while !observation.has_passed() {
        nervix_primitives::task::consume_budget().await;
        let reported = world
            .reported_node(&reader, &node)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(
            reported.loss.as_ref(),
            Some(&saved),
            "'{reader}' changed its verdict about '{node}'"
        );
        observation.pause(POLL_INTERVAL).await;
    }
}

/// Every node the cluster lists stays not lost on `reader`, and every placement the scenario saved
/// stays on its saved owner, for `duration`.
#[then(
    expr = "for {string} node {string} reports no node lost and every saved placement on its \
            saved owner"
)]
async fn node_reports_no_loss_and_kept_placements(
    world: &mut ScenarioWorld,
    duration: String,
    reader: String,
) {
    let reader = expand_placeholders(world, &reader);
    let observation = PhaseDeadline::after(
        parse_duration_text(&duration).assured("the scenario duration is valid"),
    );
    while !observation.has_passed() {
        nervix_primitives::task::consume_budget().await;
        let nodes = world
            .reported_nodes(&reader)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        for (node, reported) in &nodes {
            assert_eq!(reported.loss, None, "'{reader}' reported '{node}' lost");
        }
        world.assert_saved_placements(&reader).await;
        observation.pause(POLL_INTERVAL).await;
    }
}

#[then(expr = "for {string} node {string} reports every saved placement on its saved owner")]
async fn node_reports_kept_placements(world: &mut ScenarioWorld, duration: String, reader: String) {
    let reader = expand_placeholders(world, &reader);
    let observation = PhaseDeadline::after(
        parse_duration_text(&duration).assured("the scenario duration is valid"),
    );
    while !observation.has_passed() {
        nervix_primitives::task::consume_budget().await;
        world.assert_saved_placements(&reader).await;
        observation.pause(POLL_INTERVAL).await;
    }
}

/// Every command that shows node state shows the verdict about `node`, with its run and since when,
/// apart from the states of other owners.
#[then(expr = "node {string} shows the loss of node {string} in every node status")]
async fn node_shows_the_loss_in_every_status(
    world: &mut ScenarioWorld,
    reader: String,
    node: String,
) {
    let reader = expand_placeholders(world, &reader);
    let node = expand_placeholders(world, &node);
    let ReportedLoss {
        incarnation,
        since,
        term,
    } = world.saved_loss(&node).clone();

    let nodes = run_plexus_commands_on_node(world, &reader, "SHOW NODES;")
        .await
        .unwrap_or_else(|error| panic!("SHOW NODES failed on '{reader}': {error}"));
    let mut listed = nodes
        .lines()
        .skip_while(|line| !line.starts_with(&format!("{node} ")));
    let flags = listed
        .next()
        .unwrap_or_else(|| panic!("SHOW NODES lists '{node}': {nodes}"));
    assert!(
        flags.ends_with(" cordoned=false terminating=false lost=true"),
        "a lost node is neither cordoned nor terminating: {nodes}"
    );
    let detail = format!("  lost: incarnation {incarnation} since {since} (leader term {term})");
    assert_eq!(listed.next(), Some(detail.as_str()), "{nodes}");

    let status = run_plexus_commands_on_node(world, &reader, "SHOW CLUSTER STATUS;")
        .await
        .unwrap_or_else(|error| panic!("SHOW CLUSTER STATUS failed on '{reader}': {error}"));
    let lost = format!(
        "raft.lost_nodes: {node} incarnation={incarnation} since={since} leader_term={term}"
    );
    assert!(status.lines().any(|line| line == lost), "{status}");

    let description = run_plexus_commands_on_node(world, &reader, "DESCRIBE CLUSTER;")
        .await
        .unwrap_or_else(|error| panic!("DESCRIBE CLUSTER failed on '{reader}': {error}"));
    let block = cluster_description_block(&description, &node);
    let described = format!("  lost: incarnation {incarnation} since {since} (leader term {term})");
    assert!(
        block.iter().any(|line| *line == described),
        "{block:?} in {description}"
    );
}
