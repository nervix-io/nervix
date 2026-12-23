//! WebSocket endpoint connections observed while a statement replaces their ingestor's copy.
//!
//! Layer: test harness.
//! - **Owns.** The hold of one node between the end of a domain's pause and the start of the
//!   domain's ingestors, a refused WebSocket upgrade, and the order each branch's records reach the
//!   scenario's relay subscription in.
//! - **Depends on.** The public HTTP listener, the fault harness's activation hold and the
//!   scenario's relay subscription.
//! - **Must not know.** Runtime route tables, stand-ins or the pause buffer.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "observes endpoint connections through the public listener"
    )
)]

use std::{collections::BTreeMap, time::Duration};

use cucumber::{given, then, when};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{ClusterNodeName, DomainName, parse_duration_text};
use nervix_primitives::time::{Instant, timeout};
use tokio_tungstenite::tungstenite::{self, http::header::RETRY_AFTER};

use crate::{ScenarioWorld, docstring, expand_placeholders};

const WAIT: Duration = Duration::from_secs(60);

fn held_start(world: &ScenarioWorld, domain: &str, node: &str) -> (ClusterNodeName, DomainName) {
    let domain = expand_placeholders(world, domain);
    let domain = DomainName::try_from(domain.as_str())
        .assured("the scenario uses an identifier-shaped domain name");
    let node = expand_placeholders(world, node);
    (crate::common::cluster::node_name(&node), domain)
}

/// Holds the node once the next revision that runs the domain is installed there, before it starts
/// the domain's ingestors. A pause the revision ends is over on the node by then, so an endpoint of
/// the domain waits there for its ingestor's next copy.
#[given(expr = "the ingestor start of domain {string} on node {string} holds")]
#[when(expr = "the ingestor start of domain {string} on node {string} holds")]
async fn ingestor_start_holds(world: &mut ScenarioWorld, domain: String, node: String) {
    let (node, domain) = held_start(world, &domain, &node);
    world
        .fault_injection
        .pause_runtime_activation_on(node, domain);
}

#[then(expr = "the ingestor start of domain {string} on node {string} reaches its hold")]
async fn ingestor_start_reaches_its_hold(world: &mut ScenarioWorld, domain: String, node: String) {
    let (node, domain) = held_start(world, &domain, &node);
    let reached = timeout(
        WAIT,
        world
            .fault_injection
            .wait_for_runtime_activation_pause(&node, &domain),
    )
    .await;
    assert!(
        reached.is_ok(),
        "node {node} did not reach the armed hold before it starts the ingestors of domain \
         {domain} within {WAIT:?}"
    );
}

#[when(expr = "the ingestor start of domain {string} on node {string} leaves its hold")]
async fn ingestor_start_leaves_its_hold(world: &mut ScenarioWorld, domain: String, node: String) {
    let (node, domain) = held_start(world, &domain, &node);
    world
        .fault_injection
        .release_runtime_activation_pause(&node, &domain);
}

/// The endpoint refuses to upgrade a new connection: it answers the upgrade request itself.
#[then(
    expr = "a WebSocket upgrade on node {string} host {string} path {string} answers HTTP {int} \
            asking to retry after {string}"
)]
async fn upgrade_is_refused(
    world: &mut ScenarioWorld,
    node: String,
    host: String,
    path: String,
    status: u16,
    retry_after: String,
) {
    let host = expand_placeholders(world, &host);
    let path = expand_placeholders(world, &path);
    let refusal = timeout(
        WAIT,
        world.cluster().open_endpoint_websocket(&node, &host, &path),
    )
    .await
    .assured("the endpoint answers the upgrade within the fixture budget")
    .err()
    .unwrap_or_else(|| panic!("the endpoint upgraded a connection it was expected to refuse"));
    let Some(tungstenite::Error::Http(response)) = refusal
        .get_ref()
        .and_then(|error| error.downcast_ref::<tungstenite::Error>())
    else {
        panic!("the upgrade failed without an HTTP answer: {refusal:?}");
    };
    let answered_delay = response
        .headers()
        .get(RETRY_AFTER)
        .map(|delay| delay.to_str().assured("Retry-After is ASCII"));
    assert_eq!(
        (response.status().as_u16(), answered_delay),
        (status, Some(retry_after.as_str()))
    );
}

/// Reads a parametrized relay's subscription until every branch the step lists received its values,
/// each line naming one branch and its values as `eta: 1 2 3`. A value that arrives twice, out of its
/// branch's order or for a branch the step does not list fails the step at once.
#[then(
    expr = "within {string} the relay subscription receives the {string} values of each {string} \
            exactly once in order"
)]
async fn branches_arrive_in_order(
    world: &mut ScenarioWorld,
    within: String,
    value: String,
    branch: String,
    #[step] step: &cucumber::gherkin::Step,
) {
    let within = parse_duration_text(&within).assured("the step names a duration");
    let mut expected = BTreeMap::new();
    for line in docstring(step).lines().map(str::trim) {
        if line.is_empty() {
            continue;
        }
        let (branch, values) = line
            .split_once(':')
            .unwrap_or_else(|| panic!("expected '<branch>: <value> ...', got '{line}'"));
        let values = values
            .split_whitespace()
            .map(|value| {
                value
                    .parse::<i64>()
                    .assured("the step lists integer values")
            })
            .collect::<Vec<_>>();
        expected.insert(branch.to_owned(), values);
    }
    let mut received: BTreeMap<String, Vec<i64>> = expected
        .keys()
        .map(|branch| (branch.clone(), Vec::new()))
        .collect();
    let session = world
        .active_session
        .as_mut()
        .assured("the scenario subscribed to a relay");
    let deadline = Instant::now() + within;
    while received != expected {
        nervix_primitives::task::consume_budget().await;
        let event = session
            .try_next_subscription(deadline.saturating_duration_since(Instant::now()))
            .await
            .assured("the subscription's session stays connected")
            .unwrap_or_else(|| {
                panic!("the relay subscription received {received:?} within {within:?}")
            });
        let (key, row) = event
            .payload
            .split_once(" payload=")
            .assured("a parametrized relay's subscription shows a row beside its branch key");
        let row: serde_json::Value =
            serde_json::from_str(row).assured("a relay row is a JSON object");
        let of_branch = row[&branch]
            .as_str()
            .unwrap_or_else(|| panic!("the row names no {branch}: {row}"));
        assert_eq!(
            key,
            format!(
                "key={}",
                serde_json::json!({ (branch.as_str()): of_branch })
            ),
            "a row travels in the branch it names"
        );
        let arrived = row[&value]
            .as_i64()
            .unwrap_or_else(|| panic!("the row has no integer {value}: {row}"));
        let branch_values = received
            .get_mut(of_branch)
            .unwrap_or_else(|| panic!("the step lists no {branch} '{of_branch}': {row}"));
        branch_values.push(arrived);
        assert!(
            expected[of_branch].starts_with(branch_values),
            "{branch} '{of_branch}' received {branch_values:?}, expected {:?} in that order",
            expected[of_branch]
        );
    }
}
