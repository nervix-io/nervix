//! What a node says of the committed graphs it loaded, read from that node's own cluster status.
//!
//! Outside the layer order: a harness module.
//! - **Owns.** Waiting for a node's typed cluster status to name loaded or refused graphs, and
//!   holding the text and the JSON projection of the same reply to it.
//! - **Depends on.** The scenario world, the cluster harness and the public session interface.
//! - **Must not know.** How a node builds or refuses a graph.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "observes the graphs a node loaded through public sessions"
    )
)]

use std::time::Duration;

use cucumber::{gherkin::Step, then};
use meticulous::ResultExt as _;
use nervix_client_core::{ClusterStatus, CommandOutcome};

use crate::{
    ScenarioWorld, common::phase_deadline::PhaseDeadline, docstring, expand_placeholders,
    parse_duration_text,
};

#[then(
    expr = "within {string} the cluster status of node {string} names no loaded graph and refuses \
            domain {string} because"
)]
async fn status_refuses_domain(
    world: &mut ScenarioWorld,
    duration: String,
    node: String,
    domain: String,
    #[step] step: &Step,
) {
    let node = expand_placeholders(world, &node);
    let domain = expand_placeholders(world, &domain);
    let reason = expand_placeholders(world, docstring(step));
    let status = status_once(world, &duration, &node, |status| {
        status.graphs.refused.is_some()
    })
    .await;
    assert_eq!(
        status.graphs.loaded_revision, None,
        "{node} runs graphs beside the ones it refused: {status:?}"
    );
    let refused = status
        .graphs
        .refused
        .expect("the wait ended when the status named a refusal");
    assert_eq!(refused.domain.as_str(), domain);
    assert!(
        refused.reason.contains(reason.trim()),
        "{node} refused domain '{domain}' for another reason: {}",
        refused.reason
    );
}

#[then(
    expr = "within {string} the cluster status of node {string} names loaded graphs and no \
            refused domain"
)]
async fn status_names_loaded_graphs(world: &mut ScenarioWorld, duration: String, node: String) {
    let node = expand_placeholders(world, &node);
    status_once(world, &duration, &node, |status| {
        status.graphs.loaded_revision.is_some() && status.graphs.refused.is_none()
    })
    .await;
}

/// The typed cluster status `node` answers, once `reached` holds of it. Every reply read on the way
/// says the same in its text and its JSON projection.
async fn status_once(
    world: &mut ScenarioWorld,
    duration: &str,
    node: &str,
    reached: impl Fn(&ClusterStatus) -> bool,
) -> ClusterStatus {
    let budget = parse_duration_text(duration).expect("step duration must be a valid duration");
    let deadline = PhaseDeadline::after(budget);
    let mut last = None;
    loop {
        nervix_primitives::task::consume_budget().await;
        assert!(
            !deadline.has_passed(),
            "{node} did not report the expected graphs within {budget:?}; last status: {last:?}"
        );
        // A direct session reads this node's own answer; the client library would follow a redirect.
        let mut session = world
            .cluster()
            .open_session(node, "")
            .await
            .expect("a session with no domain connects to the chosen node");
        let result = session
            .run_command_result("SHOW CLUSTER STATUS;")
            .await
            .expect("the status request receives a command outcome");
        let outcome = CommandOutcome::from(result);
        let status = outcome
            .cluster_status
            .as_deref()
            .expect("a cluster status carries its typed result");
        assert_eq!(status.node.as_str(), node, "another node answered");
        assert_forms_agree(&outcome, status);
        if reached(status) {
            return status.clone();
        }
        last = Some(status.clone());
        deadline.pause(Duration::from_millis(100)).await;
    }
}

/// The text and the JSON projection of one reply say what its typed status says.
fn assert_forms_agree(outcome: &CommandOutcome, status: &ClusterStatus) {
    let loaded = match status.graphs.loaded_revision {
        Some(revision) => revision.to_string(),
        None => "none".to_string(),
    };
    let mut line = format!("- node={} loaded_revision={loaded}", status.node);
    let mut refusal = serde_json::Value::Null;
    if let Some(refused) = &status.graphs.refused {
        line.push_str(&format!(
            " refused_revision={} refused_domain={}",
            refused.revision, refused.domain
        ));
        let warning = format!(
            "domain '{}' does not build: {}",
            refused.domain, refused.reason
        );
        assert!(
            outcome.message.contains(&warning),
            "the text does not say why the graphs were refused: {}",
            outcome.message
        );
        refusal = serde_json::json!({
            "revision": refused.revision,
            "domain": refused.domain.as_str(),
            "reason": refused.reason,
        });
    }
    assert!(
        outcome.message.lines().any(|shown| shown == line),
        "the text lacks '{line}': {}",
        outcome.message
    );
    let under_replicated = status
        .under_replicated_units
        .iter()
        .map(|entry| {
            let expected_fragment = format!(
                "domain={} kind={} name={}{} ",
                entry.domain.as_str(),
                entry.node.kind.as_str(),
                entry.node.identifier.as_str(),
                entry.unit.status_field()
            );
            let requested = format!(" requested_replicas={}", entry.requested_replicas);
            assert!(
                outcome.message.lines().any(|shown| {
                    shown.contains(&expected_fragment) && shown.contains(&requested)
                }),
                "the text lacks under-replicated unit '{expected_fragment}' with '{requested}': {}",
                outcome.message
            );
            serde_json::to_value(entry).assured("under-replicated unit serializes as JSON")
        })
        .collect::<Vec<_>>();
    let projection: serde_json::Value =
        serde_json::from_str(&nervix_client_wire::cluster_status_json(status))
            .assured("the projection of a typed status is JSON");
    assert_eq!(
        projection,
        serde_json::json!({
            "node": status.node.as_str(),
            "graphs": {
                "loaded_revision": status.graphs.loaded_revision,
                "refused": refusal,
            },
            "under_replicated_units": under_replicated,
        })
    );
}
