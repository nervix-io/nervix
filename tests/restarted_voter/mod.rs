//! Public ownership checks while a restarted voter has only one relayed gossip heartbeat, or starts
//! beside a peer slow to report ready.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** The restart actions, the scheduling barrier, and public status observations.
//! - **Depends on.** The scenario world, cluster lifecycle, and the typed fault controls.
//! - **Must not know.** Scheduling decisions or runtime state storage.

use std::time::Duration;

use cucumber::{then, when};
use nervix_primitives::time::timeout;

use crate::{ScenarioWorld, common::cluster::node_name, run_plexus_commands_on_node};

#[when(expr = "the cluster restarts with voter {string}'s first heartbeat relayed to node-1")]
async fn restart_with_relayed_voter(world: &mut ScenarioWorld, voter: String) {
    world.active_session = None;
    world.active_session_node = None;
    world.active_session_has_subscription = false;
    let restarted = world.cluster_mut().restart_with_relayed_voter(&voter).await;
    assert!(restarted.is_ok(), "cluster restart failed: {restarted:?}");
}

/// Restarts the whole cluster with `node` running and gossiping from its start but reported ready
/// only once a leader of the restarted cluster has judged every voter, as a loaded host can delay a
/// live node's readiness.
#[when(
    expr = "the cluster restarts while node {string} reports ready only after the restarted \
            leader has judged every voter"
)]
async fn restart_with_node_ready_after_voter_judgement(world: &mut ScenarioWorld, node: String) {
    world.forget_session_observations();
    let restarted = world
        .cluster_mut()
        .restart_with_node_ready_after_voter_judgement(&node)
        .await;
    assert!(restarted.is_ok(), "cluster restart failed: {restarted:?}");
}

#[then("node-1 reaches automatic scheduling while its gossip does not list the relayed voter live")]
async fn observe_first_heartbeat(world: &mut ScenarioWorld) {
    let observation = timeout(
        Duration::from_secs(30),
        world
            .fault_injection
            .wait_for_relayed_voter_scheduling(&node_name("node-1")),
    )
    .await;
    assert!(
        observation.is_ok(),
        "the leader reached no scheduling pass while its gossip marked the relayed voter dead"
    );
    let status = run_plexus_commands_on_node(world, "node-1", "SHOW CLUSTER STATUS;").await;
    let status = match status {
        Ok(status) => status,
        Err(error) => panic!("public cluster status failed at the observation barrier: {error}"),
    };
    assert!(
        status.contains("raft member 'node-3' is not currently visible in gossip"),
        "the first relayed heartbeat must reproduce the initial failure-detector verdict: {status}"
    );
    world.last_command_output = Some(status);
}

#[when("node-1 completes that scheduling pass and receives further voter heartbeats")]
async fn release_first_heartbeat(world: &mut ScenarioWorld) {
    let completion = timeout(
        Duration::from_secs(30),
        world
            .fault_injection
            .release_relayed_voter_scheduling(&node_name("node-1")),
    )
    .await;
    assert!(
        completion.is_ok(),
        "the first scheduling pass did not finish after its barrier released"
    );
    let caught_up = world.cluster().wait_for_node_raft_catch_up("node-3").await;
    assert!(
        caught_up.is_ok(),
        "the restarted voter did not catch up after release: {caught_up:?}"
    );
}
