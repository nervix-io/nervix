//! Steps that hold a coordinator's request for the hold of a planned move where it arrives.
//!
//! Layer: test harness.
//! - **Owns.** Holding such a request at one node, waiting until it arrived there, and letting the
//!   node go on with it.
//! - **Depends on.** The scenario world and the harness's fault injection.
//! - **Must not know.** Who leads the cluster, or what becomes of the move.

use cucumber::{given, then, when};
use meticulous::ResultExt as _;
use nervix_models::{ClusterNodeName, DomainName};

use super::{
    ENTITY_GATE_PAUSE_TIMEOUT, ScenarioWorld, common::cluster::node_name, expand_placeholders,
};

/// The domain and the node a step names.
struct HoldRequest {
    domain: DomainName,
    participant: ClusterNodeName,
}

impl HoldRequest {
    fn named(world: &ScenarioWorld, domain: &str, node: &str) -> Self {
        Self {
            domain: DomainName::try_from(expand_placeholders(world, domain).as_str())
                .assured("the scenario domain is valid"),
            participant: node_name(&expand_placeholders(world, node)),
        }
    }
}

#[given(
    expr = "a planned move's request for its hold in domain {string} pauses when it reaches node \
            {string}"
)]
async fn given_hold_request_pauses(world: &mut ScenarioWorld, domain: String, node: String) {
    let request = HoldRequest::named(world, &domain, &node);
    world
        .fault_injection
        .pause_planned_move_hold_request(request.domain, request.participant);
}

#[then(
    expr = "the planned move's request for its hold in domain {string} is paused on node {string}"
)]
async fn then_hold_request_is_paused(world: &mut ScenarioWorld, domain: String, node: String) {
    let request = HoldRequest::named(world, &domain, &node);
    nervix_primitives::time::timeout(
        ENTITY_GATE_PAUSE_TIMEOUT,
        world
            .fault_injection
            .wait_for_planned_move_hold_request(request.domain, request.participant),
    )
    .await
    .assured("the coordinator of the planned move asks the node for its hold");
}

#[when(
    expr = "the planned move's paused request for its hold in domain {string} goes on at node \
            {string}"
)]
async fn when_hold_request_goes_on(world: &mut ScenarioWorld, domain: String, node: String) {
    let request = HoldRequest::named(world, &domain, &node);
    world
        .fault_injection
        .release_planned_move_hold_request(request.domain, request.participant);
}
