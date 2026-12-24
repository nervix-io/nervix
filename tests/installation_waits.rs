//! Public proof that a node whose part of a change is done waits for the others instead of starting
//! the change over, outside the product layer order.
//!
//! Layer: test harness.
//! - **Owns.** The window in which one node keeps retrying an installation that fails there while
//!   every other node begins none.
//! - **Depends on.** The scenario's cluster and the pass counts its nodes' observability endpoints
//!   expose.
//! - **Must not know.** What an installation applies, or how a node learns that another finished one.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the public scenario boundary declared above")
)]

use std::{collections::BTreeMap, time::Duration};

use cucumber::then;
use meticulous::ResultExt as _;

use super::{ScenarioWorld, append_cucumber_log_line, expand_placeholders, parse_duration_text};
use crate::common::phase_deadline::PhaseDeadline;

/// How long a scenario looks for its window. An event the scenario did not cause, such as an
/// election or a change another part of the cluster commits, can start an installation, so the
/// window need not begin at the step.
const WINDOW_SEARCH_BUDGET: Duration = Duration::from_secs(60);

/// How many installations of the committed runtime state each node has begun, by node.
async fn installations_begun(world: &ScenarioWorld) -> BTreeMap<String, f64> {
    let cluster = world.cluster();
    let mut begun = BTreeMap::new();
    for node in cluster.node_ids() {
        nervix_primitives::task::consume_budget().await;
        let count = cluster
            .read_observability_metric(
                &node,
                "nervix_control_plane_maintenance_passes_total",
                &["loop=\"runtime_installation\"".to_owned()],
            )
            .await
            .assured("every node counts its installations from its start");
        begun.insert(node, count);
    }
    begun
}

#[then(
    expr = "node {string} keeps retrying its runtime installation while no other node begins one \
            for {string}"
)]
async fn then_only_the_failing_node_retries(
    world: &mut ScenarioWorld,
    failing: String,
    window: String,
) {
    let failing = expand_placeholders(world, &failing);
    let window = parse_duration_text(&window).assured("the step names a valid duration");
    let search = PhaseDeadline::after(WINDOW_SEARCH_BUDGET);
    loop {
        nervix_primitives::task::consume_budget().await;
        let before = installations_begun(world).await;
        nervix_primitives::time::sleep(window).await;
        let after = installations_begun(world).await;
        let mut began = Vec::new();
        for (node, count) in &after {
            if before.get(node) != Some(count) {
                began.push(node.as_str());
            }
        }
        let observed = format!("installations begun went from {before:?} to {after:?}");
        if began == [failing.as_str()] {
            append_cucumber_log_line(&format!(
                "only node '{failing}' began an installation within {window:?}: {observed}"
            ));
            return;
        }
        assert!(
            !search.has_passed(),
            "no {window:?} passed in which node '{failing}' alone kept retrying its installation; \
             in the last one, {observed}"
        );
    }
}
