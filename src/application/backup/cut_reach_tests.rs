//! Which nodes a cut asks for their state.
//!
//! Layer: test harness.
//! - **Owns.** The nodes a cut asks while a node could not build the committed graphs, and once it
//!   runs some.
//! - **Depends on.** The cut's choice of nodes, the node's own progress record and application
//!   fixtures.
//! - **Must not know.** How an owner stages its state or how the archive is assembled.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

use meticulous::ResultExt as _;
use nervix_recovery::Discarded as _;

use super::*;
use crate::application::test_fixtures::{TestService, build_test_service, named, scheduled_node};

/// What a cut must reach of a domain whose one deduplicator `owner` owns.
fn reach_of_a_deduplicator_on(owner: &ClusterNodeName) -> CutReach {
    let deduplicator = scheduled_node("unique_payments", ModelKind::Deduplicator)
        .placed_on(Some(owner.clone()), vec![owner.clone()]);
    CutReach::of(Some(&ScheduledDomain::new(
        named::<DomainName>("payments"),
        vec![deduplicator],
        Vec::new(),
    )))
}

/// The schedule can move a placement while a live cut runs, so the cut asks every live node. One
/// that could not build the committed graphs runs none, and could answer only with the graph it
/// refuses, so the cut asks it only for state the schedule still places on it. An archive must not
/// lack that state without saying so.
#[nervix_primitives::test]
async fn a_live_cut_asks_a_node_that_runs_no_graph_only_for_state_placed_on_it() {
    let TestService {
        service,
        registry,
        path,
    } = build_test_service(true).await;
    let local = service.inner.consensus.local_node_id().clone();
    let itself = BTreeSet::from([local.clone()]);
    let nobody = BTreeSet::new();
    let live = service.cut_live_nodes().await;
    assert_eq!(live, itself, "the fixture is a cluster of one live node");
    let nothing_placed = CutReach::default();
    let placed_on_it = reach_of_a_deduplicator_on(&local);

    service.inner.application_progress.refuse_graphs(1);
    assert_eq!(
        service
            .nodes_to_capture(&nothing_placed, &live, CaptureHold::Live)
            .await,
        nobody
    );
    assert_eq!(
        service
            .nodes_to_capture(&placed_on_it, &live, CaptureHold::Live)
            .await,
        itself
    );

    service
        .apply_current_cluster_state()
        .await
        .assured("the fixture node builds the graphs of its default domain");
    assert_eq!(
        service
            .nodes_to_capture(&nothing_placed, &live, CaptureHold::Live)
            .await,
        itself
    );

    drop(service);
    drop(registry);
    std::fs::remove_dir_all(path).discarded("the throwaway database may already be gone");
}
