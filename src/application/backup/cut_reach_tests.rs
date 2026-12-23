//! Which nodes a cut asks for their state.
//!
//! Layer: test harness.
//! - **Owns.** The nodes a live cut asks while a node could not build the committed graphs, and once
//!   it runs some.
//! - **Depends on.** The production owner capture, the node's own progress record and application
//!   fixtures.
//! - **Must not know.** How an owner stages its state or how the archive is assembled.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_recovery::Discarded as _;

use super::*;
use crate::application::test_fixtures::{TestService, build_test_service};

/// The nodes a live cut of `domain` asked for their state.
async fn asked_by_a_live_cut(
    service: &SessionServiceImpl,
    domain: &DomainName,
) -> Vec<ClusterNodeName> {
    let capture = service
        .inner
        .consensus
        .configuration_capture()
        .await
        .assured("the fixture's consensus applied its default domain");
    let deadline =
        nervix_primitives::time::Instant::now() + service.inner.runtime.domain_drain_timeout();
    let inventories = service
        .capture_owner_state(domain, &capture, CaptureHold::Live, deadline)
        .await
        .assured("a domain without graph nodes has nothing that could fail its capture");
    inventories
        .into_iter()
        .map(|inventory| inventory.node)
        .collect()
}

/// The schedule can move a placement while a live cut runs, so the cut asks every live node. A node
/// that could not build the committed graphs runs none, gets no placement and could answer only
/// with the graph it refuses, so the cut asks it again only once it runs graphs.
#[nervix_primitives::test]
async fn a_live_cut_asks_a_node_that_ran_no_graph_only_once_it_runs_some() {
    let TestService {
        service,
        registry,
        path,
    } = build_test_service(true).await;
    let domain = DomainName::parse("default").assured("the fixture domain name is valid");
    service.inner.application_progress.refuse_graphs(1);

    assert_eq!(asked_by_a_live_cut(&service, &domain).await, Vec::new());

    service
        .apply_current_cluster_state()
        .await
        .assured("the fixture node builds the graphs of its default domain");
    assert_eq!(
        asked_by_a_live_cut(&service, &domain).await,
        vec![service.inner.consensus.local_node_id().clone()]
    );

    drop(service);
    drop(registry);
    std::fs::remove_dir_all(path).discarded("the throwaway database may already be gone");
}
