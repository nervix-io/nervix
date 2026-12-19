//! Tests of what stops a node whose gossip server ends.
//!
//! Layer: test harness.
//!
//! - **Owns.** Coverage of the stop the end of a running gossip server requests and of the one a
//!   stopping node ignores.
//! - **Depends on.** The gossip supervision, the shutdown coordinator and its signals.
//! - **Must not know.** Gossip, or the server whose end the supervision waits for.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::future::{pending, ready};

use nervix_primitives::sync::CancellationToken;

use super::supervise;
use crate::{
    application::shutdown::{FatalCause, ServiceEnd, ShutdownCoordinator},
    cluster::GossipServerEnd,
};

fn failed() -> GossipServerEnd {
    GossipServerEnd::Failed("private diagnostic from the transport".to_string())
}

#[nervix_primitives::test]
async fn the_end_of_a_running_node_s_gossip_server_stops_it_and_reports_why() {
    let coordinator = ShutdownCoordinator::default();

    supervise(
        ready(failed()),
        CancellationToken::new(),
        coordinator.clone(),
    )
    .await;

    assert!(coordinator.request().is_some());
    let report = coordinator.fatal_report().expect("the reason is reported");
    assert_eq!(report.primary, FatalCause::Gossip(ServiceEnd::Failed));
    assert_eq!(
        report.primary.to_string(),
        "gossip server ended unexpectedly (failed)"
    );
}

#[nervix_primitives::test]
async fn the_end_of_the_gossip_server_is_ignored_after_the_cluster_requests_it() {
    let coordinator = ShutdownCoordinator::default();
    let shutdown = CancellationToken::new();
    shutdown.cancel();
    supervise(ready(failed()), shutdown, coordinator.clone()).await;

    assert!(coordinator.request().is_none());
    assert_eq!(coordinator.fatal_report(), None);
}

#[nervix_primitives::test]
async fn the_end_of_the_gossip_server_of_a_node_already_told_to_stop_is_reported_too() {
    let coordinator = ShutdownCoordinator::default();
    coordinator.request_stop();
    let ordinary_request = coordinator.request();

    supervise(
        ready(failed()),
        CancellationToken::new(),
        coordinator.clone(),
    )
    .await;

    let report = coordinator.fatal_report().expect("the reason is reported");
    assert_eq!(report.primary, FatalCause::Gossip(ServiceEnd::Failed));
    assert_eq!(coordinator.request(), ordinary_request);
}

#[nervix_primitives::test]
async fn a_gossip_server_that_runs_stops_nothing() {
    let coordinator = ShutdownCoordinator::default();
    let shutdown = CancellationToken::new();
    let supervision =
        nervix_primitives::task::spawn(supervise(pending(), shutdown.clone(), coordinator.clone()));
    nervix_primitives::task::yield_now().await;
    assert!(!supervision.is_finished());

    shutdown.cancel();
    supervision
        .await
        .expect("the supervision ends with the node");

    assert!(coordinator.request().is_none());
    assert_eq!(coordinator.fatal_report(), None);
}
