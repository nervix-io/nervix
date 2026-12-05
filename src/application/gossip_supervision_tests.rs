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

use nervix_primitives::sync::{CancellationToken, watch};

use super::{GossipFailure, GossipStopped, supervise};
use crate::{
    application::{AppError, shutdown::ShutdownCoordinator},
    cluster::GossipServerEnd,
};

fn failed() -> GossipServerEnd {
    GossipServerEnd::Failed("Chitchat server panicked".to_string())
}

#[nervix_primitives::test]
async fn the_end_of_a_running_node_s_gossip_server_stops_it_and_reports_why() {
    let coordinator = ShutdownCoordinator::default();
    let (failure_sender, failure) = watch::channel(None);

    supervise(
        ready(failed()),
        CancellationToken::new(),
        coordinator.clone(),
        failure_sender,
    )
    .await;

    assert!(coordinator.request().is_some());
    let reported = GossipFailure { stopped: failure };
    let report = reported
        .result()
        .expect_err("the node stopped for its gossip server");
    assert!(matches!(report.current_context(), AppError::GossipStopped));
    let stopped = reported
        .stopped
        .borrow()
        .clone()
        .expect("the reason is reported");
    assert_eq!(stopped, GossipStopped { end: failed() });
    assert_eq!(
        stopped.to_string(),
        "the gossip server stopped while the node was running: Chitchat server panicked"
    );
}

#[nervix_primitives::test]
async fn the_end_of_the_gossip_server_of_a_node_that_is_stopping_is_ignored() {
    let coordinator = ShutdownCoordinator::default();
    let shutdown = CancellationToken::new();
    shutdown.cancel();
    let (failure_sender, failure) = watch::channel(None);

    supervise(
        ready(failed()),
        shutdown,
        coordinator.clone(),
        failure_sender,
    )
    .await;

    assert!(coordinator.request().is_none());
    let reported = GossipFailure { stopped: failure };
    assert!(reported.result().is_ok());
}

#[nervix_primitives::test]
async fn the_end_of_the_gossip_server_of_a_node_already_told_to_stop_is_reported_too() {
    let coordinator = ShutdownCoordinator::default();
    coordinator.request_stop();
    let (failure_sender, failure) = watch::channel(None);

    supervise(
        ready(failed()),
        CancellationToken::new(),
        coordinator,
        failure_sender,
    )
    .await;

    assert_eq!(*failure.borrow(), Some(GossipStopped { end: failed() }));
}

#[nervix_primitives::test]
async fn a_gossip_server_that_runs_stops_nothing() {
    let coordinator = ShutdownCoordinator::default();
    let shutdown = CancellationToken::new();
    let (failure_sender, failure) = watch::channel(None);
    let supervision = nervix_primitives::task::spawn(supervise(
        pending(),
        shutdown.clone(),
        coordinator.clone(),
        failure_sender,
    ));
    nervix_primitives::task::yield_now().await;
    assert!(!supervision.is_finished());

    shutdown.cancel();
    supervision
        .await
        .expect("the supervision ends with the node");

    assert!(coordinator.request().is_none());
    assert_eq!(*failure.borrow(), None);
}
