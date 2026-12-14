//! Retained commit and application events that wake an incomplete licensing stop.
//!
//! Layer: test harness.
//! - **Owns.** The checks for a racing commit and coalesced application progress.
//! - **Depends on.** The production stop wait, application progress, watch channels and Shuttle.
//! - **Must not know.** How the cluster commits a stop or how a domain drains.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::future::pending;

use futures_util::FutureExt as _;
use meticulous::ResultExt as _;
use nervix_interconnect::ApplicationProgressPhase;
use nervix_model_harness::shuttle::check_random_and_pct;
use nervix_models::{ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName};
use nervix_primitives::{sync::watch, task};
use shuttle::future::block_on;

use super::{StopInput, wait_for_stop_input};
use crate::application::completion::ApplicationProgressState;

#[test]
fn shuttle_a_commit_racing_an_incomplete_licensing_stop_ends_its_wait() {
    check_random_and_pct(|| {
        block_on(async {
            let (publisher, mut applied) = watch::channel(0);
            applied.mark_unchanged();
            let commit = task::spawn(async move {
                publisher.send_replace(1);
                publisher
            });
            let result = wait_for_stop_input(&mut applied, pending(), true).await;
            assert!(matches!(result, StopInput::Applied));
            assert_eq!(*applied.borrow(), 1);
            let _publisher = commit.await.assured("the modeled commit completes");
        });
    });
}

#[test]
fn shuttle_a_burst_of_commits_and_progress_wakes_one_more_licensing_stop_pass() {
    check_random_and_pct(|| {
        block_on(async {
            let (applied_publisher, mut applied) = watch::channel(0);
            let local = ClusterNodeIdentity::new(
                ClusterNodeName::parse("node-1").assured("the modeled node name is valid"),
                ClusterNodeIncarnation::new(1),
            );
            let publisher = ApplicationProgressState::new(local);
            let mut progress = publisher.observer();
            applied.mark_unchanged();
            progress.observe();
            let (begin_burst, mut begin_commits) = watch::channel(false);
            let mut begin_progress = begin_burst.subscribe();
            let commits = task::spawn(async move {
                begin_commits.changed().await.assured("the burst begins");
                applied_publisher.send_replace(1);
                task::yield_now().await;
                applied_publisher.send_replace(2);
                applied_publisher
            });
            let reports = task::spawn(async move {
                begin_progress.changed().await.assured("the burst begins");
                publisher.advance(ApplicationProgressPhase::RuntimePrepared, 1);
                task::yield_now().await;
                publisher.advance(ApplicationProgressPhase::RuntimeReady, 2);
            });
            begin_burst.send_replace(true);
            // The attempt finishes after both publishers. Its wait must retain at least one wake.
            let _applied_publisher = commits.await.assured("both commits are published");
            reports.await.assured("both progress phases are published");
            let result = wait_for_stop_input(&mut applied, progress.changed(), true).await;
            assert!(matches!(result, StopInput::Applied | StopInput::Progress));
            // One more pass reads both latest inputs before waiting again.
            applied.mark_unchanged();
            assert_eq!(*applied.borrow(), 2);
            assert_eq!(progress.observe().runtime_ready, Some(2));
            assert!(
                wait_for_stop_input(&mut applied, progress.changed(), true)
                    .now_or_never()
                    .is_none()
            );
        });
    });
}
