//! Interleavings of announcements and cancellation around a refused request.
//!
//! Layer: test harness.
//! - **Owns.** Leadership and write readiness arriving while a request is being refused.
//! - **Depends on.** The production retry wait and governed watch channels.
//! - **Must not know.** Transport delivery, Raft, or command execution.

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::check_random_and_pct;
use nervix_models::ClusterNodeName;
use nervix_primitives::sync::{Arc, CancellationToken, blocking::Mutex, oneshot};

use super::*;
use crate::{cancellation::CallCancellation, exchange::PendingReplies};

#[test]
fn shuttle_a_leader_announced_during_refusal_wakes_the_attempt_once() {
    check_random_and_pct(|| {
        shuttle::future::block_on(async {
            let pending = Arc::new(Mutex::new(PendingReplies::new()));
            let mut retry = pending.lock().observe_leader_retry();
            let (refused, reply) = oneshot::channel();
            let publishing = pending.clone();
            let publisher = nervix_primitives::task::spawn(async move {
                let node = ClusterNodeName::parse("node-1").assured("the test node name is valid");
                publishing.lock().announce_leadership(Leadership::Unknown);
                publishing
                    .lock()
                    .announce_leadership(Leadership::ServingNode(node));
                publishing.lock().announce_leader_write_ready();
            });
            let answering = nervix_primitives::task::spawn(async move {
                refused
                    .send(())
                    .assured("the request waits for its refusal");
            });
            reply.await.assured("the request is refused");
            assert!(matches!(
                retry.route(LeaderRetryCause::Election).await,
                RetryRoute::ServingNode
            ));
            publisher.await.assured("the publisher finishes");
            answering.await.assured("the answer is delivered");
            let LeaderRetry::Observing { leadership, .. } = pending.lock().observe_leader_retry()
            else {
                panic!("the next attempt still uses the same exchange");
            };
            assert!(matches!(leadership.has_changed(), Ok(false)));
        });
    });
}

#[test]
fn shuttle_cancellation_racing_write_readiness_releases_the_wait() {
    check_random_and_pct(|| {
        shuttle::future::block_on(async {
            let pending = Arc::new(Mutex::new(PendingReplies::new()));
            let token = CancellationToken::new();
            let cancellation = CallCancellation::by(&token);
            let mut retry = pending.lock().observe_leader_retry();
            let cancels = token.clone();
            let canceller = nervix_primitives::task::spawn(async move {
                cancels.cancel();
            });
            let publishing = pending.clone();
            let publisher = nervix_primitives::task::spawn(async move {
                publishing.lock().announce_leader_write_ready();
            });
            {
                let wait = std::pin::pin!(retry.route(LeaderRetryCause::UnknownOutcome));
                match cancellation.unless_requested(wait).await {
                    Ok(route) => assert!(matches!(route, RetryRoute::ServingNode)),
                    Err(report) => {
                        assert!(matches!(
                            report.current_context(),
                            ClientError::CallCancelled
                        ));
                    }
                }
            }
            drop(retry);
            canceller.await.assured("the cancellation is sent");
            publisher.await.assured("write readiness is sent");
            let pending = pending.lock();
            let PendingReplies::Open {
                leadership,
                write_ready,
                reader_ending,
                ..
            } = &*pending
            else {
                panic!("the call's cancellation leaves its exchange open");
            };
            assert_eq!(leadership.receiver_count(), 0);
            assert_eq!(write_ready.receiver_count(), 0);
            assert_eq!(reader_ending.receiver_count(), 0);
        });
    });
}
