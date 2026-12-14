//! Interleavings of a publisher and the production write-readiness wait.
//!
//! Layer: test harness.
//!
//! - **Owns.** The replayable readiness, tenure and cancellation checks.
//! - **Depends on.** The production write wait and Shuttle.
//! - **Must not know.** The storage or network implementation of Raft.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{future::Future, task::Poll, time::Duration};

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::check_random_and_pct;
use nervix_primitives::{
    sync::{Arc, blocking::Mutex, watch},
    task,
};
use openraft::type_config::async_runtime::instant::Instant as _;

use super::{Confirmation, RaftInstant, WritableTenure, WriteLease, WriteWait, wait_for_write};
use crate::{ClusterNodeName, ConsensusError, LeaderTenure, LeadershipObservation};

const TERM: u64 = 2;
const LEASE: Duration = Duration::from_secs(60);

fn tenure() -> LeaderTenure {
    LeaderTenure {
        leader_id: ClusterNodeName::parse("node-1").assured("the fixture name is valid"),
        term: TERM,
    }
}

fn explore<Model>(model: impl Fn() -> Model + Send + Sync + 'static)
where
    Model: Future<Output = ()>,
{
    check_random_and_pct(move || {
        nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("the modeled runtime needs no external resources")
            .block_on(model());
    });
}

struct WriteLeaseModel {
    wake: watch::Sender<()>,
    observed: Mutex<WriteLease>,
}

impl WriteLeaseModel {
    fn new(confirmation: Option<Confirmation>) -> Self {
        Self {
            wake: watch::Sender::new(()),
            observed: Mutex::new(WriteLease::Leading {
                tenure: tenure(),
                confirmation,
            }),
        }
    }

    fn publish(&self, lease: WriteLease) {
        *self.observed.lock() = lease;
        self.wake.send_replace(());
    }

    async fn wait(
        &self,
        request: WriteWait<'_>,
    ) -> error_stack::Result<WritableTenure, ConsensusError> {
        wait_for_write(self.wake.subscribe(), request, LEASE, || {
            self.observed.lock().clone()
        })
        .await
    }

    fn confirm(&self, when: RaftInstant) {
        self.publish(WriteLease::Leading {
            tenure: tenure(),
            confirmation: Some(Confirmation::Majority(when)),
        });
    }
}

#[test]
fn shuttle_a_write_wait_observes_confirmation_racing_its_read() {
    explore(|| async {
        let node = Arc::new(WriteLeaseModel::new(None));
        let writer = node.clone();
        let then = RaftInstant::now();
        let published = task::spawn(async move {
            writer.confirm(then);
        });
        let ready = node
            .wait(WriteWait::CurrentTenure)
            .await
            .assured("the model publishes a confirmed lease while the tenure is current");
        assert_eq!(ready.confirmation, Confirmation::Majority(then));
        published
            .await
            .assured("a successful schedule joins its task");
    });
}

#[test]
fn shuttle_a_refused_write_waits_for_a_later_majority_acknowledgement() {
    explore(|| async {
        let later = RaftInstant::now();
        let earlier = later - Duration::from_millis(1);
        let ready = WritableTenure {
            tenure: tenure(),
            confirmation: Confirmation::Majority(earlier),
        };
        let node = Arc::new(WriteLeaseModel::new(Some(ready.confirmation)));
        let writer = node.clone();
        let published = task::spawn(async move {
            writer.confirm(earlier);
            task::yield_now().await;
            writer.confirm(later);
        });
        let recovered = node
            .wait(WriteWait::Refused {
                term: TERM,
                attempted_under: Some(&ready),
            })
            .await
            .assured("the next acknowledgement confirms the live tenure");
        assert_eq!(recovered.confirmation, Confirmation::Majority(later));
        published
            .await
            .assured("a successful schedule joins its task");
    });
}

#[test]
fn shuttle_a_write_wait_ends_when_the_node_loses_its_tenure() {
    explore(|| async {
        let node = Arc::new(WriteLeaseModel::new(None));
        let writer = node.clone();
        let successor = ClusterNodeName::parse("node-2").assured("the fixture name is valid");
        let observed = LeadershipObservation::Leader(successor);
        let published = task::spawn({
            let observed = observed.clone();
            async move {
                writer.publish(WriteLease::NotLeading(observed));
            }
        });
        let outcome = node.wait(WriteWait::CurrentTenure).await;
        let Err(error) = outcome else {
            panic!("the previous leader no longer has a write lease");
        };
        assert!(
            matches!(error.current_context(), ConsensusError::LeadershipLost { observed: actual } if actual == &observed)
        );
        published
            .await
            .assured("a successful schedule joins its task");
    });
}

#[test]
fn shuttle_a_write_wait_ends_with_consensus_or_cancellation() {
    explore(|| async {
        let (updates, wait) = watch::channel(());
        let next = || WriteLease::Leading {
            tenure: tenure(),
            confirmation: None,
        };
        {
            let pending = wait_for_write(wait.clone(), WriteWait::CurrentTenure, LEASE, next);
            let mut pending = std::pin::pin!(pending);
            std::future::poll_fn(|cx| {
                assert!(pending.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            assert_eq!(updates.receiver_count(), 2);
        }
        assert_eq!(updates.receiver_count(), 1);

        let closed = task::spawn(async move { drop(updates) });
        let ended = wait_for_write(wait, WriteWait::CurrentTenure, LEASE, next).await;
        let Err(error) = ended else {
            panic!("closing consensus must end the pending write wait");
        };
        assert!(matches!(
            error.current_context(),
            ConsensusError::LeadershipLost {
                observed: LeadershipObservation::NoLeader
            }
        ));
        closed.await.assured("a successful schedule joins its task");
    });
}
