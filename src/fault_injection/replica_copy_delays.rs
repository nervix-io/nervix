//! Replicas whose requests for one kind of runtime state reach the owner late, for the public
//! scenarios that prove each replica gets the copy it was told of however late it fetches it.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** How late the questions and the fetches of each slowed replica reach an owner, and
//!   the wait each of them makes there.
//! - **Depends on.** Vocabulary identities, the kinds of runtime state and execution-sensitive
//!   timers.
//! - **Must not know.** What a copy holds, what an owner answers or how a request travels.

#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "owns the delays a scenario arms on the requests of a replica"
    )
)]

use std::time::Duration;

use nervix_interconnect::RuntimeStateKind;
use nervix_models::ClusterNodeName;

use super::FaultInjection;

/// The two requests with which a replica copies a state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum ReplicaCopyRequest {
    /// It asks what the owner holds and is told of one copy.
    Question,
    /// It fetches the copy it was told of.
    Fetch,
}

/// The requests of one sort that one replica sends to the owners of one kind of state.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct DelayedReplicaRequests {
    replica: ClusterNodeName,
    state: RuntimeStateKind,
    request: ReplicaCopyRequest,
}

impl FaultInjection {
    /// Makes every question `replica` asks about `state` another node owns reach that node `delay`
    /// late.
    pub fn delay_replica_questions(
        &self,
        replica: ClusterNodeName,
        state: RuntimeStateKind,
        delay: Duration,
    ) {
        self.inner.replica_copy_delays.insert(
            DelayedReplicaRequests {
                replica,
                state,
                request: ReplicaCopyRequest::Question,
            },
            delay,
        );
    }

    /// Makes every fetch of a copy of `state` that `replica` was told of reach the owner `delay`
    /// late.
    pub fn delay_replica_fetches(
        &self,
        replica: ClusterNodeName,
        state: RuntimeStateKind,
        delay: Duration,
    ) {
        self.inner.replica_copy_delays.insert(
            DelayedReplicaRequests {
                replica,
                state,
                request: ReplicaCopyRequest::Fetch,
            },
            delay,
        );
    }

    pub(crate) async fn delay_replica_question_if_armed(
        &self,
        replica: &ClusterNodeName,
        state: RuntimeStateKind,
    ) {
        self.delay_replica_request_if_armed(DelayedReplicaRequests {
            replica: replica.clone(),
            state,
            request: ReplicaCopyRequest::Question,
        })
        .await;
    }

    pub(crate) async fn delay_replica_fetch_if_armed(
        &self,
        replica: &ClusterNodeName,
        state: RuntimeStateKind,
    ) {
        self.delay_replica_request_if_armed(DelayedReplicaRequests {
            replica: replica.clone(),
            state,
            request: ReplicaCopyRequest::Fetch,
        })
        .await;
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a scenario-owned delay is read once as a replica's request reaches the owner",
            key = "one test replica, state kind and request",
            bound = "one keyed read; its guard ends before the delay"
        )
    )]
    async fn delay_replica_request_if_armed(&self, requests: DelayedReplicaRequests) {
        let armed = self.inner.replica_copy_delays.get(&requests);
        let Some(delay) = armed.map(|delay| *delay.value()) else {
            return;
        };
        nervix_primitives::declare_timer!(
            pacing,
            "Makes the injected delay last for the duration supplied by the test",
            nervix_primitives::time::sleep(delay)
        )
        .await;
    }
}
