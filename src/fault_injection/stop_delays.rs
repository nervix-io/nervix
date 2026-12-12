//! Units of work a scenario makes slow to stop, for the public scenarios that prove a stop waits
//! for every unit it ends however long that takes, and that an enforced stop ends them at once.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The processors and relays whose tasks a scenario slowed at their stop, and the wait
//!   each of those tasks makes there.
//! - **Depends on.** Vocabulary identities and execution-sensitive timers.
//! - **Must not know.** What a task does at its stop, what it holds, or how its owner waits for it.

#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "owns the stop delays a scenario arms on a unit's tasks"
    )
)]

use std::time::Duration;

use nervix_models::{DomainName, DomainNodeRef, ModelKind, NodeRef, RelayName};

use super::FaultInjection;

/// Where a scenario makes the tasks of one entity slow to stop.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) enum StopDelayPoint {
    /// Each branch task of a processor, once its stop ended its loop and before the work the stop
    /// asks of it: the input still queued for it, its last flush and the last publication of its
    /// state.
    ProcessorBranchFinish(DomainNodeRef),
    /// Each owner task of a relay, once its stop ended its loop and before it hands on what its
    /// buffer still holds.
    RelayOwnerEnd(DomainNodeRef),
    /// Each state task of a materialized relay, once its stop ended its loop and before it ends.
    RelayStateEnd(DomainNodeRef),
}

impl StopDelayPoint {
    fn relay(domain: &DomainName, relay: &RelayName) -> DomainNodeRef {
        NodeRef::new(ModelKind::Relay, relay).in_domain(domain)
    }
}

impl FaultInjection {
    /// Makes every branch task of `processor` wait `delay` once its stop ended its loop, on every
    /// node and at every stop, before it does the work its stop asks of it.
    pub fn delay_processor_branch_finish(&self, processor: DomainNodeRef, delay: Duration) {
        self.inner
            .stop_delays
            .insert(StopDelayPoint::ProcessorBranchFinish(processor), delay);
    }

    /// Makes every owner task of `relay` wait `delay` once its stop ended its loop, on every node
    /// and at every stop, before it hands on what its buffer still holds.
    pub fn delay_relay_owner_end(&self, relay: DomainNodeRef, delay: Duration) {
        self.inner
            .stop_delays
            .insert(StopDelayPoint::RelayOwnerEnd(relay), delay);
    }

    /// Makes every state task of the materialized `relay` wait `delay` once its stop ended its
    /// loop, on every node and at every stop, before it ends.
    pub fn delay_relay_state_end(&self, relay: DomainNodeRef, delay: Duration) {
        self.inner
            .stop_delays
            .insert(StopDelayPoint::RelayStateEnd(relay), delay);
    }

    pub(crate) async fn delay_processor_branch_finish_if_armed(
        &self,
        domain: &DomainName,
        processor: &NodeRef,
    ) {
        self.delay_stop_if_armed(StopDelayPoint::ProcessorBranchFinish(
            processor.in_domain(domain),
        ))
        .await;
    }

    pub(crate) async fn delay_relay_owner_end_if_armed(
        &self,
        domain: &DomainName,
        relay: &RelayName,
    ) {
        self.delay_stop_if_armed(StopDelayPoint::RelayOwnerEnd(StopDelayPoint::relay(
            domain, relay,
        )))
        .await;
    }

    pub(crate) async fn delay_relay_state_end_if_armed(
        &self,
        domain: &DomainName,
        relay: &RelayName,
    ) {
        self.delay_stop_if_armed(StopDelayPoint::RelayStateEnd(StopDelayPoint::relay(
            domain, relay,
        )))
        .await;
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a scenario-owned stop delay is read once as a unit's task reaches the end \
                      of its stop",
            key = "one test entity",
            bound = "one keyed read; its guard ends before the delay"
        )
    )]
    async fn delay_stop_if_armed(&self, point: StopDelayPoint) {
        let armed = self.inner.stop_delays.get(&point);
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
