//! Materialized dependency reads a scenario slowed, and the messages their processor parked on
//! `REQUIRED WAIT` meanwhile, for the public parked-wait scenarios.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The relay processors whose dependency reads a scenario slowed, the wait before each
//!   of their reads, the count of reads that wait now, the count of every read each began, and the
//!   count of messages each first parked on `REQUIRED WAIT`.
//! - **Depends on.** Vocabulary identities and execution-sensitive timers and watch channels.
//! - **Must not know.** Materialized state formats, how a processor resolves its dependencies or
//!   how a drain treats a parked message.

#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "owns test materialized dependency read delays and park observations"
    )
)]

use std::time::Duration;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{DomainName, DomainNodeRef, ModelKind, ModelName};
use nervix_primitives::sync::{Arc, watch};

use super::FaultInjection;

/// A relay processor whose reads of its materialized dependencies a scenario slowed.
#[derive(Debug)]
pub(super) struct DelayedMaterializedReads {
    /// What the processor waits before each read, as a read slow to reach the node that holds the
    /// state would.
    delay: Duration,
    /// The messages the processor has parked on `REQUIRED WAIT`, each counted when it first parks.
    parked: watch::Sender<u64>,
    /// Every read the processor began, each read of a message it parked again included.
    reads: watch::Sender<u64>,
    /// The reads that wait the delay now.
    waiting: watch::Sender<u64>,
}

/// One read that waits the delay a scenario gave its processor, counted for as long as it waits. A
/// read its processor gives up, as the drop that destroys the processor does, leaves the count as
/// one that waited its delay out does.
struct WaitingMaterializedRead(Arc<DelayedMaterializedReads>);

impl WaitingMaterializedRead {
    fn begin(reads: Arc<DelayedMaterializedReads>) -> Self {
        reads.waiting.send_modify(|waiting| {
            *waiting = waiting
                .checked_add(1)
                .assured("a scenario's processors run far fewer than 2^64 reads at once");
        });
        Self(reads)
    }
}

impl Drop for WaitingMaterializedRead {
    fn drop(&mut self) {
        self.0.waiting.send_modify(|waiting| {
            *waiting = waiting
                .checked_sub(1)
                .assured("every read that ends its wait counted itself as it began it");
        });
    }
}

impl FaultInjection {
    /// Makes `processor`, a relay processor, wait `delay` before each read of its materialized
    /// dependencies, as a read slow to reach the node that holds the state would. Every read waits,
    /// including each re-evaluation of a message the processor parked on `REQUIRED WAIT`.
    ///
    /// Slowing the processor's reads again replaces the delay and starts every count at zero. A read
    /// that already waits keeps the delay it began with and stays in the count it joined.
    pub fn delay_materialized_dependency_reads(&self, processor: DomainNodeRef, delay: Duration) {
        let (parked, _) = watch::channel(0);
        let (reads, _) = watch::channel(0);
        let (waiting, _) = watch::channel(0);
        self.inner.delayed_materialized_dependency_reads.insert(
            processor,
            Arc::new(DelayedMaterializedReads {
                delay,
                parked,
                reads,
                waiting,
            }),
        );
    }

    /// Waits until `processor`, whose reads the scenario slowed, has parked `messages` messages on
    /// `REQUIRED WAIT`, so a step that follows meets them parked rather than still being read.
    pub async fn wait_for_materialized_waits(&self, processor: &DomainNodeRef, messages: u64) {
        let mut parked = self
            .delayed_materialized_reads(processor)
            .parked
            .subscribe();
        parked
            .wait_for(|parked| *parked >= messages)
            .await
            .assured("the seam keeps the count's sender for as long as the scenario runs");
    }

    /// How many reads `processor`, whose reads the scenario slowed, began since the scenario slowed
    /// them, each read of a message it parked again included.
    pub fn materialized_reads(&self, processor: &DomainNodeRef) -> u64 {
        *self.delayed_materialized_reads(processor).reads.borrow()
    }

    /// Waits until `reads` reads of `processor`, whose reads the scenario slowed, wait their delay at
    /// once, so a step that follows meets the processor while it reads.
    pub async fn wait_for_materialized_reads(&self, processor: &DomainNodeRef, reads: u64) {
        let mut waiting = self
            .delayed_materialized_reads(processor)
            .waiting
            .subscribe();
        waiting
            .wait_for(|waiting| *waiting >= reads)
            .await
            .assured("the seam keeps the count's sender for as long as the scenario runs");
    }

    fn delayed_materialized_reads(
        &self,
        processor: &DomainNodeRef,
    ) -> Arc<DelayedMaterializedReads> {
        self.inner
            .delayed_materialized_dependency_reads
            .get(processor)
            .assured("the scenario slowed this processor's reads before observing them")
            .clone()
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a scenario-owned dependency read delay is read before every materialized \
                      dependency read of the processor it names",
            key = "one test processor",
            bound = "one keyed read; its guard ends before the test-controlled wait"
        )
    )]
    pub(crate) async fn delay_materialized_dependency_read_if_armed(
        &self,
        domain: &DomainName,
        kind: ModelKind,
        processor: &ModelName,
    ) {
        let processor = DomainNodeRef::node_in(domain.clone(), kind, processor.clone());
        let reads = self
            .inner
            .delayed_materialized_dependency_reads
            .get(&processor)
            .map(|reads| reads.clone());
        if let Some(reads) = reads {
            reads.reads.send_modify(|began| {
                *began = began
                    .checked_add(1)
                    .assured("a scenario's processor begins far fewer than 2^64 reads");
            });
            let delay = reads.delay;
            let _waiting = WaitingMaterializedRead::begin(reads);
            nervix_primitives::declare_timer!(
                pacing,
                "Makes the injected delay last for the duration supplied by the test",
                nervix_primitives::time::sleep(delay)
            )
            .await;
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a scenario-owned park count is updated when a processor whose reads the \
                      scenario slowed first parks a message on REQUIRED WAIT",
            key = "one test processor",
            bound = "one keyed read; its guard ends with the count's update"
        )
    )]
    pub(crate) fn record_materialized_wait_if_armed(
        &self,
        domain: &DomainName,
        kind: ModelKind,
        processor: &ModelName,
    ) {
        let processor = DomainNodeRef::node_in(domain.clone(), kind, processor.clone());
        let Some(reads) = self
            .inner
            .delayed_materialized_dependency_reads
            .get(&processor)
        else {
            return;
        };
        reads.parked.send_modify(|parked| {
            *parked = parked
                .checked_add(1)
                .assured("a scenario parks far fewer than 2^64 messages");
        });
    }
}
