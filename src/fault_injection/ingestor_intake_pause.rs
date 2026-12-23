//! Pauses an ingestor's loop between what it read and its intake.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The one-shot pause a scenario arms on what one ingestor's loop reads next, and its
//!   observation and release.
//! - **Depends on.** Vocabulary identities and the shared pause barriers.
//! - **Must not know.** Connectors, quiesce decisions, what a loop read, or what a drain counts.

#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "owns test ingestor intake pauses and their observations"
    )
)]

use meticulous::OptionExt as _;
use nervix_models::{DomainName, DomainNodeRef, IngestorName, ModelKind};
use nervix_primitives::sync::{Arc, atomic::Ordering};

use super::{FaultInjection, pause::TestPause};

impl FaultInjection {
    /// Pauses the loop of `ingestor` once it next hands its host input it read, before the host
    /// takes any of it in, once.
    pub fn pause_ingestor_intake(&self, ingestor: DomainNodeRef) {
        self.inner
            .ingestor_intake_pauses
            .insert(ingestor, Arc::new(TestPause::default()));
    }

    pub async fn wait_for_ingestor_intake_pause(&self, ingestor: &DomainNodeRef) {
        self.ingestor_intake_pause(ingestor)
            .assured("the scenario arms this ingestor's intake pause before waiting")
            .wait_until_reached()
            .await;
    }

    pub fn release_ingestor_intake_pause(&self, ingestor: &DomainNodeRef) {
        self.ingestor_intake_pause(ingestor)
            .assured("the scenario arms this ingestor's intake pause before releasing it")
            .release();
    }

    /// Releases every intake pause, so a loop a failed scenario left at one holds back no node's
    /// shutdown, which waits for what the loop read.
    pub fn release_all_ingestor_intake_pauses(&self) {
        for pause in self.inner.ingestor_intake_pauses.iter() {
            pause.value().release();
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "one scenario-owned intake pause is claimed once",
            key = "one test domain and ingestor",
            bound = "one keyed read and removal; guards end before the test-controlled wait"
        )
    )]
    pub(crate) async fn pause_ingestor_intake_if_armed(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
    ) {
        let key = DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor.clone());
        let Some(pause) = self.ingestor_intake_pause(&key) else {
            return;
        };
        if pause.claimed.swap(true, Ordering::SeqCst) {
            return;
        }
        pause.reach();
        pause.wait_until_released().await;
        self.inner.ingestor_intake_pauses.remove(&key);
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "one scenario-owned intake pause is read",
            key = "one test domain and ingestor",
            bound = "one keyed read; the guard ends before the caller continues"
        )
    )]
    fn ingestor_intake_pause(&self, ingestor: &DomainNodeRef) -> Option<Arc<TestPause>> {
        self.inner
            .ingestor_intake_pauses
            .get(ingestor)
            .map(|pause| pause.value().clone())
    }
}
