//! Test observations of a coordinator's domain drain.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** A scenario's observation that the drain of a paused domain, or of a backup cut,
//!   found some node still holding work, a paused domain's drain a scenario forces to time out,
//!   the questions of those drains, of a drop's report, of a domain's stop and of a `SYNC`, that a
//!   test holds on one node as they arrive, and the count of questions a stopping domain's owner
//!   asked its nodes.
//! - **Depends on.** Vocabulary identities, the drain exchange's questions and the shared test
//!   pause.
//! - **Must not know.** Domain pauses, backup cuts or the runtime.

#![cfg_attr(
    nervix_lint,
    nervix::context(outside, reason = "owns test observations of domain drains")
)]

use ahash::RandomState;
use meticulous::OptionExt as _;
use nervix_interconnect::{DrainWatch, backup::BackupCutDrainStep, domain_stop::StopDrainStep};
use nervix_models::{ClusterNodeName, DomainName};
use nervix_primitives::collections::DashMap;

use super::{Arc, FaultInjection, TestPause};

/// Test observations at the domain drain boundary.
#[derive(Debug, Default)]
pub(super) struct DomainDrainFaults {
    /// A scenario's observation that a domain drain found work still held on some node.
    pending_observations: DashMap<DomainName, Arc<TestPause>, RandomState>,
    /// Questions a test holds on one node as they arrive, until it releases them.
    held_questions: DashMap<HeldQuestionKey, Arc<TestPause>, RandomState>,
    /// One-shot, domain-scoped timeouts consumed after the durable domain pause engages.
    forced_timeouts: DashMap<DomainName, (), RandomState>,
    /// The questions each stopping domain's owner asked its nodes, its own node among them.
    stop_questions: DashMap<DomainName, u64, RandomState>,
}

/// A question a coordinator asks a node about a whole domain, which a test can hold on the node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HeldDomainQuestion {
    PausedDomain,
    BackupCut(BackupCutDrainStep),
    DropReport,
    StopDrain(StopDrainStep),
    StopReport,
    /// The leader's question about the units of a partition transition the node runs.
    PartitionTransition,
    /// The question that has a node deliver the records another node's hold waits for.
    RecordDelivery,
    /// The leader's question that has a unit's owner save the unit and see it copied.
    UnitSync,
    /// The owner's question that has a replica copy what the owner saved of a unit.
    UnitCopy,
}

impl HeldDomainQuestion {
    /// The question `watch` asks, unless it asks about an entity gate, which a test holds through
    /// the entity drain's own pause.
    pub(crate) fn of(watch: &DrainWatch) -> Option<Self> {
        match watch {
            DrainWatch::Entity(_) => None,
            DrainWatch::PausedDomain(_) => Some(Self::PausedDomain),
            DrainWatch::BackupCut(request) => Some(Self::BackupCut(request.step)),
            DrainWatch::DropReport(_) => Some(Self::DropReport),
            DrainWatch::StopDrain(request) => Some(Self::StopDrain(request.step)),
            DrainWatch::StopReport(_) => Some(Self::StopReport),
            DrainWatch::PartitionTransition(_) => Some(Self::PartitionTransition),
            DrainWatch::RecordDelivery(_) => Some(Self::RecordDelivery),
            DrainWatch::UnitSync(_) => Some(Self::UnitSync),
            DrainWatch::UnitCopy(_) => Some(Self::UnitCopy),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct HeldQuestionKey {
    node: ClusterNodeName,
    domain: DomainName,
    question: HeldDomainQuestion,
}

impl FaultInjection {
    /// Forces the next domain drain to time out after the durable pause has engaged.
    pub fn force_next_domain_drain_timeout(&self, domain: DomainName) {
        self.inner.domain_drain.forced_timeouts.insert(domain, ());
    }

    pub(crate) fn take_forced_domain_drain_timeout(&self, domain: &DomainName) -> bool {
        self.inner
            .domain_drain
            .forced_timeouts
            .remove(domain)
            .is_some()
    }

    /// Arms the observation of the next drain of `domain` that finds a node still holding work.
    pub fn observe_next_pending_domain_drain(&self, domain: DomainName) {
        self.inner
            .domain_drain
            .pending_observations
            .insert(domain, Arc::new(TestPause::default()));
    }

    /// Waits until a drain of `domain` found a node still holding work, after the scenario armed
    /// the observation.
    pub async fn wait_for_pending_domain_drain(&self, domain: &DomainName) {
        let Some(observation) = self
            .inner
            .domain_drain
            .pending_observations
            .get(domain)
            .map(|observation| observation.value().clone())
        else {
            panic!("the scenario did not arm the domain drain observation for {domain}");
        };
        observation.wait_until_reached().await;
        self.inner.domain_drain.pending_observations.remove(domain);
    }

    /// Counts one question the owner of `domain`'s stop asked one of its nodes.
    pub(crate) fn record_stop_question(&self, domain: &DomainName) {
        let mut asked = self
            .inner
            .domain_drain
            .stop_questions
            .entry(domain.clone())
            .or_default();
        *asked = asked
            .checked_add(1)
            .assured("a scenario's stop asks far fewer questions than a u64 counts");
    }

    /// The questions the owner of `domain`'s stop asked its nodes so far.
    pub fn stop_questions(&self, domain: &DomainName) -> u64 {
        match self.inner.domain_drain.stop_questions.get(domain) {
            Some(asked) => *asked.value(),
            None => 0,
        }
    }

    /// Records that a drain of `domain` found a node still holding work.
    pub(crate) fn record_pending_domain_drain(&self, domain: &DomainName) {
        if let Some(observation) = self
            .inner
            .domain_drain
            .pending_observations
            .get(domain)
            .map(|observation| observation.value().clone())
        {
            observation.reach();
        }
    }

    /// Holds the next `question` about `domain` that `node` receives, until the test releases it.
    pub fn pause_domain_question_on(
        &self,
        node: ClusterNodeName,
        domain: DomainName,
        question: HeldDomainQuestion,
    ) {
        self.inner.domain_drain.held_questions.insert(
            HeldQuestionKey {
                node,
                domain,
                question,
            },
            Arc::new(TestPause::default()),
        );
    }

    pub async fn wait_for_domain_question_pause(
        &self,
        node: &ClusterNodeName,
        domain: &DomainName,
        question: HeldDomainQuestion,
    ) {
        self.domain_question_pause(node, domain, question)
            .assured("the test armed the question's pause before waiting for it")
            .wait_until_reached()
            .await;
    }

    pub fn release_domain_question_pause(
        &self,
        node: &ClusterNodeName,
        domain: &DomainName,
        question: HeldDomainQuestion,
    ) {
        if let Some((_, pause)) = self
            .inner
            .domain_drain
            .held_questions
            .remove(&HeldQuestionKey {
                node: node.clone(),
                domain: domain.clone(),
                question,
            })
        {
            pause.release();
        }
    }

    pub(crate) async fn pause_domain_question_if_armed(
        &self,
        node: &ClusterNodeName,
        domain: &DomainName,
        question: HeldDomainQuestion,
    ) {
        if let Some(pause) = self.domain_question_pause(node, domain, question) {
            pause.reach();
            pause.wait_until_released().await;
        }
    }

    fn domain_question_pause(
        &self,
        node: &ClusterNodeName,
        domain: &DomainName,
        question: HeldDomainQuestion,
    ) -> Option<Arc<TestPause>> {
        self.inner
            .domain_drain
            .held_questions
            .get(&HeldQuestionKey {
                node: node.clone(),
                domain: domain.clone(),
                question,
            })
            .map(|entry| entry.value().clone())
    }
}
