//! Test observations of a coordinator's domain drain.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** A scenario's observation that the drain of a paused domain, or of a backup cut,
//!   found some node still holding work, the drain of a paused domain a scenario forces to time out
//!   and the execution each such timeout refuses, and the questions of those drains, and of a
//!   drop's report, that a test holds on one node as they arrive.
//! - **Depends on.** Vocabulary identities, the durable domain mutation owner, the drain exchange's
//!   questions and the shared test pause.
//! - **Must not know.** Domain pauses, backup cuts or the runtime.

#![cfg_attr(
    nervix_lint,
    nervix::context(outside, reason = "owns test observations of domain drains")
)]

use ahash::RandomState;
use meticulous::OptionExt as _;
use nervix_consensus::DomainMutationOwner;
use nervix_interconnect::{DrainWatch, backup::BackupCutDrainStep};
use nervix_models::{ClusterNodeName, DomainName};
use nervix_primitives::collections::{DashMap, dash_map::Entry};

use super::{Arc, FaultInjection, TestPause};

/// Test observations at the domain drain boundary.
#[derive(Debug, Default)]
pub(super) struct DomainDrainFaults {
    /// A scenario's observation that a domain drain found work still held on some node.
    pending_observations: DashMap<DomainName, Arc<TestPause>, RandomState>,
    /// Questions a test holds on one node as they arrive, until it releases them.
    held_questions: DashMap<HeldQuestionKey, Arc<TestPause>, RandomState>,
    /// Timeouts a drain meets after the durable domain pause engaged. Each keeps refusing the
    /// domain's drain while the execution that first met it owns the domain's mutation.
    forced_timeouts: DashMap<DomainName, ForcedDomainDrainTimeout, RandomState>,
}

/// A forced timeout of the drain of one paused domain.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ForcedDomainDrainTimeout {
    /// No drain of the domain has met the timeout yet.
    Armed,
    /// A drain met the timeout while this durable execution owned the domain's mutation, so the
    /// timeout refuses the domain's drain whenever the execution drains it, until the execution no
    /// longer owns the domain.
    Refusing(DomainMutationOwner),
}

/// A question a coordinator asks a node about a whole domain, which a test can hold on the node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HeldDomainQuestion {
    PausedDomain,
    BackupCut(BackupCutDrainStep),
    DropReport,
    /// The leader's question about the units of a partition transition the node runs.
    PartitionTransition,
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
            DrainWatch::PartitionTransition(_) => Some(Self::PartitionTransition),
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
    ///
    /// When a durable execution owns the domain's mutation at the refused drain, the timeout
    /// refuses the domain's drain whenever that execution drains it, until another execution or
    /// none owns the domain. An execution whose refusal was never recorded runs again under its
    /// reference, on a new leader or after a retry, and meets the same refusal. A drain that no
    /// execution owns meets the timeout once.
    pub fn force_next_domain_drain_timeout(&self, domain: DomainName) {
        self.inner
            .domain_drain
            .forced_timeouts
            .insert(domain, ForcedDomainDrainTimeout::Armed);
    }

    /// Whether a forced timeout waits for or refuses a drain of `domain`, so that a coordinator
    /// looks the domain's mutation owner up only then.
    pub(crate) fn domain_drain_timeout_is_forced(&self, domain: &DomainName) -> bool {
        self.inner.domain_drain.forced_timeouts.contains_key(domain)
    }

    /// Whether the drain of the paused `domain`, whose mutation `owner` holds if any execution
    /// does, meets a forced timeout. Consumed only where a coordinator begins that drain.
    pub(crate) fn take_forced_domain_drain_timeout(
        &self,
        domain: &DomainName,
        owner: Option<&DomainMutationOwner>,
    ) -> bool {
        let Entry::Occupied(mut timeout) = self
            .inner
            .domain_drain
            .forced_timeouts
            .entry(domain.clone())
        else {
            return false;
        };
        match (timeout.get(), owner) {
            (ForcedDomainDrainTimeout::Armed, Some(owner)) => {
                timeout.insert(ForcedDomainDrainTimeout::Refusing(owner.clone()));
                true
            }
            (ForcedDomainDrainTimeout::Armed, None) => {
                timeout.remove();
                true
            }
            (ForcedDomainDrainTimeout::Refusing(refused), Some(owner)) if refused == owner => true,
            (ForcedDomainDrainTimeout::Refusing(_), _) => {
                timeout.remove();
                false
            }
        }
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
