//! Counts of the changes to the recorded node loss verdicts that this node's loss judge proposed.
//!
//! Layer: infrastructure.
//! - **Owns.** The node-local Prometheus series counting the loss judge's proposals, by the change
//!   proposed and how consensus answered it.
//! - **Depends on.** Metrics registration.
//! - **Must not know.** Probes, consensus, what a verdict moves or why a proposal was refused.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the infrastructure boundary declared above")
)]

use meticulous::ResultExt as _;
use prometheus::{IntCounterVec, Opts, Registry};
use strum::{AsRefStr, EnumIter, IntoEnumIterator as _};

/// The change to a recorded verdict that the loss judge proposed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, AsRefStr, EnumIter)]
#[strum(serialize_all = "snake_case")]
pub(crate) enum NodeLossRuling {
    /// That a member's recorded run is lost.
    Record,
    /// The withdrawal of that verdict.
    Withdraw,
}

/// How consensus answered one proposal of the loss judge.
#[derive(Debug, Clone, Copy, PartialEq, Eq, AsRefStr, EnumIter)]
#[strum(serialize_all = "snake_case")]
pub(crate) enum NodeLossProposalOutcome {
    /// The recorded verdicts now stand as the proposal ruled.
    Applied,
    /// Consensus took nothing of the proposal.
    Refused,
}

#[derive(Debug, Clone)]
pub(super) struct NodeLossMetrics {
    proposals: IntCounterVec,
}

impl NodeLossMetrics {
    pub(super) fn register(registry: &Registry) -> Self {
        let proposals = IntCounterVec::new(
            Opts::new(
                "nervix_control_plane_node_loss_proposals_total",
                "Changes to the recorded node loss verdicts that this node's loss judge proposed \
                 while it led, by ruling and by how consensus answered; after a refusal that only \
                 consensus can clear, the judge proposes again only once this node can write or \
                 leadership or membership changes.",
            ),
            &["ruling", "outcome"],
        )
        .assured("fixed metric and label names are valid");
        registry
            .register(Box::new(proposals.clone()))
            .assured("node loss metrics are registered once with a distinct fixed name");
        for ruling in NodeLossRuling::iter() {
            for outcome in NodeLossProposalOutcome::iter() {
                // Every series exists from startup, so a node that never proposed reports zero.
                proposals
                    .with_label_values(&[ruling.as_ref(), outcome.as_ref()])
                    .reset();
            }
        }
        Self { proposals }
    }

    pub(super) fn record(&self, ruling: NodeLossRuling, outcome: NodeLossProposalOutcome) {
        self.proposals
            .with_label_values(&[ruling.as_ref(), outcome.as_ref()])
            .inc();
    }
}
