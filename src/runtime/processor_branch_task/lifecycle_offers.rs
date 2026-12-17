//! When a processor unit offers its branch lifecycle to its replicas because a branch appeared.
//!
//! Layer: data plane.
//!
//! - **Owns.** Whether a unit owes its replicas the lifecycle that names a branch which appeared,
//!   and the earliest moment it offers it.
//! - **Depends on.** How many branches entered the unit, whom an offer of its lifecycle reaches, and
//!   monotonic time.
//! - **Must not know.** What a lifecycle holds, how an offer reaches a replica, Plexus text or
//!   placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;
use crate::runtime::state_replication::LifecycleAudience;

/// The offers of a unit's branch lifecycle that its new branches ask for.
///
/// A replica installs a branch's state only once the lifecycle it holds names the branch, so the
/// unit offers its lifecycle when a branch appears rather than leaving the branch to the next
/// lifecycle snapshot. An offer names every branch of the unit, so the unit makes at most one every
/// publication interval: the first branch that appears is offered at once, and the branches that
/// appear within an interval of an offer share the next one. A unit that owes no offer holds no
/// timer, and one without a replica waits until an assignment gives it one.
pub(super) struct LifecycleOffers {
    /// How many branches had entered the unit when it last published a lifecycle to its replicas.
    /// It owes them an offer while more have.
    named: u64,
    /// What the unit owes its replicas.
    owed: OwedOffer,
    /// The earliest moment of the next offer, once the unit made one.
    spacing: Option<Instant>,
}

/// What a unit owes its replicas for the branches that appeared.
enum OwedOffer {
    /// Nothing, as far as the unit looked: it looks again once a branch appears.
    Nothing,
    /// The lifecycle that names the branches, once this report says the unit has a replica.
    OnceReplicated(oneshot::Receiver<()>),
    /// The lifecycle that names the branches, at this moment.
    At(Instant),
    /// Nothing more: the runtime stopped reporting replicas, which it does only as it stops.
    RuntimeStopping,
}

impl LifecycleOffers {
    pub(super) fn new() -> Self {
        Self {
            named: 0,
            owed: OwedOffer::Nothing,
            spacing: None,
        }
    }

    /// Offer the lifecycle of `instances` to the unit's replicas when the offer it owes them is due.
    /// Returns whether it made one.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "branches that appeared share one offer of their unit's lifecycle every \
                      publication interval"
        )
    )]
    pub(super) fn offer_due(
        &mut self,
        runtime: &Runtime,
        domain: &DomainName,
        template: &BranchTemplate,
        instances: &ProcessorBranches,
    ) -> bool {
        self.follow(instances.appearances(), || {
            match branch_lru_placement(runtime, domain, template) {
                Ok(placement) => runtime.lifecycle_audience(&placement),
                // Without the unit's published identity no branch of it can place the state it
                // would publish either.
                Err(_) => LifecycleAudience::NoPublishedState,
            }
        });
        let Some(due) = self.due() else {
            return false;
        };
        if Instant::now() < due {
            return false;
        }
        if let Err(error) = publish_branch_lru_snapshot(runtime, domain, template, instances) {
            // The next branch that appears, or the next lifecycle snapshot, names these branches.
            warn!(
                domain = domain.as_str(),
                processor = template.owner.node.identifier.as_str(),
                error = %format_args!("{error:#}"),
                "failed to offer new processor branches to their replicas"
            );
        }
        self.published(runtime, instances);
        true
    }

    /// The unit published the lifecycle of `instances`, as an offer or as a lifecycle snapshot.
    pub(super) fn published(&mut self, runtime: &Runtime, instances: &ProcessorBranches) {
        let spacing = Instant::now() + *runtime.inner.state_publication_interval.value();
        self.settle(instances.appearances(), spacing);
    }

    /// The unit resumed the lifecycle that names each of the `entered` branches it restored. Its
    /// replicas read that lifecycle themselves when they start, so nothing is owed for it.
    pub(super) fn resumed(&mut self, entered: u64) {
        self.named = entered;
        self.owed = OwedOffer::Nothing;
    }

    /// When the unit makes the offer it owes, or nothing while it owes none it can make.
    pub(super) fn due(&self) -> Option<Instant> {
        match &self.owed {
            OwedOffer::At(due) => Some(*due),
            OwedOffer::Nothing | OwedOffer::OnceReplicated(_) | OwedOffer::RuntimeStopping => None,
        }
    }

    /// Whether the unit owes an offer and has no replica to make it to.
    pub(super) fn awaits_replica(&self) -> bool {
        matches!(&self.owed, OwedOffer::OnceReplicated(_))
    }

    /// Wait until an assignment gives the unit its first replica, after which [`Self::follow`]
    /// looks whom the owed offer reaches again. A unit that awaits none waits for ever.
    pub(super) async fn until_replicated(&mut self) {
        let OwedOffer::OnceReplicated(report) = &mut self.owed else {
            return std::future::pending().await;
        };
        self.owed = match report.await {
            Ok(()) => OwedOffer::Nothing,
            Err(_) => OwedOffer::RuntimeStopping,
        };
    }

    /// Follow the branches that entered the unit, `entered` of them so far. `audience` is read once
    /// for each offer the unit comes to owe, and again once the unit has its first replica, so a
    /// unit whose branches do not change reads nothing.
    fn follow(&mut self, entered: u64, audience: impl FnOnce() -> LifecycleAudience) {
        if entered == self.named {
            return;
        }
        let OwedOffer::Nothing = &self.owed else {
            return;
        };
        match audience() {
            LifecycleAudience::NoPublishedState => self.named = entered,
            LifecycleAudience::NoReplica(report) => self.owed = OwedOffer::OnceReplicated(report),
            LifecycleAudience::Replicas => {
                let now = Instant::now();
                self.owed = OwedOffer::At(match self.spacing {
                    Some(spacing) => spacing.max(now),
                    None => now,
                });
            }
        }
    }

    /// The unit published a lifecycle naming each of the `entered` branches that entered it so far.
    /// When that is the offer it owed, its next one comes no sooner than `spacing`.
    fn settle(&mut self, entered: u64, spacing: Instant) {
        if entered == self.named {
            return;
        }
        self.named = entered;
        self.owed = OwedOffer::Nothing;
        self.spacing = Some(spacing);
    }
}

#[cfg(test)]
#[path = "lifecycle_offers_tests.rs"]
mod tests;
