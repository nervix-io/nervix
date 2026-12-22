//! When an owner offers a branch lifecycle to its replicas because a branch appeared.
//!
//! Layer: data plane.
//!
//! - **Owns.** Whether an owner, a processor unit or a parametrizer partition, owes its replicas
//!   the lifecycle that names a branch which appeared, and the earliest moment it offers it.
//! - **Depends on.** A count of the branches that entered the owner, whom an offer of its
//!   lifecycle reaches, and monotonic time.
//! - **Must not know.** What a lifecycle holds, how it is stored or reaches a replica, Plexus text
//!   or placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;
use crate::runtime::state_replication::LifecycleAudience;

/// The offers of an owner's branch lifecycle that its new branches ask for.
///
/// A replica takes a branch's state, and a promoted replica continues a branch, only once the
/// lifecycle it holds names the branch, so the owner offers its lifecycle when a branch appears
/// rather than leaving the branch to the next lifecycle snapshot. An offer names every branch of
/// the owner, so the owner makes at most one every publication interval: the first branch that
/// appears is offered at once, and the branches that appear within an interval of an offer share
/// the next one. An owner that owes no offer holds no timer, and one without a replica waits until
/// an assignment gives it one. The owner stores each lifecycle it offers, as its periodic snapshot
/// does, so a revision it offered is never one it could reuse after a restart.
pub(in crate::runtime) struct LifecycleOffers {
    /// How many branches had entered the owner when it last offered a lifecycle to its replicas.
    /// It owes them an offer while more have.
    named: u64,
    /// What the owner owes its replicas.
    owed: OwedOffer,
    /// The earliest moment of the next offer, once the owner made one.
    spacing: Option<Instant>,
}

/// What an owner owes its replicas for the branches that appeared.
enum OwedOffer {
    /// Nothing, as far as the owner looked: it looks again once a branch appears.
    Nothing,
    /// The lifecycle that names the branches, once this report says the owner has a replica.
    OnceReplicated(oneshot::Receiver<()>),
    /// The lifecycle that names the branches, at this moment.
    At(Instant),
    /// Nothing more: the runtime stopped reporting replicas, which it does only as it stops.
    RuntimeStopping,
}

impl LifecycleOffers {
    pub(in crate::runtime) fn new() -> Self {
        Self {
            named: 0,
            owed: OwedOffer::Nothing,
            spacing: None,
        }
    }

    /// Whether the owner has to learn whom an offer would reach before it follows the `entered`
    /// branches that entered it so far: more entered than it last named, and it owes no offer yet.
    /// It asks once for each offer it comes to owe, and again once it has its first replica, so an
    /// owner whose branches do not change asks nothing.
    pub(in crate::runtime) fn asks_audience(&self, entered: u64) -> bool {
        entered != self.named && matches!(&self.owed, OwedOffer::Nothing)
    }

    /// Follow the `entered` branches that entered the owner so far, given `audience`, whom an offer
    /// would reach now, which the owner learns when [`Self::asks_audience`] says it has to.
    pub(in crate::runtime) fn follow(&mut self, entered: u64, audience: LifecycleAudience) {
        if !self.asks_audience(entered) {
            return;
        }
        match audience {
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

    /// When the owner makes the offer it owes, or nothing while it owes none it can make.
    pub(in crate::runtime) fn due(&self) -> Option<Instant> {
        match &self.owed {
            OwedOffer::At(due) => Some(*due),
            OwedOffer::Nothing | OwedOffer::OnceReplicated(_) | OwedOffer::RuntimeStopping => None,
        }
    }

    /// Whether the offer the owner owes is due now.
    pub(in crate::runtime) fn is_due(&self) -> bool {
        match self.due() {
            Some(due) => Instant::now() >= due,
            None => false,
        }
    }

    /// The owner offered a lifecycle naming each of the `entered` branches that entered it so far,
    /// as an offer or as a lifecycle snapshot. Its next offer comes no sooner than `interval`, the
    /// publication interval, from now.
    pub(in crate::runtime) fn published(&mut self, entered: u64, interval: Duration) {
        let spacing = Instant::now() + interval;
        self.settle(entered, spacing);
    }

    /// The owner resumed the lifecycle that names each of the `entered` branches it restored. Its
    /// replicas read that lifecycle themselves when they start, so nothing is owed for it.
    pub(in crate::runtime) fn resumed(&mut self, entered: u64) {
        self.named = entered;
        self.owed = OwedOffer::Nothing;
    }

    /// Whether the owner owes an offer and has no replica to make it to.
    pub(in crate::runtime) fn awaits_replica(&self) -> bool {
        matches!(&self.owed, OwedOffer::OnceReplicated(_))
    }

    /// Wait until an assignment gives the owner its first replica, after which [`Self::follow`]
    /// looks whom the owed offer reaches again. An owner that awaits none waits for ever.
    pub(in crate::runtime) async fn until_replicated(&mut self) {
        let OwedOffer::OnceReplicated(report) = &mut self.owed else {
            return std::future::pending().await;
        };
        self.owed = match report.await {
            Ok(()) => OwedOffer::Nothing,
            Err(_) => OwedOffer::RuntimeStopping,
        };
    }

    /// The owner offered a lifecycle naming each of the `entered` branches that entered it so far.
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
