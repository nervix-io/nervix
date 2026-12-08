//! Holds an ingestor in an entity hold for as long as a scenario keeps it there.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The entity hold a scenario arms for one ingestor, whether its ingestor's host
//!   engaged it, and its release.
//! - **Depends on.** Vocabulary identities.
//! - **Must not know.** Quiesce controls, quiesce decisions or how an ingestor reads.

#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "owns test ingestor holds and the turns at which their host applies them"
    )
)]

use nervix_models::DomainNodeRef;

use super::FaultInjection;

/// Where the entity hold a scenario armed for one ingestor stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum IngestorHoldState {
    /// The scenario holds the ingestor, and its host has not engaged the hold yet.
    Armed,
    /// The ingestor's host engaged the hold.
    Engaged,
    /// The scenario released the hold, and its host has not released it yet.
    Released,
}

/// What an ingestor's host does with the entity hold a scenario armed for it, at one turn of its
/// loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IngestorHoldTurn {
    /// Engage the entity hold on the ingestor's quiesce control.
    Engage,
    /// Release the entity hold the host engaged.
    Release,
}

impl FaultInjection {
    /// Holds `ingestor` in an entity hold, which its host engages at the next turn of its loop,
    /// the ingestor's first turn included when it has not started yet.
    pub fn hold_ingestor(&self, ingestor: DomainNodeRef) {
        self.inner
            .ingestor_holds
            .insert(ingestor, IngestorHoldState::Armed);
    }

    /// Releases the entity hold of `ingestor`, which its host releases at the next turn of its
    /// loop.
    pub fn release_ingestor_hold(&self, ingestor: &DomainNodeRef) {
        if let Some(mut state) = self.inner.ingestor_holds.get_mut(ingestor) {
            *state = IngestorHoldState::Released;
        }
    }

    /// What the host of `ingestor` does with its entity hold at this turn of its loop, if anything.
    /// Each change is handed out once: an engaged hold stays engaged until it is released, and a
    /// released one is forgotten.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the ingestor's host applies the one entity hold a scenario armed for it",
            key = "one test ingestor",
            bound = "one keyed update, then at most one keyed removal after its guard ends; no \
                     guard survives the synchronous turn"
        )
    )]
    pub(crate) fn ingestor_hold_turn(&self, ingestor: &DomainNodeRef) -> Option<IngestorHoldTurn> {
        let mut state = self.inner.ingestor_holds.get_mut(ingestor)?;
        match *state {
            IngestorHoldState::Armed => {
                *state = IngestorHoldState::Engaged;
                Some(IngestorHoldTurn::Engage)
            }
            IngestorHoldState::Engaged => None,
            IngestorHoldState::Released => {
                drop(state);
                self.inner.ingestor_holds.remove(ingestor);
                Some(IngestorHoldTurn::Release)
            }
        }
    }
}
