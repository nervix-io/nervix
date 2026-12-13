//! A leader's refusal of the ends of a domain's recorded moves, for public move scenarios.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** How many of the next proposals that end a domain's recorded moves the leader
//!   refuses, the way a leader whose lease lapsed refuses a write, and how many it refused.
//! - **Depends on.** Vocabulary identities and the shared test injector.
//! - **Must not know.** How a move ends, which run ends it or how a refusal is answered.

use ahash::RandomState;
use meticulous::OptionExt as _;
use nervix_models::DomainName;
use nervix_primitives::collections::DashMap;

use super::FaultInjection;

/// The refusals a scenario armed for one domain's move ends.
#[derive(Debug, Default, Clone, Copy)]
struct ArmedRefusals {
    /// How many of the next ends are still to be refused.
    remaining: u64,
    /// How many ends were refused.
    delivered: u64,
}

/// The refusals armed for the ends of each domain's recorded moves.
#[derive(Debug, Default)]
pub(super) struct MoveEndRefusals(DashMap<DomainName, ArmedRefusals, RandomState>);

impl FaultInjection {
    /// Makes the leader refuse the next `count` proposals that end a recorded move in `domain` the
    /// way a leader whose lease lapsed refuses a write: before appending it, and without naming a
    /// leader.
    pub fn refuse_next_move_ends(&self, domain: DomainName, count: u64) {
        self.inner.refused_move_ends.0.insert(
            domain,
            ArmedRefusals {
                remaining: count,
                delivered: 0,
            },
        );
    }

    /// How many proposals that end a recorded move in `domain` met a refusal a scenario armed.
    pub fn move_end_refusals_delivered(&self, domain: &DomainName) -> u64 {
        match self.inner.refused_move_ends.0.get(domain) {
            Some(armed) => armed.delivered,
            None => 0,
        }
    }

    /// Whether the proposal about to end a recorded move in `domain` meets a refusal a scenario
    /// armed, which uses it up.
    pub(crate) fn take_move_end_refusal(&self, domain: &DomainName) -> bool {
        let Some(mut armed) = self.inner.refused_move_ends.0.get_mut(domain) else {
            return false;
        };
        let Some(remaining) = armed.remaining.checked_sub(1) else {
            return false;
        };
        armed.remaining = remaining;
        armed.delivered = armed
            .delivered
            .checked_add(1)
            .assured("a scenario arms fewer refusals than a u64 counts");
        true
    }
}
