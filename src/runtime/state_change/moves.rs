//! Which keys of its unit a page visits while keys move between the units of the graph node, and
//! what the units that held them outside their partition did with them.
//!
//! Layer: data plane.
//! - **Owns.** Whether a page visits the keys its unit is the place of or the keys it holds for
//!   other units, and the visits of holding units in the order of their keys, so a page finds those
//!   of one key.
//! - **Depends on.** Branch keys and their fingerprints, and the rule by which a change reaches a
//!   key once.
//! - **Must not know.** What state a key has, how a unit claims or releases it, how a page finds
//!   its keys, or who asked for the change.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_branches::{ClaimOrigin, KeyVisits, VisitedInHolder};
use nervix_interconnect::state_change::HolderVisit;
use nervix_primitives::sync::Arc;
use sorted_vec::SortedVec;

use crate::runtime::BranchKey;

/// Which keys of its unit a page visits.
#[derive(Clone)]
pub(in crate::runtime) enum VisitedKeys {
    /// The keys the current partition count places in the unit, with what the units that held keys
    /// of the page's range did with them.
    Placed(Arc<RangeVisits>),
    /// The keys the unit still holds for the units the current partition count places them in.
    Misplaced,
}

impl VisitedKeys {
    /// Whether a visit in a unit that held `key` outside its partition counted the branch.
    pub(super) fn counted(&self, key: &Option<BranchKey>) -> bool {
        match self {
            Self::Placed(visits) => visits.of_key(key).settled(),
            Self::Misplaced => false,
        }
    }
}

/// What the units that held keys outside their partition did with the keys of one range.
#[derive(Default)]
pub(crate) struct RangeVisits {
    visits: SortedVec<VisitedInHolder>,
}

impl RangeVisits {
    pub(crate) fn of(visits: &[HolderVisit]) -> Self {
        let mut keys = Vec::with_capacity(visits.iter().map(|visit| visit.keys.len()).sum());
        for HolderVisit {
            holder,
            start,
            keys: visited,
        } in visits
        {
            let at = ClaimOrigin {
                holder: *holder,
                start: *start,
            };
            keys.extend(visited.iter().map(|key| VisitedInHolder {
                fingerprint: key.fingerprint,
                at,
                visit: key.visit,
            }));
        }
        Self {
            visits: SortedVec::from_unsorted(keys),
        }
    }

    /// The visits of `key` in all units.
    pub(super) fn of_key(&self, key: &Option<BranchKey>) -> KeyVisits<'_> {
        KeyVisits::new(self.visited(key))
    }

    fn visited(&self, key: &Option<BranchKey>) -> &[VisitedInHolder] {
        let Some(key) = key else {
            return &[];
        };
        if self.visits.is_empty() {
            return &[];
        }
        let fingerprint = key.fingerprint();
        let begin = self
            .visits
            .partition_point(|visit| visit.fingerprint < fingerprint);
        let end = self
            .visits
            .partition_point(|visit| visit.fingerprint <= fingerprint);
        &self.visits[begin..end]
    }
}

#[cfg(test)]
#[path = "moves_tests.rs"]
mod tests;
