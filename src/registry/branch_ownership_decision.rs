//! The synchronous choice a parametrizer partition makes when an entry point first sees a key.
//!
//! Layer: decisions.
//! - **Owns.** Choosing whether the key already has a branch and which branch leaves at capacity.
//! - **Depends on.** The partition's typed, read-only count and least-recent key.
//! - **Must not know.** Records, locks, interconnect, tasks, or another partition's registry.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "chooses one partition's branch transition")
)]

use std::num::NonZeroUsize;

use meticulous::OptionExt as _;

/// One admission decision. The caller publishes the chosen transition before a waiting entry
/// point advances its record. A later lifecycle rule may turn `retire` into a drain before removal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum BranchPlacementDecision<K> {
    Keep,
    Create { retire: Option<K> },
}

/// Which step of a claim asks the partition that holds a key about its branch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BranchLifetimeIntent {
    ReleaseForClaim {
        /// Whether the partition has held the branch outside its place since the count changed.
        outside_place: bool,
    },
    ForgetAfterClaim {
        /// Whether the partition has held the branch outside its place since the count changed.
        outside_place: bool,
    },
}

/// The synchronous membership choice made before the owner changes its registry or publishes a
/// table revision. A repeated release of an already released key keeps that same lifetime.
///
/// A release takes only a branch the partition holds outside its place. Any other is the
/// partition's own, and stays.
///
/// A forget takes a branch its claimant took over: one the partition released, or one it still
/// holds outside its place, since a restarted owner no longer knows what it released. A claimant
/// repeats a forget whose answer it never received. Any other branch of the key began here in the
/// meantime, and stays.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BranchLifetimeDecision {
    Keep,
    Release,
    Remove,
}

pub(crate) fn decide_branch_lifetime(
    present: bool,
    released: bool,
    intent: BranchLifetimeIntent,
) -> BranchLifetimeDecision {
    if !present {
        return BranchLifetimeDecision::Keep;
    }
    match intent {
        BranchLifetimeIntent::ReleaseForClaim { outside_place } if outside_place && !released => {
            BranchLifetimeDecision::Release
        }
        BranchLifetimeIntent::ForgetAfterClaim { outside_place } if released || outside_place => {
            BranchLifetimeDecision::Remove
        }
        BranchLifetimeIntent::ReleaseForClaim { .. }
        | BranchLifetimeIntent::ForgetAfterClaim { .. } => BranchLifetimeDecision::Keep,
    }
}

/// Decide from one partition's registry only. `least_recent` is the least recent of the branches
/// that count towards the limit. The inputs are a value snapshot; this function neither mutates the
/// registry nor waits.
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "clones only the selected key from the partition owner's value snapshot; the \
                  key's Clone implementation performs no external work"
    )
)]
pub(crate) fn decide_branch_placement<K: Clone>(
    present: bool,
    count: usize,
    limit: NonZeroUsize,
    least_recent: Option<&K>,
) -> BranchPlacementDecision<K> {
    if present {
        return BranchPlacementDecision::Keep;
    }
    BranchPlacementDecision::Create {
        retire: if count >= limit.get() {
            Some(
                least_recent
                    .verified("a full nonzero partition registry has a least recent key")
                    .clone(),
            )
        } else {
            None
        },
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use super::*;

    #[test]
    fn a_partition_never_selects_a_key_from_another_partition() {
        let two = NonZeroUsize::new(2).expect("positive limit");
        assert_eq!(
            decide_branch_placement(false, 1, two, Some(&"only-a")),
            BranchPlacementDecision::Create { retire: None },
        );
        assert_eq!(
            decide_branch_placement(false, 2, two, Some(&"oldest-a")),
            BranchPlacementDecision::Create {
                retire: Some("oldest-a"),
            },
        );
        assert_eq!(
            decide_branch_placement(true, 2, two, Some(&"oldest-a")),
            BranchPlacementDecision::Keep,
        );
    }

    /// Runs `check` for a branch in every state: whether the partition has it, whether it released it
    /// to a claimant, and whether it held it outside its place.
    fn in_every_state(check: impl Fn(bool, bool, bool)) {
        for present in [false, true] {
            for released in [false, true] {
                for outside_place in [false, true] {
                    check(present, released, outside_place);
                }
            }
        }
    }

    #[test]
    fn a_claim_takes_a_branch_held_outside_its_place_once() {
        in_every_state(|present, released, outside_place| {
            let decided = decide_branch_lifetime(
                present,
                released,
                BranchLifetimeIntent::ReleaseForClaim { outside_place },
            );
            let expected = if present && outside_place && !released {
                BranchLifetimeDecision::Release
            } else {
                BranchLifetimeDecision::Keep
            };
            assert_eq!(
                decided, expected,
                "present {present}, released {released}, outside its place {outside_place}"
            );
        });
    }

    #[test]
    fn a_forget_takes_only_a_branch_its_claimant_took_over() {
        in_every_state(|present, released, outside_place| {
            let forgotten = decide_branch_lifetime(
                present,
                released,
                BranchLifetimeIntent::ForgetAfterClaim { outside_place },
            );
            let expected = if present && (released || outside_place) {
                BranchLifetimeDecision::Remove
            } else {
                BranchLifetimeDecision::Keep
            };
            assert_eq!(
                forgotten, expected,
                "present {present}, released {released}, outside its place {outside_place}"
            );
        });
    }
}
