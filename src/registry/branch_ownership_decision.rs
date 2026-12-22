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
    ReleaseForClaim,
    ForgetAfterClaim,
}

/// The synchronous membership choice made before the owner changes its registry or publishes a
/// table revision. A repeated release of an already released key keeps that same lifetime.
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
        BranchLifetimeIntent::ReleaseForClaim if released => BranchLifetimeDecision::Keep,
        BranchLifetimeIntent::ReleaseForClaim => BranchLifetimeDecision::Release,
        BranchLifetimeIntent::ForgetAfterClaim => BranchLifetimeDecision::Remove,
    }
}

/// Decide from one partition's registry only. The registry's front key is its least recent one.
/// The inputs are a value snapshot; this function neither mutates the registry nor waits.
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

    #[test]
    fn a_claim_releases_once_and_only_forget_removes_its_held_branch() {
        assert_eq!(
            decide_branch_lifetime(true, false, BranchLifetimeIntent::ReleaseForClaim),
            BranchLifetimeDecision::Release
        );
        assert_eq!(
            decide_branch_lifetime(true, true, BranchLifetimeIntent::ReleaseForClaim),
            BranchLifetimeDecision::Keep
        );
        assert_eq!(
            decide_branch_lifetime(true, true, BranchLifetimeIntent::ForgetAfterClaim),
            BranchLifetimeDecision::Remove
        );
        assert_eq!(
            decide_branch_lifetime(false, false, BranchLifetimeIntent::ForgetAfterClaim),
            BranchLifetimeDecision::Keep
        );
    }
}
