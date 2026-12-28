//! Examples of the lifetime rule at the boundaries a reader looks for first.
//!
//! Layer: test harness.
//! - **Owns.** Examples of each decision of the lifetime rule: the branch's own state, a later and
//!   an earlier lifetime's, state that names no lifetime, and both extremes of a lifetime number.
//!   The bounds of the numbers each partition epoch has for its lifetimes.
//! - **Depends on.** The production lifetime rule and numbering.
//! - **Must not know.** Any state kind or where the rule is applied.

use std::num::NonZeroU64;

use meticulous::OptionExt as _;
use nervix_models::{InheritedCopyStanding, PartitionEpochNumber};

use super::{
    BranchLifetime, EpochLifetimes, PublishedLifetime, StateOpening, StateRemoval,
    inherited_copy_standing,
};

/// The lifetime a partition numbered `incarnation`.
fn lifetime(incarnation: u64) -> BranchLifetime {
    BranchLifetime::new(Some(incarnation))
}

/// Unparametrized work, and state that names no lifetime.
const NONE: BranchLifetime = BranchLifetime::new(None);

#[test]
fn a_branch_continues_from_the_state_its_own_lifetime_published() {
    for incarnation in [0, 5, u64::MAX] {
        let own = lifetime(incarnation);
        assert_eq!(own.sees(own), PublishedLifetime::Own);
        assert_eq!(own.opening(own), StateOpening::Continue);
        assert_eq!(own.beginning(own), StateOpening::Continue);
        assert_eq!(own.removal(own), StateRemoval::Withdraw);
    }
    assert_eq!(NONE.opening(NONE), StateOpening::Continue);
    assert_eq!(NONE.beginning(NONE), StateOpening::Continue);
}

/// A unit restored from a list of branches older than acme's present lifetime, 5, opens the lifetime
/// that the present one replaced, 4, and its partition then removes it. Neither touches what the
/// present lifetime saved.
#[test]
fn a_branch_restored_from_a_stale_list_leaves_the_present_lifetimes_state() {
    assert_eq!(lifetime(4).sees(lifetime(5)), PublishedLifetime::Later);
    assert_eq!(lifetime(4).opening(lifetime(5)), StateOpening::Leave);
    assert_eq!(lifetime(4).removal(lifetime(5)), StateRemoval::Leave);
    assert_eq!(lifetime(0).opening(lifetime(u64::MAX)), StateOpening::Leave);
    assert_eq!(
        lifetime(u64::MAX - 1).removal(lifetime(u64::MAX)),
        StateRemoval::Leave
    );
}

/// A crash between a removal and its last write, or a replica copied before the removal, leaves an
/// earlier lifetime's state for the key's next branch to find. It is withdrawn.
#[test]
fn a_branch_withdraws_the_state_an_earlier_lifetime_left() {
    assert_eq!(lifetime(5).sees(lifetime(4)), PublishedLifetime::Other);
    assert_eq!(lifetime(5).opening(lifetime(4)), StateOpening::Withdraw);
    assert_eq!(lifetime(5).removal(lifetime(4)), StateRemoval::Withdraw);
    assert_eq!(
        lifetime(u64::MAX).opening(lifetime(0)),
        StateOpening::Withdraw
    );
}

/// A partition that lost its list numbers its branches anew, so a branch it has just created
/// withdraws whatever another lifetime published, a higher number included.
#[test]
fn a_branch_its_partition_creates_withdraws_every_other_lifetimes_state() {
    assert_eq!(lifetime(4).beginning(lifetime(5)), StateOpening::Withdraw);
    assert_eq!(lifetime(5).beginning(lifetime(4)), StateOpening::Withdraw);
    assert_eq!(lifetime(5).beginning(NONE), StateOpening::Withdraw);
    assert_eq!(
        lifetime(0).beginning(lifetime(u64::MAX)),
        StateOpening::Withdraw
    );
}

#[test]
fn state_that_names_no_lifetime_is_no_lifetimes_own() {
    assert_eq!(lifetime(5).sees(NONE), PublishedLifetime::Other);
    assert_eq!(NONE.sees(lifetime(5)), PublishedLifetime::Other);
    assert_eq!(lifetime(5).opening(NONE), StateOpening::Withdraw);
    assert_eq!(lifetime(5).removal(NONE), StateRemoval::Withdraw);
    assert_eq!(NONE.opening(lifetime(5)), StateOpening::Withdraw);
}

fn lifetimes_of(epoch: u64) -> EpochLifetimes {
    let number = NonZeroU64::new(epoch).assured("the test epochs are numbered from one");
    EpochLifetimes::of(PartitionEpochNumber::new(number))
}

/// A partition numbers from 1 before its first change, and goes on counting while it records
/// activity. A lifetime that begins during a change comes after all of that.
#[test]
fn a_lifetime_that_begins_during_a_change_is_numbered_above_every_earlier_one() {
    assert_eq!(lifetimes_of(1).first(), 0);
    for (earlier, later) in [(1, 2), (2, 3), (7, 8), (65_535, 65_536)] {
        let earlier = lifetimes_of(earlier);
        let later = lifetimes_of(later);
        let last_of_earlier = later.first() - 1;
        assert_eq!(later.first() - earlier.first(), 1 << 48);
        assert!(earlier.include(last_of_earlier));
        assert!(!later.include(last_of_earlier));
        assert!(!later.include(earlier.first()));
        assert!(later.include(later.first()));
        assert!(later.include(u64::MAX));
    }
}

/// The numbers run out after 2^16 epochs. Every later epoch takes those of the last one, which leave
/// as much room to count as those of any other.
#[test]
fn an_epoch_beyond_the_numbered_ones_begins_with_the_numbers_of_the_last_one() {
    let last = lifetimes_of(65_536);
    assert_eq!(last.first(), u64::MAX - ((1 << 48) - 1));
    assert_eq!(lifetimes_of(65_537), last);
    assert_eq!(lifetimes_of(u64::MAX), last);
}

#[test]
fn inherited_copy_standing_distinguishes_claimed_begun_and_retained_copies() {
    let first = PartitionEpochNumber::FIRST;
    let second = first.next();
    let third = second.next();
    let epoch2_fresh = EpochLifetimes::of(second).first();

    // Without an inherited origin, standing defaults to Retained.
    assert_eq!(
        inherited_copy_standing(None, epoch2_fresh, Some(second)),
        InheritedCopyStanding::Retained
    );

    // Case A after growth #1 (epoch 2): the new partition claimed the epoch-1 branch, while the
    // former partition began a fresh branch numbered in epoch 2.
    let claimed = inherited_copy_standing(Some(second), 1, Some(second));
    let begun = inherited_copy_standing(Some(second), epoch2_fresh, None);
    assert_eq!(claimed, InheritedCopyStanding::Claimed);
    assert_eq!(begun, InheritedCopyStanding::Begun);
    assert!(claimed > begun);

    // Case B after growth #1 (epoch 2): the former partition retained its epoch-1 branch in place,
    // while the new partition began a fresh branch numbered in epoch 2.
    let retained = inherited_copy_standing(Some(second), 1, None);
    assert_eq!(retained, InheritedCopyStanding::Retained);
    assert!(begun > retained);

    // A branch claimed in epoch 2 that stays in place when epoch 3 confirms it drops to Retained.
    assert_eq!(
        inherited_copy_standing(Some(third), 1, Some(second)),
        InheritedCopyStanding::Retained
    );

    // In epoch 1 every branch began in epoch 1.
    assert_eq!(
        inherited_copy_standing(Some(first), 1, None),
        InheritedCopyStanding::Begun
    );
}
