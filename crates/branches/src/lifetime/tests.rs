//! Examples of the lifetime rule at the boundaries a reader looks for first.
//!
//! Layer: test harness.
//! - **Owns.** Examples of each decision of the lifetime rule: the branch's own state, a later and
//!   an earlier lifetime's, state that names no lifetime, and both extremes of a lifetime number.
//! - **Depends on.** The production lifetime rule.
//! - **Must not know.** Any state kind or where the rule is applied.

use super::{BranchLifetime, PublishedLifetime, StateOpening, StateRemoval};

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
