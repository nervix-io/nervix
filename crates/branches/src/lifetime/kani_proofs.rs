//! Full-width proofs of the rule by which the state a branch keeps follows the lifetimes of its key.
//!
//! Layer: test harness.
//!
//! - **Owns.** The claims of the lifetime rule over every pair of optional `u64` lifetimes: which
//!   state a branch continues from, which it leaves to a later lifetime and which it withdraws.
//! - **Depends on.** The production lifetime rule.
//! - **Must not know.** Any state kind, or where the rule is applied.

use super::{BranchLifetime, PublishedLifetime, StateOpening, StateRemoval};

/// The lifetime of one branch and the lifetime of the state it finds, each any `u64` or none.
struct LifetimeCase {
    branch: Option<u64>,
    published: Option<u64>,
}

impl LifetimeCase {
    fn symbolic() -> Self {
        Self {
            branch: kani::any(),
            published: kani::any(),
        }
    }

    fn branch(&self) -> BranchLifetime {
        BranchLifetime::new(self.branch)
    }

    fn published(&self) -> BranchLifetime {
        BranchLifetime::new(self.published)
    }

    /// The state is the branch's own: both name the same lifetime, or neither names one.
    fn own(&self) -> bool {
        self.branch == self.published
    }

    /// Both name a lifetime, and the state's began after the branch's, compared widened.
    fn later(&self) -> bool {
        match (self.branch, self.published) {
            (Some(branch), Some(published)) => u128::from(published) > u128::from(branch),
            _ => false,
        }
    }

    /// Both name a lifetime, and the state's began before the branch's, compared widened.
    fn earlier(&self) -> bool {
        match (self.branch, self.published) {
            (Some(branch), Some(published)) => u128::from(published) < u128::from(branch),
            _ => false,
        }
    }

    /// Both name a lifetime, `distance` apart in the direction the sign gives.
    fn apart(&self, distance: i128) -> bool {
        match (self.branch, self.published) {
            (Some(branch), Some(published)) => {
                i128::from(published) - i128::from(branch) == distance
            }
            _ => false,
        }
    }
}

/// A branch continues from state exactly when its own lifetime published it, both as it opens its
/// state and once its partition has just created it.
#[kani::proof]
fn a_branch_continues_only_from_its_own_lifetime() {
    let case = LifetimeCase::symbolic();
    let branch = case.branch();
    let published = case.published();
    assert_eq!(branch.sees(published) == PublishedLifetime::Own, case.own());
    assert_eq!(
        branch.opening(published) == StateOpening::Continue,
        case.own()
    );
    assert_eq!(
        branch.beginning(published) == StateOpening::Continue,
        case.own()
    );
    kani::cover!(
        case.own() && case.branch == Some(u64::MAX),
        "the last lifetime continues from its own state"
    );
    kani::cover!(
        case.own() && case.branch.is_none(),
        "unparametrized work continues from its own state"
    );
    kani::cover!(
        case.apart(1),
        "the next lifetime's state is not the branch's own"
    );
    kani::cover!(
        case.branch.is_some() && case.published.is_none(),
        "state that names no lifetime is not a branch's own"
    );
}

/// Neither opening nor removing a branch touches state a later lifetime of its key published, and
/// both withdraw the state of every lifetime that is neither the branch's own nor a later one.
#[kani::proof]
fn a_later_lifetimes_state_is_left_and_every_other_withdrawn() {
    let case = LifetimeCase::symbolic();
    let branch = case.branch();
    let published = case.published();
    assert_eq!(
        branch.sees(published) == PublishedLifetime::Later,
        case.later()
    );
    assert_eq!(
        branch.opening(published) == StateOpening::Leave,
        case.later()
    );
    assert_eq!(
        branch.removal(published) == StateRemoval::Leave,
        case.later()
    );
    if case.earlier() {
        assert_eq!(branch.opening(published), StateOpening::Withdraw);
        assert_eq!(branch.removal(published), StateRemoval::Withdraw);
    }
    if !case.own() && !case.later() {
        assert_eq!(branch.opening(published), StateOpening::Withdraw);
        assert_eq!(branch.removal(published), StateRemoval::Withdraw);
    }
    if case.own() {
        assert_eq!(branch.removal(published), StateRemoval::Withdraw);
    }
    kani::cover!(case.apart(1), "the next lifetime's state is left");
    kani::cover!(case.apart(-1), "the previous lifetime's state is withdrawn");
    kani::cover!(
        case.branch == Some(0) && case.published == Some(u64::MAX),
        "the last lifetime's state is left by the first"
    );
    kani::cover!(
        case.branch == Some(u64::MAX) && case.published == Some(0),
        "the first lifetime's state is withdrawn by the last"
    );
    kani::cover!(
        case.branch.is_some() && case.published.is_none(),
        "a removed branch whose key holds no lifetime's state withdraws it"
    );
}

/// A branch its partition has just created withdraws the state of every other lifetime of its key,
/// a later one included, and never leaves any.
#[kani::proof]
fn a_created_branch_withdraws_every_other_lifetimes_state() {
    let case = LifetimeCase::symbolic();
    let branch = case.branch();
    let published = case.published();
    assert_eq!(
        branch.beginning(published) == StateOpening::Withdraw,
        !case.own()
    );
    assert_ne!(branch.beginning(published), StateOpening::Leave);
    kani::cover!(case.later(), "a later lifetime's state is withdrawn");
    kani::cover!(case.earlier(), "an earlier lifetime's state is withdrawn");
    kani::cover!(
        case.own() && case.branch.is_some(),
        "the branch's own state is kept"
    );
}
