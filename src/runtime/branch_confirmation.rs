//! Whether a restored branch may act on the records its saved copy brought back.
//!
//! Layer: data plane.
//! - **Owns.** The signal a processor unit gives a restored branch once it found the branch in its
//!   partition's list of branches, and the branch's wait for it.
//! - **Depends on.** The shared watch channel.
//! - **Must not know.** What the branch holds back, or how its unit reads the partition's list.
//!
//! A server recovers a branch's saved copy apart from the list that decides which branches exist,
//! so a copy can belong to a branch the partition has removed since. Records of such a branch must
//! not leave it, not even through a timeout, so the branch waits until its unit compared the two.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_primitives::sync::watch;

/// The unit's half, which it keeps beside the branch's task.
#[derive(Debug)]
pub(super) struct BranchConfirmation(watch::Sender<bool>);

impl BranchConfirmation {
    /// Both halves for a branch that holds its records back until its unit confirms it.
    pub(super) fn awaited() -> (Self, ListedBranch) {
        let (confirmation, confirmed) = watch::channel(false);
        (Self(confirmation), ListedBranch(Some(confirmed)))
    }

    /// Lets the branch act: its partition's list names it. Only the first confirmation wakes it.
    pub(super) fn confirm(&self) {
        self.0.send_if_modified(|confirmed| {
            let first = !*confirmed;
            *confirmed = true;
            first
        });
    }

    /// Whether the unit has not found the branch in its partition's list yet.
    pub(super) fn is_awaited(&self) -> bool {
        !*self.0.borrow()
    }
}

/// The branch task's half: whether its partition is known to list the branch.
#[derive(Debug)]
pub(super) struct ListedBranch(Option<watch::Receiver<bool>>);

impl ListedBranch {
    /// A branch that waits for nothing: its key's input created it, no partition decides about it,
    /// or it holds no record that leaves by itself.
    pub(super) fn known() -> Self {
        Self(None)
    }

    pub(super) fn is_known(&self) -> bool {
        self.0.is_none()
    }

    /// Notes that input reached the branch: its unit delivers input only to the lifetime its
    /// partition lists, so nothing is left to wait for.
    pub(super) fn input_arrived(&mut self) {
        self.0 = None;
    }

    /// Waits until the unit confirms the branch. A unit that lets go of the branch without
    /// confirming it ends the branch next, so the wait then never ends by itself.
    pub(super) async fn confirmed(&mut self) {
        let Some(confirmed) = self.0.as_mut() else {
            return;
        };
        if confirmed.wait_for(|confirmed| *confirmed).await.is_err() {
            std::future::pending::<()>().await;
        }
        self.0 = None;
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use futures_util::FutureExt as _;

    use super::*;

    #[test]
    fn a_branch_whose_key_just_appeared_waits_for_nothing() {
        let mut listed = ListedBranch::known();
        assert!(listed.is_known());
        assert!(listed.confirmed().now_or_never().is_some());
    }

    #[test]
    fn a_restored_branch_waits_until_its_unit_found_it_in_the_list() {
        let (confirmation, mut listed) = BranchConfirmation::awaited();
        assert!(confirmation.is_awaited());
        assert!(!listed.is_known());
        assert!(listed.confirmed().now_or_never().is_none());
        assert!(
            !listed.is_known(),
            "a wait the branch put down for other work confirms nothing"
        );

        confirmation.confirm();
        assert!(!confirmation.is_awaited());
        assert!(listed.confirmed().now_or_never().is_some());
        assert!(listed.is_known());
        confirmation.confirm();
        assert!(!confirmation.is_awaited());
    }

    #[test]
    fn a_confirmation_before_the_first_wait_is_kept() {
        let (confirmation, mut listed) = BranchConfirmation::awaited();
        confirmation.confirm();
        drop(confirmation);
        assert!(listed.confirmed().now_or_never().is_some());
        assert!(listed.is_known());
    }

    #[test]
    fn input_confirms_the_branch_it_reaches() {
        let (confirmation, mut listed) = BranchConfirmation::awaited();
        listed.input_arrived();
        assert!(listed.is_known());
        assert!(listed.confirmed().now_or_never().is_some());
        // The unit still finds the branch in the list later, and nobody waits for that any more.
        confirmation.confirm();
        assert!(!confirmation.is_awaited());
    }

    #[test]
    fn a_unit_that_lets_go_of_the_branch_never_confirms_it() {
        let (confirmation, mut listed) = BranchConfirmation::awaited();
        drop(confirmation);
        assert!(listed.confirmed().now_or_never().is_none());
        assert!(!listed.is_known());
    }
}

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;
