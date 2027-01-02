//! How long a unit goes on here, and whether anyone goes on from its state, as the change that
//! ends the unit tells it.
//!
//! Layer: data plane.
//! - **Owns.** The states of a unit's tenure, and which of them its handle may take back.
//! - **Depends on.** The watch channel between a unit's handle and its task.
//! - **Must not know.** Which change ends the unit, why, or what the unit does with a batch.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_primitives::sync::watch;

/// What a unit knows of its own end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum UnitTenure {
    /// The unit goes on running.
    Stays,
    /// The unit ends here, and whatever goes on from its state goes on from what it leaves. It no
    /// longer waits for an answer that only comes once it has ended.
    Leaves,
    /// The unit's local replacement reads through the same relay registrations. Input that has
    /// yet to reach a branch task stays in those registrations while the unit empties.
    LeavesWaitingInput,
    /// The unit ends here, and another node has gone on from an earlier copy of its state. What
    /// the unit still adds to its state is lost with it, so it confirms no row into that state.
    LeavesStateBehind,
}

impl UnitTenure {
    /// Tells the unit whose handle holds `unit` that it ends, unless it knows already.
    pub(in crate::runtime) fn leave(unit: &watch::Sender<Self>) {
        unit.send_if_modified(|tenure| tenure.step(Self::Stays, Self::Leaves));
    }

    /// As [`Self::leave`], keeping the input that waits for a branch in the unit's relays.
    pub(in crate::runtime) fn leave_waiting_input(unit: &watch::Sender<Self>) {
        unit.send_if_modified(|tenure| tenure.step(Self::Stays, Self::LeavesWaitingInput));
    }

    /// Takes [`Self::leave`] back, for a unit that goes on running after all.
    pub(in crate::runtime) fn stay(unit: &watch::Sender<Self>) {
        unit.send_if_modified(|tenure| match tenure {
            Self::Leaves | Self::LeavesWaitingInput => {
                *tenure = Self::Stays;
                true
            }
            Self::Stays | Self::LeavesStateBehind => false,
        });
    }

    /// Tells the unit that it ends and that nobody goes on from what it still adds to its state.
    pub(in crate::runtime) fn leave_state_behind(unit: &watch::Sender<Self>) {
        unit.send_if_modified(|tenure| {
            let told = *tenure == Self::LeavesStateBehind;
            *tenure = Self::LeavesStateBehind;
            !told
        });
    }

    /// Takes [`Self::leave_state_behind`] back, for a unit that goes on running after all.
    pub(in crate::runtime) fn keep_state(unit: &watch::Sender<Self>) {
        unit.send_if_modified(|tenure| tenure.step(Self::LeavesStateBehind, Self::Stays));
    }

    /// Whether the unit was told that it ends.
    pub(in crate::runtime) fn ends(unit: &watch::Receiver<Self>) -> bool {
        match *unit.borrow() {
            Self::Stays => false,
            Self::Leaves | Self::LeavesWaitingInput | Self::LeavesStateBehind => true,
        }
    }

    /// Reads whether the unit was told that it ends and marks the current value seen so a later
    /// change wakes `unit.changed()`.
    pub(in crate::runtime) fn ends_and_update(unit: &mut watch::Receiver<Self>) -> bool {
        match *unit.borrow_and_update() {
            Self::Stays => false,
            Self::Leaves | Self::LeavesWaitingInput | Self::LeavesStateBehind => true,
        }
    }

    /// Returns once the unit was told that it ends. A unit whose handle is gone is told nothing.
    pub(in crate::runtime) async fn until_it_ends(unit: &watch::Receiver<Self>) {
        let mut unit = unit.clone();
        let told = unit.wait_for(|tenure| *tenure != Self::Stays).await.is_ok();
        if !told {
            std::future::pending::<()>().await;
        }
    }

    /// Whether a row the unit confirmed into its state now would be lost, asked for every batch and
    /// before each save of a guest.
    ///
    /// A unit never marks what it is told as seen, so until it is told something for the first
    /// time one atomic read answers this.
    pub(in crate::runtime) fn loses_state(unit: &watch::Receiver<Self>) -> bool {
        match unit.has_changed() {
            Ok(false) => false,
            Ok(true) | Err(_) => *unit.borrow() == Self::LeavesStateBehind,
        }
    }

    /// Goes from `from` to `to`, answering whether `self` was at `from`.
    fn step(&mut self, from: Self, to: Self) -> bool {
        let steps = *self == from;
        if steps {
            *self = to;
        }
        steps
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use super::*;

    #[nervix_primitives::test]
    async fn a_unit_that_is_told_to_leave_can_stay_after_all() {
        let (handle, unit) = watch::channel(UnitTenure::Stays);
        assert!(!UnitTenure::ends(&unit));
        UnitTenure::leave(&handle);
        assert!(UnitTenure::ends(&unit));
        assert!(!UnitTenure::loses_state(&unit), "its state goes on with it");
        UnitTenure::stay(&handle);
        assert!(!UnitTenure::ends(&unit));
        assert!(!UnitTenure::loses_state(&unit));
    }

    /// Each part of a change takes back only what it told the unit itself.
    #[nervix_primitives::test]
    async fn a_unit_that_leaves_its_state_behind_does_so_until_that_is_taken_back() {
        let (handle, unit) = watch::channel(UnitTenure::Stays);
        assert!(!UnitTenure::loses_state(&unit));
        UnitTenure::leave_state_behind(&handle);
        assert!(UnitTenure::ends(&unit));
        assert!(UnitTenure::loses_state(&unit));
        UnitTenure::leave(&handle);
        UnitTenure::stay(&handle);
        assert!(UnitTenure::loses_state(&unit));
        UnitTenure::keep_state(&handle);
        assert!(!UnitTenure::ends(&unit));
        assert!(!UnitTenure::loses_state(&unit));
        UnitTenure::leave(&handle);
        UnitTenure::keep_state(&handle);
        assert!(UnitTenure::ends(&unit), "the unit still ends");
    }

    /// Hearing of its end leaves the unit's per-batch question about its state as it was.
    #[nervix_primitives::test]
    async fn a_unit_that_waits_for_its_end_hears_of_it_and_still_knows_what_it_was_told() {
        let (handle, unit) = watch::channel(UnitTenure::Stays);
        let mut ends = std::pin::pin!(UnitTenure::until_it_ends(&unit));
        assert!(futures_util::poll!(&mut ends).is_pending());
        UnitTenure::leave_state_behind(&handle);
        ends.await;
        assert!(UnitTenure::loses_state(&unit));
        drop(handle);
        UnitTenure::until_it_ends(&unit).await;
    }

    #[nervix_primitives::test]
    async fn a_unit_whose_handle_is_gone_keeps_what_it_was_told() {
        let (handle, unit) = watch::channel(UnitTenure::Stays);
        let (telling, told) = watch::channel(UnitTenure::Stays);
        UnitTenure::leave_state_behind(&telling);
        drop(handle);
        drop(telling);
        assert!(!UnitTenure::loses_state(&unit));
        assert!(UnitTenure::loses_state(&told));
    }
}
