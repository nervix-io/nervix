//! A scenario barrier before a page of a statement's change of one unit's state.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** A one-shot pause before the next page of a state change in one unit takes the unit's
//!   turn, where the page holds nothing of the unit, and the observation that the page left it.
//! - **Depends on.** Typed unit identities and the shared command pause owner.
//! - **Must not know.** Which branches or rows a page changes, or what the statement answers.

#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "owns a scenario barrier before a page of a statement's change of one unit's \
                  state"
    )
)]

use nervix_models::DomainNodeUnitRef;
use nervix_primitives::sync::{Arc, atomic::Ordering};

use super::{CommandPausePoint, FaultInjection, pause::TestPause};

/// A page at its hold. Dropping it says that the page left the hold, whether the scenario released
/// it or its statement or its unit's task ended first.
struct HeldPage(Arc<TestPause>);

impl Drop for HeldPage {
    fn drop(&mut self) {
        self.0.mark_delivered();
    }
}

impl FaultInjection {
    /// Holds the next page of a state change in `unit` before it looks at a branch, so a scenario
    /// can alter or move the unit, or call the statement off, while the unit is still unchanged.
    /// Pages after the held one are not held.
    pub fn pause_state_change(&self, unit: DomainNodeUnitRef) {
        self.pause_state_change_after(unit, 0);
    }

    /// Holds a page of a state change in `unit` like [`Self::pause_state_change`], once the unit's
    /// next `pages` went by.
    pub fn pause_state_change_after(&self, unit: DomainNodeUnitRef, pages: usize) {
        self.inner.command_pauses.insert(
            CommandPausePoint::StateChange(unit),
            Arc::new(TestPause::after(pages)),
        );
    }

    pub async fn wait_for_state_change(&self, unit: &DomainNodeUnitRef) {
        self.wait_for_command_pause(&CommandPausePoint::StateChange(unit.clone()))
            .await;
    }

    pub fn release_state_change(&self, unit: &DomainNodeUnitRef) {
        self.release_command_pause(&CommandPausePoint::StateChange(unit.clone()));
    }

    /// Waits until the held page of `unit` left its hold: it was released, or its statement or its
    /// unit's task ended.
    pub async fn wait_until_state_change_left(&self, unit: &DomainNodeUnitRef) {
        let pause = self.command_pause(&CommandPausePoint::StateChange(unit.clone()));
        pause.wait_until_delivered().await;
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a scenario-owned hold is read once per page of a statement's change",
            key = "one unit of one test domain",
            bound = "one keyed read; its guard ends before the test-controlled wait"
        )
    )]
    pub(crate) async fn pause_state_change_if_armed(&self, unit: &DomainNodeUnitRef) {
        let point = CommandPausePoint::StateChange(unit.clone());
        let pause = match self.inner.command_pauses.get(&point) {
            Some(pause) => pause.value().clone(),
            None => return,
        };
        if pause.lets_by() || pause.claimed.swap(true, Ordering::AcqRel) {
            return;
        }
        let held = HeldPage(pause);
        held.0.reach();
        held.0.wait_until_released().await;
    }
}
