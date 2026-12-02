//! Shared observation and release barriers for the fault harness.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** Watch-backed reached, released and delivered observations and one-shot claims.
//! - **Depends on.** Execution-sensitive watch channels and atomics from the primitive boundary.
//! - **Must not know.** Fault selection, runtime ownership, schedules or product policy.

use meticulous::ResultExt as _;
use nervix_primitives::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    watch,
};

#[derive(Debug, Clone, Copy, Default)]
struct TestPauseState {
    reached: bool,
    released: bool,
    delivered: bool,
}

#[derive(Debug)]
pub(super) struct TestPause {
    state: watch::Sender<TestPauseState>,
    /// Command pauses are one-shot: later matching requests must be able to drive the failure
    /// while the selected request remains at its barrier.
    pub(super) claimed: AtomicBool,
    /// How many more arrivals the pause lets by before it holds one.
    passing: AtomicUsize,
}

impl Default for TestPause {
    fn default() -> Self {
        Self::after(0)
    }
}

impl TestPause {
    /// A pause that lets its first `passing` arrivals by.
    pub(super) fn after(passing: usize) -> Self {
        Self {
            state: watch::channel(TestPauseState::default()).0,
            claimed: AtomicBool::new(false),
            passing: AtomicUsize::new(passing),
        }
    }

    /// Whether the pause lets the arrival that asks by.
    pub(super) fn lets_by(&self) -> bool {
        let mut left = self.passing.load(Ordering::Acquire);
        while let Some(fewer) = left.checked_sub(1) {
            match self.passing.compare_exchange_weak(
                left,
                fewer,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(current) => left = current,
            }
        }
        false
    }

    pub(super) fn reach(&self) {
        self.state.send_modify(|state| state.reached = true);
    }

    pub(super) fn is_reached(&self) -> bool {
        self.state.borrow().reached
    }

    pub(super) async fn wait_until_reached(&self) {
        self.state
            .subscribe()
            .wait_for(|state| state.reached)
            .await
            .assured("the pause owns its state sender for the full wait");
    }

    pub(super) async fn wait_until_released(&self) {
        self.state
            .subscribe()
            .wait_for(|state| state.released)
            .await
            .assured("the pause owns its state sender for the full wait");
    }

    pub(super) async fn wait_until_delivered(&self) {
        self.state
            .subscribe()
            .wait_for(|state| state.delivered)
            .await
            .assured("the pause owns its state sender for the full wait");
    }

    pub(super) fn release(&self) {
        self.state.send_modify(|state| state.released = true);
    }

    pub(super) fn mark_delivered(&self) {
        self.state.send_modify(|state| state.delivered = true);
    }
}
