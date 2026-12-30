//! A deadline that excludes time for which the caller owes progress.

use std::time::Duration;

use meticulous::{OptionExt as _, ResultExt as _};

use super::{Instant, error::Elapsed, timeout};
use crate::sync::watch;

#[derive(Clone, Copy)]
struct Clock {
    remaining: Duration,
    started: Instant,
    pauses: usize,
}

/// Measures the active time of an operation. A caller can pause it while an external gate owns
/// progress without restarting the operation's budget.
#[derive(Clone)]
pub struct PausableDeadline(watch::Sender<Clock>);

impl PausableDeadline {
    pub fn start(budget: Duration) -> Self {
        let (changes, _) = watch::channel(Clock {
            remaining: budget,
            started: Instant::now(),
            pauses: 0,
        });
        Self(changes)
    }

    pub fn pause(&self) -> DeadlinePause {
        self.0.send_modify(|clock| {
            if clock.pauses == 0 {
                clock.remaining = clock
                    .remaining
                    .checked_sub(clock.started.elapsed())
                    .unwrap_or_default();
            }
            clock.pauses = clock
                .pauses
                .checked_add(1)
                .assured("each pause has a live guard");
        });
        DeadlinePause(self.0.clone())
    }

    /// Wait for expiry, re-arming only when the operation moves between active and paused.
    pub async fn expired(&self) -> Elapsed {
        let mut changes = self.0.subscribe();
        loop {
            crate::task::consume_budget().await;
            let clock = *changes.borrow_and_update();
            if clock.pauses > 0 && !clock.remaining.is_zero() {
                changes
                    .changed()
                    .await
                    .assured("the deadline still owns its sender");
                continue;
            }
            let remaining = clock
                .remaining
                .checked_sub(clock.started.elapsed())
                .unwrap_or_default();
            #[cfg_attr(
                nervix_lint,
                nervix::timer(
                    deadline,
                    reason = "Time left for the operation to make progress outside its admission \
                              waits"
                )
            )]
            let wait = timeout(remaining, changes.changed());
            match wait.await {
                Ok(change) => change.assured("the deadline still owns its sender"),
                Err(elapsed) => return elapsed,
            }
        }
    }
}

/// Excludes elapsed time until this guard and all others for the same deadline are gone.
pub struct DeadlinePause(watch::Sender<Clock>);

impl Drop for DeadlinePause {
    fn drop(&mut self) {
        self.0.send_modify(|clock| {
            clock.pauses = clock
                .pauses
                .checked_sub(1)
                .assured("this pause was counted");
            if clock.pauses == 0 {
                clock.started = Instant::now();
            }
        });
    }
}
