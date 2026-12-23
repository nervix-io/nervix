//! The turns of the session recoveries the client starts by itself.
//!
//! Layer: edges.
//!
//! - **Owns.** Whose turn it is to recover the session when no call of the application does, and
//!   the pause between two such recoveries.
//! - **Depends on.** The client's retry delays and the monotonic clock.
//! - **Must not know.** What a recovery does, which servers it tries, or what waits for it.
//!
//! A call that recovers the session paces and bounds its own attempts. A recovery the client starts
//! by itself has no such bound: with no server to reach, or with one that ends every session it
//! opens, each would begin the moment the one before it ended. So these recoveries take turns,
//! however much waits for them, and the pause between two of them grows as the delay between a
//! call's own attempts does. One that begins later than its pause asks starts at once, and the
//! pause after it is as short as the first again.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::time::Duration;

use meticulous::OptionExt as _;
use nervix_primitives::{
    sync::{Mutex, OwnedMutexGuard, StdArc},
    time::{Instant, sleep},
};

use crate::ClientCapabilities;

/// The turns of one client's own recoveries.
pub(crate) struct RecoveryTurns {
    /// A turn moves into the task that recovers, and Tokio's owned guard takes the standard `Arc`.
    pace: StdArc<Mutex<RecoveryPace>>,
}

impl RecoveryTurns {
    pub(crate) fn new(capabilities: ClientCapabilities) -> Self {
        Self {
            pace: StdArc::new(Mutex::new(RecoveryPace::new(capabilities))),
        }
    }

    /// Waits until the next recovery may start, or returns `None` once it is no longer `wanted`,
    /// as after a recovery that served everyone who waited for one.
    pub(crate) async fn next(&self, wanted: impl Fn() -> bool) -> Option<RecoveryTurn> {
        let pace = StdArc::clone(&self.pace).lock_owned().await;
        if !wanted() {
            return None;
        }
        let pause = pace.pause(Instant::now());
        if let Some(pause) = pause {
            nervix_primitives::declare_timer!(
                retry,
                "A session recovery right after another one, whose success no server announces",
                setting = "retry-backoff, retry-max-backoff" => sleep(pause)
            )
            .await;
            if !wanted() {
                return None;
            }
        }
        Some(RecoveryTurn {
            pace,
            paused: pause.is_some(),
        })
    }
}

/// The turn of one recovery. It ends where it is dropped, also when the recovery's task was
/// stopped, and the pause before the next one counts from there.
pub(crate) struct RecoveryTurn {
    pace: OwnedMutexGuard<RecoveryPace>,
    /// Whether the recovery waited before it started.
    paused: bool,
}

impl Drop for RecoveryTurn {
    fn drop(&mut self) {
        self.pace.ended(Instant::now(), self.paused);
    }
}

/// How closely recoveries may follow one another.
struct RecoveryPace {
    capabilities: ClientCapabilities,
    /// When the last recovery ended, or `None` before the first.
    ended: Option<Instant>,
    /// How many times the pause after the last recovery has doubled.
    doublings: u32,
}

impl RecoveryPace {
    fn new(capabilities: ClientCapabilities) -> Self {
        Self {
            capabilities,
            ended: None,
            doublings: 0,
        }
    }

    /// The whole pause after the last recovery.
    fn delay(&self) -> Duration {
        self.capabilities.retry_delay(self.doublings)
    }

    /// How long a recovery waits from `now` before it starts, or `None` when it starts at once.
    fn pause(&self, now: Instant) -> Option<Duration> {
        let ended = self.ended?;
        let due = ended
            .checked_add(self.delay())
            .assured("a retry delay is at most a day, which the monotonic clock can add");
        due.checked_duration_since(now)
    }

    /// Notes that a recovery ended at `now`, and whether it had `paused` before it started.
    fn ended(&mut self, now: Instant, paused: bool) {
        if !paused {
            self.doublings = 0;
        } else if self.delay() < self.capabilities.retry_max_backoff() {
            self.doublings = self
                .doublings
                .checked_add(1)
                .assured("a delay reaches its maximum before it doubled u32::MAX times");
        }
        self.ended = Some(now);
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_primitives::sync::atomic::{AtomicBool, Ordering};

    use super::*;

    const MILLISECOND: Duration = Duration::from_millis(1);

    fn pace() -> RecoveryPace {
        RecoveryPace::new(ClientCapabilities::default())
    }

    #[test]
    fn recoveries_that_follow_each_other_at_once_wait_up_to_the_largest_retry_delay() {
        let mut pace = pace();
        let now = Instant::now();
        let mut pauses = Vec::new();
        for _ in 0..7 {
            let pause = pace.pause(now);
            pace.ended(now, pause.is_some());
            pauses.push(pause);
        }
        let expected = [100, 200, 400, 800, 1_000, 1_000].map(Duration::from_millis);
        assert_eq!(pauses[0], None, "nothing came before the first recovery");
        assert_eq!(pauses[1..], expected.map(Some));
    }

    #[test]
    fn a_recovery_waits_only_for_what_is_left_of_its_pause() {
        let mut pace = pace();
        let ended = Instant::now();
        pace.ended(ended, false);
        let backoff = pace.capabilities.retry_backoff();
        assert_eq!(pace.pause(ended + backoff - MILLISECOND), Some(MILLISECOND));
        assert_eq!(pace.pause(ended + backoff + MILLISECOND), None);
    }

    #[test]
    fn a_recovery_that_did_not_have_to_wait_makes_the_next_pause_the_first_again() {
        let mut pace = pace();
        let now = Instant::now();
        for _ in 0..3 {
            pace.ended(now, true);
        }
        assert_eq!(pace.delay(), Duration::from_millis(800));
        pace.ended(now, false);
        assert_eq!(pace.delay(), pace.capabilities.retry_backoff());
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn whoever_waits_for_a_turn_gets_none_once_the_one_before_served_it() {
        let turns = RecoveryTurns::new(ClientCapabilities::default());
        let wanted = AtomicBool::new(true);
        let first = turns
            .next(|| wanted.load(Ordering::Acquire))
            .await
            .assured("a wanted recovery gets the free turn");
        let mut second = std::pin::pin!(turns.next(|| wanted.load(Ordering::Acquire)));
        let hour = Duration::from_secs(3_600);
        assert!(
            nervix_primitives::time::timeout(hour, second.as_mut())
                .await
                .is_err(),
            "one recovery runs at a time"
        );
        wanted.store(false, Ordering::Release);
        drop(first);
        assert!(second.await.is_none());
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn a_turn_right_after_another_starts_after_the_pause() {
        let turns = RecoveryTurns::new(ClientCapabilities::default());
        for expected in [0, 100, 200, 400] {
            let asked = Instant::now();
            let turn = turns
                .next(|| true)
                .await
                .assured("a wanted recovery gets its turn");
            assert_eq!(asked.elapsed(), Duration::from_millis(expected));
            drop(turn);
        }
    }
}
