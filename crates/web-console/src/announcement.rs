//! Telling the page's tasks that a fact the page holds changed.
//!
//! Layer: edges.
//!
//! - **Owns.** The tasks that follow one fact, and at most one pending announcement for each, so any
//!   number of changes between two looks wakes a task once.
//! - **Depends on.** The channels of the browser's event loop.
//! - **Must not know.** What the fact is, or what a task does when it changed.
//!
//! The announcement carries nothing: it means look again. A task follows the fact before it reads
//! it, so a change after that read is still pending when the task waits, and a change that came
//! before it costs one look that finds nothing new.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns how the page's tasks learn that a fact changed")
)]

use futures_util::StreamExt as _;
use leptos::prelude::*;
use nervix_primitives::unmodeled::futures::mpsc;
use nervix_recovery::Discarded as _;

/// How many announcements a follower's channel buffers beyond the one message a sender may always
/// leave in it.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "an announcement only means look again, so the one message a channel takes from \
                  its sender without a buffer already stands for every change since the last look"
    )
)]
const BUFFERED_ANNOUNCEMENTS: usize = 0;

/// Announces changes of one fact to the tasks that follow it.
#[derive(Clone, Copy)]
pub(crate) struct Announcement {
    /// One sender for each task that follows the fact. A task that stopped following leaves its
    /// sender behind until the next change or the next follower.
    followers: StoredValue<Vec<mpsc::Sender<()>>>,
}

impl Announcement {
    pub(crate) fn new() -> Self {
        Self {
            followers: StoredValue::new(Vec::new()),
        }
    }

    /// Follows the fact from now on. Follow it before reading it.
    pub(crate) fn follow(self) -> Follower {
        let (sender, announced) = mpsc::channel(BUFFERED_ANNOUNCEMENTS);
        self.followers
            .try_update_value(|followers| {
                followers.retain(|follower| !follower.is_closed());
                followers.push(sender);
            })
            .discarded("a page that is gone announces nothing, and its followers wait for nothing");
        Follower { announced }
    }

    /// Tells every follower that the fact changed. A follower that has not looked since the last
    /// announcement already has one pending, which stands for this change too.
    pub(crate) fn announce(self) {
        self.followers
            .try_update_value(|followers| {
                followers.retain_mut(|follower| match follower.try_send(()) {
                    Ok(()) => true,
                    Err(refused) => refused.is_full(),
                });
            })
            .discarded("a page that is gone has no task left to tell");
    }
}

/// A task's place among the followers of one fact.
pub(crate) struct Follower {
    announced: mpsc::Receiver<()>,
}

impl Follower {
    /// Waits until the fact changed since this task last waited, or since it began to follow.
    /// Dropping the wait keeps a pending announcement for the next one.
    pub(crate) async fn changed(&mut self) {
        if self.announced.next().await.is_none() {
            // Nothing is left that could announce a change, and the page's tasks end with it.
            std::future::pending::<()>().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use futures_util::FutureExt as _;

    use super::*;

    fn is_announced(follower: &mut Follower) -> bool {
        follower.changed().now_or_never().is_some()
    }

    #[test]
    fn a_change_after_a_task_began_to_follow_ends_its_next_wait() {
        Owner::new().with(|| {
            let fact = Announcement::new();
            let mut follower = fact.follow();
            assert!(!is_announced(&mut follower));
            fact.announce();
            assert!(is_announced(&mut follower));
            assert!(!is_announced(&mut follower));
        });
    }

    #[test]
    fn a_burst_of_changes_wakes_a_task_once() {
        Owner::new().with(|| {
            let fact = Announcement::new();
            let mut follower = fact.follow();
            for _ in 0..5 {
                fact.announce();
            }
            assert!(is_announced(&mut follower));
            assert!(!is_announced(&mut follower));
            fact.announce();
            assert!(is_announced(&mut follower));
        });
    }

    #[test]
    fn every_follower_is_told_and_one_that_left_is_forgotten() {
        Owner::new().with(|| {
            let fact = Announcement::new();
            let mut first = fact.follow();
            let second = fact.follow();
            drop(second);
            fact.announce();
            assert!(is_announced(&mut first));
            assert_eq!(fact.followers.with_value(Vec::len), 1);

            drop(first);
            let mut third = fact.follow();
            assert_eq!(fact.followers.with_value(Vec::len), 1);
            assert!(!is_announced(&mut third));
        });
    }

    #[test]
    fn a_task_whose_page_is_gone_waits_without_spinning() {
        let owner = Owner::new();
        let mut follower = owner.with(|| Announcement::new().follow());
        owner.cleanup();
        assert!(!is_announced(&mut follower));
    }
}
