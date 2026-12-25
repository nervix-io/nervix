//! What an upload, a restore and a download know about the leader they wait for.
//!
//! Layer: edges.
//!
//! - **Owns.** What the console's session last learned about the cluster's leader, where that
//!   leader's console is, and how long work outside the session waits before it asks again.
//! - **Depends on.** The page's announcements.
//! - **Must not know.** Sockets, frames, browser timers, or which work waits.
//!
//! These transfers run on connections of their own, which carry no news of an election. The
//! console's session does: its node names the leader, or says that none is known. A transfer that
//! was answered without a leader therefore goes on when the session names one.
//!
//! Such an answer has a second cause that nothing announces: the node still leads, but could not
//! confirm its lease. While the session knows of a leader, the answer can mean that, so the
//! transfer also asks again after its retry pause. Once the session was told that no leader is
//! known, only an election can help, and the transfer arms no pause.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        edge,
        reason = "owns what the page's transfers learn about the cluster's leader"
    )
)]

use std::{future::Future, pin::pin};

use futures_util::future::{Either, select};
use leptos::prelude::*;
use meticulous::OptionExt as _;

use crate::announcement::{Announcement, Follower};

/// What the session last learned about the leader.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SessionReport {
    /// How many times the session named a leader: the node that serves it, or the one it was sent
    /// to.
    named: u64,
    leader: LeaderKnowledge,
}

/// Whether a leader is known, as far as the session's open connection says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LeaderKnowledge {
    /// The session was not told otherwise: it named a leader last, or its connection ended.
    Assumed,
    /// The node that serves the session said that it knows no leader.
    NoneKnown,
}

/// The session's report of the leader, which its loop keeps and the page's transfers follow.
#[derive(Clone, Copy)]
pub(crate) struct LeaderWatch {
    report: StoredValue<SessionReport>,
    learned: Announcement,
    console: StoredValue<Option<String>>,
}

impl LeaderWatch {
    /// The watch of a session that starts at `console`, the page's own.
    pub(crate) fn new(console: Option<String>) -> Self {
        Self {
            report: StoredValue::new(SessionReport {
                named: 0,
                leader: LeaderKnowledge::Assumed,
            }),
            learned: Announcement::new(),
            console: StoredValue::new(console),
        }
    }

    /// The console the session talks to: the page's own, or the leader's once the session was sent
    /// there.
    pub(crate) fn console(self) -> Option<String> {
        self.console.try_get_value().flatten()
    }

    /// The session starts over at `console`, the page's own, for other credentials.
    pub(crate) fn start_over(self, console: Option<String>) {
        self.console.set_value(console);
        self.connection_ended();
    }

    /// The session was sent to the leader's console at `console`.
    pub(crate) fn leader_at(self, console: String) {
        self.console.set_value(Some(console));
        self.leader_named();
    }

    /// The session named a leader: the node that serves it.
    pub(crate) fn leader_named(self) {
        self.learn(|report| {
            report.named = report
                .named
                .checked_add(1)
                .assured("a page cannot live through 2^64 elections");
            report.leader = LeaderKnowledge::Assumed;
        });
    }

    /// The node that serves the session knows no leader.
    pub(crate) fn no_leader_known(self) {
        self.learn(|report| report.leader = LeaderKnowledge::NoneKnown);
    }

    /// The connection that carried the last report ended without naming a leader, so nothing says
    /// any more that none is known.
    pub(crate) fn connection_ended(self) {
        self.learn(|report| report.leader = LeaderKnowledge::Assumed);
    }

    fn learn(self, change: impl FnOnce(&mut SessionReport)) {
        let changed = self.report.try_update_value(|report| {
            let before = *report;
            change(report);
            *report != before
        });
        if changed == Some(true) {
            self.learned.announce();
        }
    }

    /// Follows the session's report for one transfer.
    pub(crate) fn follow(self) -> LeaderFollower {
        let learned = self.learned.follow();
        LeaderFollower {
            named: self.named(),
            watch: self,
            learned,
        }
    }

    /// How many times the session named a leader, or `None` once the page is gone.
    fn named(self) -> Option<u64> {
        let report = self.report.try_get_value()?;
        Some(report.named)
    }

    fn knows_no_leader(self) -> bool {
        match self.report.try_get_value() {
            Some(report) => report.leader == LeaderKnowledge::NoneKnown,
            // A page that is gone learns of no leader, and arms no pause for work that ends with
            // it.
            None => true,
        }
    }
}

/// What ended a transfer's wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LeaderWait {
    /// The session named a leader.
    Named,
    /// The transfer's own pause ran out.
    Paused,
}

/// One transfer's view of the session's report.
pub(crate) struct LeaderFollower {
    watch: LeaderWatch,
    learned: Follower,
    /// How many times the session had named a leader when the current attempt began.
    named: Option<u64>,
}

impl LeaderFollower {
    /// Begins an attempt. Call it before reading where the leader's console is: a leader named
    /// after this ends the attempt's wait, however long the attempt itself took.
    pub(crate) fn begin_attempt(&mut self) {
        self.named = self.watch.named();
    }

    /// Where the leader's console is, as far as the session knows.
    pub(crate) fn console(&self) -> Option<String> {
        self.watch.console()
    }

    /// Waits until an attempt that was answered without a leader can be made again: once the
    /// session names one. While the session knows of a leader, the answer can also mean that this
    /// leader could not confirm its lease, so the pause `retry` arms ends the wait too.
    pub(crate) async fn leader<Pause>(&mut self, retry: impl Fn() -> Pause) -> LeaderWait
    where
        Pause: Future<Output = ()>,
    {
        while !self.was_named() {
            if self.watch.knows_no_leader() {
                self.learned.changed().await;
                continue;
            }
            let learned = pin!(self.learned.changed());
            let paused = pin!(retry());
            match select(learned, paused).await {
                Either::Left(((), _)) => {}
                Either::Right(((), _)) => return LeaderWait::Paused,
            }
        }
        LeaderWait::Named
    }

    /// Waits until an attempt that failed for another reason can be made again: after `pause`, or
    /// as soon as the session names a leader, which can have cleared the failure.
    pub(crate) async fn leader_or(&mut self, pause: impl Future<Output = ()>) -> LeaderWait {
        let mut pause = pin!(pause);
        while !self.was_named() {
            let learned = pin!(self.learned.changed());
            match select(learned, pause.as_mut()).await {
                Either::Left(((), _)) => {}
                Either::Right(((), _)) => return LeaderWait::Paused,
            }
        }
        LeaderWait::Named
    }

    /// Whether the session named a leader since the current attempt began. A page that is gone
    /// names none.
    fn was_named(&self) -> bool {
        match self.watch.named() {
            Some(named) => Some(named) != self.named,
            None => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, rc::Rc};

    use futures_util::FutureExt as _;

    use super::*;

    /// A pause that never ends by itself and counts how often it was armed.
    #[derive(Clone, Default)]
    struct Pauses {
        armed: Rc<Cell<u32>>,
    }

    impl Pauses {
        fn arm(&self) -> impl Future<Output = ()> + use<> {
            self.armed.set(self.armed.get() + 1);
            std::future::pending()
        }
    }

    #[test]
    fn a_transfer_answered_without_a_leader_goes_on_when_the_session_names_one() {
        Owner::new().with(|| {
            let watch = LeaderWatch::new(None);
            let mut follower = watch.follow();
            let pauses = Pauses::default();
            let mut waiting = std::pin::pin!(follower.leader(|| pauses.arm()));
            assert!(waiting.as_mut().now_or_never().is_none());
            assert_eq!(
                pauses.armed.get(),
                1,
                "the answer may mean an unconfirmed lease"
            );
            watch.leader_named();
            assert_eq!(waiting.as_mut().now_or_never(), Some(LeaderWait::Named));
        });
    }

    #[test]
    fn a_transfer_learns_where_the_session_was_sent() {
        Owner::new().with(|| {
            let watch = LeaderWatch::new(Some("http://node-1".to_string()));
            let mut follower = watch.follow();
            assert_eq!(follower.console().as_deref(), Some("http://node-1"));
            watch.leader_at("http://node-2".to_string());
            let pauses = Pauses::default();
            let ended = follower.leader(|| pauses.arm()).now_or_never();
            assert_eq!(ended, Some(LeaderWait::Named));
            assert_eq!(follower.console().as_deref(), Some("http://node-2"));
        });
    }

    #[test]
    fn no_pause_is_armed_while_the_session_says_that_no_leader_is_known() {
        Owner::new().with(|| {
            let watch = LeaderWatch::new(None);
            watch.no_leader_known();
            let mut follower = watch.follow();
            let pauses = Pauses::default();
            let mut waiting = std::pin::pin!(follower.leader(|| pauses.arm()));
            assert!(waiting.as_mut().now_or_never().is_none());
            watch.no_leader_known();
            assert!(waiting.as_mut().now_or_never().is_none());
            assert_eq!(pauses.armed.get(), 0);
            watch.leader_named();
            assert!(waiting.as_mut().now_or_never().is_some());
            assert_eq!(pauses.armed.get(), 0);
        });
    }

    #[test]
    fn a_pause_ends_when_the_session_learns_that_no_leader_is_known() {
        Owner::new().with(|| {
            let watch = LeaderWatch::new(None);
            let mut follower = watch.follow();
            let pauses = Pauses::default();
            let mut waiting = std::pin::pin!(follower.leader(|| pauses.arm()));
            assert!(waiting.as_mut().now_or_never().is_none());
            watch.no_leader_known();
            assert!(waiting.as_mut().now_or_never().is_none());
            assert_eq!(
                pauses.armed.get(),
                1,
                "the first pause was dropped, and none replaced it"
            );
        });
    }

    #[test]
    fn a_lost_connection_gives_the_transfer_its_pause_back_without_naming_a_leader() {
        Owner::new().with(|| {
            let watch = LeaderWatch::new(None);
            watch.no_leader_known();
            let mut follower = watch.follow();
            let pauses = Pauses::default();
            let mut waiting = std::pin::pin!(follower.leader(|| pauses.arm()));
            assert!(waiting.as_mut().now_or_never().is_none());
            watch.connection_ended();
            assert!(waiting.as_mut().now_or_never().is_none());
            assert_eq!(pauses.armed.get(), 1);
        });
    }

    #[test]
    fn a_session_that_starts_over_names_no_leader_and_returns_to_its_own_console() {
        Owner::new().with(|| {
            let watch = LeaderWatch::new(Some("http://node-1".to_string()));
            watch.leader_at("http://node-2".to_string());
            watch.no_leader_known();
            let mut follower = watch.follow();
            watch.start_over(Some("http://node-1".to_string()));
            assert_eq!(follower.console().as_deref(), Some("http://node-1"));
            let pauses = Pauses::default();
            assert!(follower.leader(|| pauses.arm()).now_or_never().is_none());
            assert!(
                pauses.armed.get() > 0,
                "what the former session was told says nothing about this one"
            );
        });
    }

    #[test]
    fn a_leader_named_while_an_attempt_ran_ends_its_wait_at_once() {
        Owner::new().with(|| {
            let watch = LeaderWatch::new(None);
            let mut follower = watch.follow();
            follower.begin_attempt();
            watch.no_leader_known();
            watch.leader_named();
            let pauses = Pauses::default();
            assert!(follower.leader(|| pauses.arm()).now_or_never().is_some());
            assert_eq!(pauses.armed.get(), 0);
            follower.begin_attempt();
            assert!(follower.leader(|| pauses.arm()).now_or_never().is_none());
        });
    }

    #[test]
    fn the_pause_of_a_refusal_the_session_cannot_explain_ends_the_wait() {
        Owner::new().with(|| {
            let mut follower = LeaderWatch::new(None).follow();
            let ended = follower.leader(|| std::future::ready(())).now_or_never();
            assert_eq!(ended, Some(LeaderWait::Paused));
        });
    }

    #[test]
    fn a_transfer_whose_page_is_gone_waits_without_asking_again() {
        let owner = Owner::new();
        let mut follower = owner.with(|| LeaderWatch::new(None).follow());
        owner.cleanup();
        let pauses = Pauses::default();
        assert!(follower.leader(|| pauses.arm()).now_or_never().is_none());
        assert_eq!(pauses.armed.get(), 0);
    }

    #[test]
    fn another_failure_keeps_its_one_pause_whatever_the_session_reports() {
        Owner::new().with(|| {
            let watch = LeaderWatch::new(None);
            let mut follower = watch.follow();
            let pauses = Pauses::default();
            let mut waiting = std::pin::pin!(follower.leader_or(pauses.arm()));
            assert!(waiting.as_mut().now_or_never().is_none());
            watch.no_leader_known();
            assert!(waiting.as_mut().now_or_never().is_none());
            watch.leader_named();
            assert!(waiting.as_mut().now_or_never().is_some());
            assert_eq!(pauses.armed.get(), 1);
        });
    }
}
