//! What a backup download and a restore wait for between two attempts.
//!
//! Layer: edges.
//! - **Owns.** Which event ends a transfer's wait, its pause for a cause whose end nothing
//!   announces, and the end of the wait once no further attempt can succeed.
//! - **Depends on.** The browser boundary and what the console's session learns about the leader.
//! - **Must not know.** Sockets, frames, or what a transfer carries.

use std::{pin::pin, time::Duration};

use futures_util::future::{Either, select};
use nervix_models::Timestamp;

use super::browser::Browser;
use crate::{
    leader_watch::{LeaderFollower, LeaderWait},
    redirect_chain::NextAttempt,
};

/// Why a transfer has to make another attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AttemptCause {
    /// The last answer named no leader, which the console's session learns of.
    NoLeader,
    /// Nothing announces that the last attempt's cause has passed: its connection failed, the node
    /// it was sent to has no known console, or the outcome is not known yet.
    Unannounced,
}

impl AttemptCause {
    /// Why an attempt that follows a redirect has to wait, or `None` when it goes out at once.
    pub(crate) fn of_redirect(next: NextAttempt) -> Option<Self> {
        match next {
            NextAttempt::AtOnce => None,
            // The nodes disagree about where the transfer goes, and nothing announces that they
            // came to agree.
            NextAttempt::AfterPause => Some(Self::Unannounced),
        }
    }
}

/// How a transfer's wait for its next attempt ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AttemptWait {
    /// The session named a leader. The next attempt goes to the leader's console.
    LeaderNamed,
    /// The transfer's pause ran out. The next attempt goes where it was addressed.
    Paused,
    /// No further attempt can succeed.
    Over,
}

/// How long a transfer waits between its attempts, and until when attempts can succeed.
#[derive(Debug, Clone, Copy)]
pub(crate) struct AttemptLimits {
    pub(crate) pause: Duration,
    /// The instant on the browser's clock from which no attempt can succeed, or `None` when it lies
    /// past the last representable one.
    pub(crate) over_at: Option<Timestamp>,
}

impl AttemptLimits {
    pub(crate) fn are_over<B: Browser>(&self, browser: &B) -> bool {
        match self.over_at {
            Some(over_at) => browser.now() >= over_at,
            None => false,
        }
    }

    /// Waits until no attempt can succeed. A browser timer counts whole milliseconds and reaches
    /// about 24 days, so the wait may end early and its caller looks at the clock again.
    async fn over<B: Browser>(&self, browser: &B) {
        let Some(over_at) = self.over_at else {
            return std::future::pending().await;
        };
        let Some(remaining) = over_at.duration_since(browser.now()) else {
            return;
        };
        nervix_primitives::declare_timer!(
            deadline,
            "Ends the wait at the restore's retry validity or the archive's retention",
            browser.wait(remaining)
        )
        .await;
    }
}

/// Waits until the transfer that `leader` follows can make its next attempt.
pub(crate) async fn next_attempt<B: Browser>(
    browser: &B,
    leader: &mut LeaderFollower,
    cause: AttemptCause,
    limits: AttemptLimits,
) -> AttemptWait {
    while !limits.are_over(browser) {
        let pause = || {
            nervix_primitives::declare_timer!(
                retry,
                "Streams again after a failure, an unknown outcome or a possibly unconfirmed \
                 lease, whose end nothing announces",
                setting = "--web-console-restoration-backoff" => browser.wait(limits.pause)
            )
        };
        let waited = pin!(async {
            match cause {
                AttemptCause::NoLeader => leader.leader(pause).await,
                AttemptCause::Unannounced => leader.leader_or(pause()).await,
            }
        });
        let over = pin!(limits.over(browser));
        match select(waited, over).await {
            Either::Left((LeaderWait::Named, _)) => return AttemptWait::LeaderNamed,
            Either::Left((LeaderWait::Paused, _)) => return AttemptWait::Paused,
            Either::Right(((), _)) => {}
        }
    }
    AttemptWait::Over
}

#[cfg(test)]
mod tests {
    use futures_util::FutureExt as _;
    use leptos::prelude::Owner;

    use super::{
        super::browser::in_memory::{InMemoryBrowser, clock_start},
        *,
    };
    use crate::leader_watch::LeaderWatch;

    const PAUSE: Duration = Duration::from_secs(1);

    /// How the wait for `cause` ended within `limits`, or `None` while it goes on, in a page whose
    /// session was told that no leader is known.
    fn without_a_leader(
        browser: &InMemoryBrowser,
        cause: AttemptCause,
        limits: AttemptLimits,
    ) -> Option<AttemptWait> {
        Owner::new().with(|| {
            let session = LeaderWatch::new(None);
            session.no_leader_known();
            let mut leader = session.follow();
            next_attempt(browser, &mut leader, cause, limits).now_or_never()
        })
    }

    #[test]
    fn a_transfer_whose_attempts_have_no_end_arms_no_timer_for_one() {
        let browser = InMemoryBrowser::default();
        let limits = AttemptLimits {
            pause: PAUSE,
            over_at: None,
        };
        assert!(!limits.are_over(&browser));
        let ended = without_a_leader(&browser, AttemptCause::NoLeader, limits);
        assert_eq!(ended, None, "only the session's news can end this wait");
        assert!(browser.observed().waits.is_empty());
    }

    #[test]
    fn a_wait_after_the_last_useful_attempt_is_over_at_once() {
        for cause in [AttemptCause::NoLeader, AttemptCause::Unannounced] {
            let browser = InMemoryBrowser::default();
            let limits = AttemptLimits {
                pause: PAUSE,
                over_at: Some(clock_start()),
            };
            let ended = without_a_leader(&browser, cause, limits);
            assert_eq!(ended, Some(AttemptWait::Over));
            assert!(browser.observed().waits.is_empty());
        }
    }

    #[test]
    fn a_cause_nothing_announces_keeps_its_pause_whatever_the_session_was_told() {
        let browser = InMemoryBrowser::default();
        let limits = AttemptLimits {
            pause: PAUSE,
            over_at: None,
        };
        let ended = without_a_leader(&browser, AttemptCause::Unannounced, limits);
        assert_eq!(ended, Some(AttemptWait::Paused));
        assert_eq!(browser.observed().waits, vec![PAUSE]);
    }

    #[test]
    fn only_a_redirect_back_to_a_reached_console_has_to_wait() {
        assert_eq!(AttemptCause::of_redirect(NextAttempt::AtOnce), None);
        assert_eq!(
            AttemptCause::of_redirect(NextAttempt::AfterPause),
            Some(AttemptCause::Unannounced)
        );
    }
}
