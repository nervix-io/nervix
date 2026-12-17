//! Retry availability of uncertain browser commands.
//!
//! Layer: edges.
//! - **Owns.** One bounded delay and waiting/ready state per retained command's original issue order.
//! - **Depends on.** The console's issue identity and the retry backoff of the pacing it follows.
//! - **Must not know.** Sockets, browser timers, query text, replies or server execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns browser command retry availability")
)]

use std::{collections::BTreeMap, time::Duration};

use super::{IssueOrder, pacing::Backoff};

#[derive(Clone, Copy)]
enum RetryState {
    Waiting(Duration),
    Ready(Duration),
}

impl RetryState {
    fn is_waiting(self) -> bool {
        matches!(self, Self::Waiting(_))
    }
}

/// Why a command waits before it is repeated on the same connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RetryCause {
    /// Its outcome is unknown: the leader may have admitted it.
    OutcomeUnknown,
    /// The node that leads did not run it, and may not have confirmed its lease.
    LeaderUnconfirmed,
}

#[derive(Clone, Copy)]
struct CommandRetry {
    state: RetryState,
    /// Whether an attempt left the command's outcome unknown, so it may have run already.
    uncertain: bool,
}

/// Timer work owned by the connection that received the uncertain reply. It carries no payload.
pub(super) struct CommandRetryWait {
    pub(super) order: IssueOrder,
    pub(super) delay: Duration,
}

#[derive(Default)]
pub(super) struct CommandRetries {
    /// Only retained commands have entries, so the session's outstanding-request bound applies.
    retries: BTreeMap<IssueOrder, CommandRetry>,
}

impl CommandRetries {
    /// Waits the first wait of `backoff` before a command's first repetition, and twice the last
    /// wait, up to the backoff's ceiling, before every further one.
    pub(super) fn wait(
        &mut self,
        order: IssueOrder,
        cause: RetryCause,
        backoff: Backoff,
    ) -> CommandRetryWait {
        let uncertain = match cause {
            RetryCause::OutcomeUnknown => true,
            RetryCause::LeaderUnconfirmed => false,
        };
        let delay;
        match self.retries.entry(order) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                delay = backoff.first();
                entry.insert(CommandRetry {
                    state: RetryState::Waiting(delay),
                    uncertain,
                });
            }
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                let retry = entry.get_mut();
                let RetryState::Ready(previous) = retry.state else {
                    panic!(
                        "only a command whose retry wait ended can have another attempt answered"
                    );
                };
                delay = backoff.after(previous);
                retry.state = RetryState::Waiting(delay);
                retry.uncertain |= uncertain;
            }
        }
        CommandRetryWait { order, delay }
    }

    /// Whether the command may have run already, so only the server can tell its outcome.
    pub(super) fn is_uncertain(&self, order: IssueOrder) -> bool {
        match self.retries.get(&order) {
            Some(retry) => retry.uncertain,
            None => false,
        }
    }

    pub(super) fn is_waiting(&self, order: IssueOrder) -> bool {
        match self.retries.get(&order) {
            Some(retry) => retry.state.is_waiting(),
            None => false,
        }
    }

    pub(super) fn ready(&mut self, order: IssueOrder) {
        if let Some(retry) = self.retries.get_mut(&order)
            && let RetryState::Waiting(delay) = retry.state
        {
            retry.state = RetryState::Ready(delay);
        }
    }

    pub(super) fn finished(&mut self, order: IssueOrder) {
        self.retries.remove(&order);
    }

    /// Ends every wait, because a repetition can be answered now: the node said that it leads, or the
    /// connection ended and the next one carries the commands. The session loop drops the timers of
    /// the ended waits. Further uncertain answers retain their growing backoff.
    pub(super) fn end_waits(&mut self) {
        for retry in self.retries.values_mut() {
            if let RetryState::Waiting(delay) = retry.state {
                retry.state = RetryState::Ready(delay);
            }
        }
    }

    pub(super) fn clear(&mut self) {
        self.retries.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pacing::ConsolePacing;

    /// The retry backoff before any opening: 250 milliseconds, doubling to five seconds.
    fn declared_backoff() -> Backoff {
        ConsolePacing::default().retry()
    }

    /// A wait for an unknown outcome.
    fn unknown(retries: &mut CommandRetries, order: IssueOrder) -> CommandRetryWait {
        retries.wait(order, RetryCause::OutcomeUnknown, declared_backoff())
    }

    #[test]
    fn only_an_unknown_outcome_makes_a_command_uncertain() {
        let mut retries = CommandRetries::default();
        let order = IssueOrder(1);
        retries.wait(order, RetryCause::LeaderUnconfirmed, declared_backoff());
        assert!(retries.is_waiting(order));
        assert!(
            !retries.is_uncertain(order),
            "a command the leader refused to run has not run"
        );
        retries.ready(order);
        unknown(&mut retries, order);
        retries.ready(order);
        retries.wait(order, RetryCause::LeaderUnconfirmed, declared_backoff());
        assert!(
            retries.is_uncertain(order),
            "a later refusal does not settle an earlier attempt's outcome"
        );
    }

    #[test]
    fn repeated_answers_grow_the_existing_delay_up_to_its_ceiling() {
        let mut retries = CommandRetries::default();
        let order = IssueOrder(1);
        for millis in [250, 500, 1000, 2000, 4000, 5000, 5000] {
            let wait = unknown(&mut retries, order);
            assert_eq!(wait.order, order);
            assert_eq!(wait.delay, Duration::from_millis(millis));
            assert!(retries.is_waiting(order));
            retries.ready(order);
            assert!(!retries.is_waiting(order));
        }
    }

    #[test]
    fn commands_keep_independent_delays_and_finish_releases_their_state() {
        let mut retries = CommandRetries::default();
        let first = IssueOrder(1);
        let second = IssueOrder(2);
        unknown(&mut retries, first);
        retries.ready(first);
        assert_eq!(
            unknown(&mut retries, first).delay,
            Duration::from_millis(500)
        );
        assert_eq!(
            unknown(&mut retries, second).delay,
            declared_backoff().first()
        );
        retries.finished(first);
        assert_eq!(retries.retries.len(), 1);
        assert!(retries.is_waiting(second));
        assert_eq!(
            unknown(&mut retries, IssueOrder(3)).delay,
            declared_backoff().first()
        );
        retries.clear();
        assert!(retries.retries.is_empty());
    }

    #[test]
    fn an_ended_wait_retains_the_next_delay() {
        let mut retries = CommandRetries::default();
        let order = IssueOrder(1);
        unknown(&mut retries, order);
        retries.end_waits();
        assert!(!retries.is_waiting(order));
        assert_eq!(
            unknown(&mut retries, order).delay,
            Duration::from_millis(500)
        );
    }
}
