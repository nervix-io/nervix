//! Relay-tab restoration policy.
//! Layer: edges.
//! - **Owns.** The acknowledged schema of a tab, what its refused restoration waits for, and the
//!   growing pause of a refusal whose end nothing announces.
//! - **Depends on.** The client wire schema, its subscription refusals and request identities, and
//!   the restoration backoff of the pacing the console follows.
//! - **Must not know.** Browser transport, browser timers, rendered output or server graph
//!   ownership.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        edge,
        reason = "owns relay-tab restoration contracts and retry availability"
    )
)]

use std::{fmt, time::Duration};

use meticulous::OptionExt as _;
use nervix_client_wire::{RefusalRecovery, RequestId, RowSchema, SubscriptionRefusal};
use nervix_primitives::sync::Arc;

use crate::pacing::Backoff;

/// The desired tab's original contract and the refusals of its current sequence. State clones share
/// the schema while a request gets its own wire value; no attempt rebuilds it from a relay's
/// current schema.
#[derive(Clone)]
pub(crate) struct TabRestoration {
    schema: Arc<RowSchema>,
    /// The pause the last refusal that took one was given, or `None` before the first.
    last_delay: Option<Duration>,
    /// How many pauses this tab was given, which tells the pause of one refusal from a later one's.
    pauses: u64,
}

/// Why a restoration did not open its subscription.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RestorationFailure {
    /// The server refused `request`.
    Refused {
        request: RequestId,
        refusal: SubscriptionRefusal,
        recovery: RefusalRecovery,
    },
    /// The request was rejected, cancelled or never sent, which says nothing about the
    /// subscription.
    Unanswered,
}

/// What becomes of a tab whose restoration failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AfterFailure {
    /// Opening the subscription again cannot succeed.
    Ended,
    /// The session's transaction refused it, so the tab comes back when that transaction ends.
    TransactionEnd,
    /// The tab waits for this before it is restored again.
    Waiting(RestorationWait),
}

/// What a refused tab waits for before its subscription is opened again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RestorationWait {
    /// The server announces that the refused request, named here, can be sent again.
    Announcement(RequestId),
    /// Nothing announces that the cause has passed, so the tab takes a pause.
    Pause(RestorationPause),
}

/// The pause one refusal gave a tab.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RestorationPause {
    number: u64,
    pub(crate) delay: Duration,
}

impl TabRestoration {
    pub(crate) fn new(schema: RowSchema) -> Self {
        Self {
            schema: Arc::new(schema),
            last_delay: None,
            pauses: 0,
        }
    }

    pub(crate) fn schema(&self) -> RowSchema {
        self.schema.as_ref().clone()
    }

    /// A replacement session tries immediately with its own refusal sequence.
    pub(crate) fn reconnect(&mut self) {
        self.last_delay = None;
    }

    /// What the tab does after `failure`. `holds_transaction` says whether the console's session
    /// holds an open transaction, whose end the console learns itself. A pause lasts the first wait
    /// of `backoff`, and twice the last pause, up to the backoff's ceiling, after every further
    /// one.
    pub(crate) fn failed(
        &mut self,
        failure: RestorationFailure,
        holds_transaction: bool,
        backoff: Backoff,
    ) -> AfterFailure {
        let RestorationFailure::Refused {
            request,
            refusal,
            recovery,
        } = failure
        else {
            return self.pause(backoff);
        };
        match refusal {
            SubscriptionRefusal::DomainNotFound
            | SubscriptionRefusal::RelayNotFound
            | SubscriptionRefusal::RelayChanged => AfterFailure::Ended,
            SubscriptionRefusal::InTransaction if holds_transaction => AfterFailure::TransactionEnd,
            // A transaction the console does not know of ends without telling it.
            SubscriptionRefusal::InTransaction
            | SubscriptionRefusal::InvalidStatement
            | SubscriptionRefusal::NameInUse
            | SubscriptionRefusal::InvalidFilter
            | SubscriptionRefusal::Unavailable => match recovery {
                RefusalRecovery::Announced => {
                    AfterFailure::Waiting(RestorationWait::Announcement(request))
                }
                RefusalRecovery::Retry => self.pause(backoff),
            },
        }
    }

    fn pause(&mut self, backoff: Backoff) -> AfterFailure {
        let delay = match self.last_delay {
            Some(previous) => backoff.after(previous),
            None => backoff.first(),
        };
        self.last_delay = Some(delay);
        self.pauses = self
            .pauses
            .checked_add(1)
            .assured("a page cannot outlive 2^64 pauses of at least a millisecond");
        AfterFailure::Waiting(RestorationWait::Pause(RestorationPause {
            number: self.pauses,
            delay,
        }))
    }
}

impl fmt::Display for AfterFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Ended => formatter.write_str("not restored again"),
            Self::TransactionEnd => {
                formatter.write_str("restoring once the session's transaction ends")
            }
            Self::Waiting(RestorationWait::Announcement(_)) => {
                formatter.write_str("restoring once the server announces that it can be opened")
            }
            Self::Waiting(RestorationWait::Pause(pause)) => {
                write!(
                    formatter,
                    "retry in {}",
                    nervix_models::timing_text(pause.delay)
                )
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use super::*;
    use crate::pacing::ConsolePacing;

    fn restoration() -> TabRestoration {
        TabRestoration::new(RowSchema {
            fields: Vec::new(),
            parametrization: None,
        })
    }

    /// The restoration backoff before any opening: one second, doubling to five seconds.
    fn backoff() -> Backoff {
        ConsolePacing::default().restoration()
    }

    fn refused(refusal: SubscriptionRefusal, recovery: RefusalRecovery) -> RestorationFailure {
        RestorationFailure::Refused {
            request: RequestId::new(NonZeroU64::MIN),
            refusal,
            recovery,
        }
    }

    fn paused(after: AfterFailure) -> RestorationPause {
        let AfterFailure::Waiting(RestorationWait::Pause(pause)) = after else {
            panic!("a failure nothing announces the end of takes a pause, not {after:?}");
        };
        pause
    }

    #[test]
    fn an_announced_refusal_waits_for_its_own_request_and_takes_no_pause() {
        let mut tab = restoration();
        let after = tab.failed(
            refused(SubscriptionRefusal::Unavailable, RefusalRecovery::Announced),
            false,
            backoff(),
        );
        assert_eq!(
            after,
            AfterFailure::Waiting(RestorationWait::Announcement(RequestId::new(
                NonZeroU64::MIN
            )))
        );
        let next = tab.failed(
            refused(SubscriptionRefusal::Unavailable, RefusalRecovery::Retry),
            false,
            backoff(),
        );
        assert_eq!(paused(next).delay, backoff().first());
    }

    #[test]
    fn a_refusal_by_the_sessions_transaction_waits_for_its_end_when_the_console_can_see_it() {
        let refusal = refused(SubscriptionRefusal::InTransaction, RefusalRecovery::Retry);
        assert_eq!(
            restoration().failed(refusal, true, backoff()),
            AfterFailure::TransactionEnd
        );
        let unseen = restoration().failed(refusal, false, backoff());
        assert_eq!(paused(unseen).delay, backoff().first());
    }

    #[test]
    fn a_refusal_that_opening_again_cannot_cure_ends_the_tab() {
        for refusal in [
            SubscriptionRefusal::DomainNotFound,
            SubscriptionRefusal::RelayNotFound,
            SubscriptionRefusal::RelayChanged,
        ] {
            let after =
                restoration().failed(refused(refusal, RefusalRecovery::Retry), false, backoff());
            assert_eq!(after, AfterFailure::Ended);
        }
    }

    #[test]
    fn pauses_double_up_to_their_ceiling_and_a_new_session_starts_them_again() {
        let mut tab = restoration();
        let mut numbers = Vec::new();
        for seconds in [1, 2, 4, 5, 5] {
            let pause = paused(tab.failed(RestorationFailure::Unanswered, false, backoff()));
            assert_eq!(pause.delay, Duration::from_secs(seconds));
            numbers.push(pause.number);
        }
        assert!(
            numbers.is_sorted_by(|earlier, later| earlier < later),
            "each pause is told from every earlier one: {numbers:?}"
        );
        tab.reconnect();
        let pause = paused(tab.failed(RestorationFailure::Unanswered, false, backoff()));
        assert_eq!(pause.delay, Duration::from_secs(1));
        assert!(Some(&pause.number) > numbers.last());
    }
}
