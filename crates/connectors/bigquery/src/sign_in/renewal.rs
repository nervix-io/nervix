//! The one token the emitters of a client share on a node, and its renewal.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The token Google granted last, when it is due for renewal, and the order in which
//!   the client's emitters renew it, so that one exchange serves everyone who waited for it.
//! - **Depends on.** The physical clock, the client's `timeout_ms` and the primitive boundary's
//!   lock, which admits its waiters in the order they came.
//! - **Must not know.** How an exchange brings a token, what a token is used for, or which emitter
//!   asks for it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the shared token of one BigQuery client and its renewal"
    )
)]

use std::{future::Future, time::Duration};

use meticulous::OptionExt as _;
use nervix_connector::{ConfiguredDeadline, physical_time::actual_utc_now};
use nervix_models::Timestamp;
use nervix_primitives::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Instant, timeout_at},
};

use super::failure::{SignInError, SignInFailure};
use crate::config::AccessToken;

/// How long before Google stops accepting a token its emitters renew it.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "Google's own client libraries renew an access token 3 minutes and 45 seconds \
                  before it expires, when its metadata server already hands out the next one"
    )
)]
const RENEWAL_MARGIN: Duration = Duration::from_secs(225);

/// Which of the tokens its client was granted on this node a token is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TokenNumber(u64);

/// What decides whether a request may still use a token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TokenMark {
    pub(crate) number: TokenNumber,
    pub(crate) expires: Timestamp,
}

impl TokenMark {
    /// Whether a request may use the token at `now`: it is not due for renewal, and it is not
    /// `refused`, the one BigQuery no longer accepts.
    pub(crate) fn is_usable(self, refused: Option<TokenNumber>, now: Timestamp) -> bool {
        serves(self.number, refused, self.expires.duration_since(now))
    }
}

/// The rule behind [`TokenMark::is_usable`], for a token Google accepts for the time `left`, or no
/// longer. It is apart from the instants so that its proof can cover every length of time.
fn serves(number: TokenNumber, refused: Option<TokenNumber>, left: Option<Duration>) -> bool {
    if refused == Some(number) {
        return false;
    }
    match left {
        Some(left) => left > RENEWAL_MARGIN,
        None => false,
    }
}

/// A token as one exchange brought it.
#[derive(Debug)]
pub(crate) struct GrantedToken {
    pub(crate) value: AccessToken,
    pub(crate) expires: Timestamp,
}

/// A token the client's emitters share. It is cleared from memory once none of them uses it.
#[derive(Debug)]
pub(crate) struct HeldToken {
    pub(crate) value: AccessToken,
    pub(crate) mark: TokenMark,
}

/// What an exchange ended with, for every emitter that waited for it.
#[derive(Debug, Clone)]
enum ExchangeEnding {
    Granted(Arc<HeldToken>),
    Failed(SignInFailure),
}

/// The client's token on this node and the turn to renew it.
///
/// Nothing renews a token in the background. An emitter that has something to send asks for the
/// token, and the first one that finds it due renews it for all of them.
pub(crate) struct TokenRenewal {
    /// How many exchanges have ended. It changes only under the lock. An emitter reads it before
    /// it waits for the lock and again once it has it, and so learns whether an exchange ended in
    /// between. Reading an older count is harmless: the exchange that ended since then had ended
    /// by the time the emitter asked, and its outcome is just as current.
    ended: AtomicU64,
    /// What the latest exchange ended with. Whoever has the lock is the one that may run an
    /// exchange, so the client has at most one in progress.
    latest: Mutex<Option<ExchangeEnding>>,
    timeout: ConfiguredDeadline,
}

impl TokenRenewal {
    /// A client that has not signed in yet, whose sign-ins have `timeout` each.
    pub(crate) fn new(timeout: ConfiguredDeadline) -> Self {
        Self {
            ended: AtomicU64::new(0),
            latest: Mutex::new(None),
            timeout,
        }
    }

    /// The token a request may use now, other than `refused`, which BigQuery no longer accepts.
    ///
    /// The held token serves while it is not due for renewal. Otherwise the emitter runs
    /// `exchange`, which gets the instant it has to end by. When another emitter of the client
    /// runs one already, this emitter waits for it and takes what it ends with, its failure too.
    /// The wait and the exchange have the client's `timeout_ms` together.
    ///
    /// An emitter that is cut off takes its unfinished exchange with it, and the next one that
    /// waits runs its own.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            key = "one client's sign-in on this node",
            bound = "one exchange within the client's timeout_ms, which also ends every wait for \
                     the lock",
            reason = "an emitter asks only when it opens a request, and holds the lock across the \
                      exchange so that the client's other emitters take its token instead of \
                      running exchanges of their own"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "runs the exchange its caller passes, which ends by the deadline it is given"
        )
    )]
    pub(crate) async fn current<E>(
        &self,
        refused: Option<TokenNumber>,
        exchange: impl FnOnce(Instant) -> E,
    ) -> Result<Arc<HeldToken>, SignInFailure>
    where
        E: Future<Output = Result<GrantedToken, SignInFailure>>,
    {
        let ended_before = self.ended.load(Ordering::Relaxed);
        let deadline = Instant::now()
            .checked_add(self.timeout.bound())
            .assured("the declared deadline rule keeps timeout_ms within the monotonic clock");
        #[cfg_attr(
            nervix_lint,
            nervix::timer(
                deadline,
                reason = "the client's timeout_ms also bounds the wait for a sign-in another of \
                          its emitters is carrying out"
            )
        )]
        let turn = timeout_at(deadline, self.latest.lock()).await;
        let Ok(mut latest) = turn else {
            let waited = self
                .timeout
                .elapsed("waiting for the sign-in of another emitter");
            return Err(SignInError::TimedOut(waited).into());
        };

        let ended_meanwhile = self.ended.load(Ordering::Relaxed) != ended_before;
        match &*latest {
            Some(ExchangeEnding::Granted(token)) => {
                // A token that came during the wait serves even when it is already due, because
                // the next exchange would bring no better one. It is never the refused one, which
                // this emitter had before it asked.
                if ended_meanwhile || token.mark.is_usable(refused, actual_utc_now()) {
                    return Ok(token.clone());
                }
            }
            Some(ExchangeEnding::Failed(failure)) if ended_meanwhile => {
                return Err(failure.clone());
            }
            Some(ExchangeEnding::Failed(_)) | None => {}
        }

        let outcome = exchange(deadline).await;
        // One exchange takes far longer than a nanosecond, so a process cannot run through the
        // count.
        let number = TokenNumber(self.ended.fetch_add(1, Ordering::Relaxed));
        match outcome {
            Ok(GrantedToken { value, expires }) => {
                let token = Arc::new(HeldToken {
                    value,
                    mark: TokenMark { number, expires },
                });
                *latest = Some(ExchangeEnding::Granted(token.clone()));
                Ok(token)
            }
            Err(failure) => {
                *latest = Some(ExchangeEnding::Failed(failure.clone()));
                Err(failure)
            }
        }
    }
}

#[cfg(kani)]
mod kani_proofs;
#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "models the production owner of the shared token")
)]
mod shuttle_tests;
#[cfg(all(test, not(feature = "shuttle")))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests the production owner of the shared token")
)]
mod tests;
