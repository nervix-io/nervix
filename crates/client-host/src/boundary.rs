//! The client boundary every entry point of a host binding runs under.
//!
//! Layer: edges.
//!
//! - **Owns.** Turning a panic in a host's call on the client into the fatal failure, poisoning the
//!   session the call was made on, and refusing every later call on a poisoned session.
//! - **Depends on.** The session's client, which records the poison and wakes everything that
//!   waits on the session.
//! - **Must not know.** How a host raises the failure, or which value a host reads after one.
//!
//! A panic is a defect in the Nervix client, never an outcome of a call. The client runs inside
//! the host's process, which the client never ends: a binding's entry point and the session's
//! blocking call catch a panic here, and only here, poison the session the call was made on and
//! fail the call with [`FailureKind::Fatal`](crate::FailureKind::Fatal). Every later call on that
//! session fails the same way, and another session keeps working. A call on a value that belongs
//! to no session fails, and poisons nothing.

use std::panic::AssertUnwindSafe;

use nervix_primitives::sync::Arc;

use crate::{Failure, session::SessionRuntime};

/// The session a host's call is made on, as the client boundary poisons it.
#[derive(Clone)]
pub struct SessionBoundary(Arc<SessionRuntime>);

impl SessionBoundary {
    pub(crate) fn of(session: &Arc<SessionRuntime>) -> Self {
        Self(Arc::clone(session))
    }

    /// Fails at once when a panic poisoned the session.
    pub fn check(&self) -> Result<(), Failure> {
        match self.0.client().poisoned_by() {
            Some(work) => Err(Failure::fatal(work)),
            None => Ok(()),
        }
    }

    /// Poisons the session because a panic in `work` passed through a call on it.
    pub fn poison(&self, work: &'static str) {
        self.0.client().poison(work);
    }
}

/// Runs one call a host makes through its binding: refuses it when `session` is poisoned, and
/// turns a panic in it into the fatal failure, poisoning `session` when the call has one. `work`
/// names the binding's call in the failure, and `raise` turns that failure into the binding's own
/// error.
#[cfg_attr(
    nervix_lint,
    nervix::panic_boundary(
        client,
        reason = "a host binding's entry turns a panic into the fatal client failure and poisons \
                  the session, since the client never ends the host's process"
    )
)]
pub fn enter<T, E>(
    session: Option<&SessionBoundary>,
    work: &'static str,
    raise: impl FnOnce(Failure) -> E,
    call: impl FnOnce() -> Result<T, E>,
) -> Result<T, E> {
    if let Some(session) = session
        && let Err(fatal) = session.check()
    {
        return Err(raise(fatal));
    }
    match std::panic::catch_unwind(AssertUnwindSafe(call)) {
        Ok(result) => result,
        Err(_panic) => {
            if let Some(session) = session {
                session.poison(work);
            }
            Err(raise(Failure::fatal(work)))
        }
    }
}

/// Runs one call a host makes through its binding that has no failure to report, such as the C
/// ABI's reading of a count or a kind: a panic in it poisons `session`, when the call has one, and
/// returns `neutral`, so the next call on the session that can fail reports the fatal failure.
#[cfg_attr(
    nervix_lint,
    nervix::panic_boundary(
        client,
        reason = "a host binding's entry without a failure result returns a neutral value after a \
                  panic and poisons the session, since the client never ends the host's process"
    )
)]
pub fn enter_infallible<T>(
    session: Option<&SessionBoundary>,
    work: &'static str,
    neutral: T,
    call: impl FnOnce() -> T,
) -> T {
    match std::panic::catch_unwind(AssertUnwindSafe(call)) {
        Ok(value) => value,
        Err(_panic) => {
            if let Some(session) = session {
                session.poison(work);
            }
            neutral
        }
    }
}
