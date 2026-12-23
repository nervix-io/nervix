//! Joining a task the harness owns while recording how it ended, its panic included.
//!
//! Layer: test harness.
//! - **Owns.** How a harness task ended: its output, its cancellation or its panic's message.
//! - **Depends on.** The primitive boundary's joins, which re-raise a task's panic in the task that
//!   awaits them, and the futures catch adapter.
//! - **Must not know.** What the joined task was doing.
//!
//! A product join re-raises a task's panic, because a panic ends a Nervix process wherever it
//! starts. A harness reports what its own fixtures did instead, so it catches the re-raised panic
//! here and records its message.

use std::{any::Any, future::Future, panic::AssertUnwindSafe};

use futures_util::FutureExt as _;
use nervix_primitives::task::{Cancelled, JoinSet};

/// How a task the harness owns ended.
#[derive(Debug)]
pub(crate) enum HarnessJoin<T> {
    Finished(T),
    Cancelled,
    Panicked(String),
}

/// Awaits `join`, recording the joined task's panic rather than re-raising it.
pub(crate) async fn recording_panic<T>(
    join: impl Future<Output = Result<T, Cancelled>>,
) -> HarnessJoin<T> {
    match AssertUnwindSafe(join).catch_unwind().await {
        Ok(Ok(value)) => HarnessJoin::Finished(value),
        Ok(Err(Cancelled)) => HarnessJoin::Cancelled,
        Err(payload) => HarnessJoin::Panicked(panic_text(payload.as_ref())),
    }
}

/// Joins the next task of `set` to end, recording its panic rather than re-raising it, or `None`
/// once the set is empty.
pub(crate) async fn next_recording_panic<T: 'static>(
    set: &mut JoinSet<T>,
) -> Option<HarnessJoin<T>> {
    match AssertUnwindSafe(set.join_next()).catch_unwind().await {
        Ok(Some(Ok(value))) => Some(HarnessJoin::Finished(value)),
        Ok(Some(Err(Cancelled))) => Some(HarnessJoin::Cancelled),
        Ok(None) => None,
        Err(payload) => Some(HarnessJoin::Panicked(panic_text(payload.as_ref()))),
    }
}

/// A panic's message, when its payload is one.
pub(crate) fn panic_text(payload: &(dyn Any + Send)) -> String {
    if let Some(message) = payload.downcast_ref::<&str>() {
        (*message).to_string()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "a panic without a message".to_string()
    }
}
