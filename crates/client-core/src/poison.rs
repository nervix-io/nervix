//! The poisoning of a session whose own code panicked.
//!
//! Layer: edges.
//!
//! - **Owns.** Whether a session is poisoned and by which work, waking whatever waits on the session
//!   once it is, and the boundary of every task the session runs, which poisons it when the task's
//!   own code panics.
//! - **Depends on.** The task primitives and the watch channel that wakes waiters.
//! - **Must not know.** How a host raises the failure, or what the poisoned work was doing.
//!
//! A panic is a defect in the client, never an outcome of a call. The client runs inside the
//! application's process, so it never ends that process: it poisons the session the panic happened
//! in instead. Every call on a poisoned session, and every wait on it, fails with
//! [`ClientError::Fatal`], and another session keeps working. Nothing here catches the panic: a
//! task's guard only observes the unwind that passes through it, which the runtime then contains,
//! and a panic in a call the application awaits keeps unwinding into the application.

use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

use error_stack::Report;
use nervix_primitives::{
    sync::{Arc, oneshot, watch},
    task::JoinHandle,
};
use nervix_recovery::Discarded as _;

use crate::ClientError;

/// The latch that records the first work whose panic poisoned a session.
#[derive(Clone, Debug)]
pub(crate) struct Poison {
    work: Arc<watch::Sender<Option<&'static str>>>,
}

impl Default for Poison {
    fn default() -> Self {
        Self {
            work: Arc::new(watch::channel(None).0),
        }
    }
}

impl Poison {
    /// Records that `work` panicked, unless an earlier panic already poisoned the session, and wakes
    /// every waiter.
    pub(crate) fn poison(&self, work: &'static str) {
        self.work.send_if_modified(|poisoned| {
            if poisoned.is_some() {
                return false;
            }
            *poisoned = Some(work);
            true
        });
    }

    /// The work whose panic poisoned the session, if one did.
    pub(crate) fn poisoned_by(&self) -> Option<&'static str> {
        *self.work.borrow()
    }

    /// Fails at once when the session is poisoned.
    pub(crate) fn check(&self) -> error_stack::Result<(), ClientError> {
        match self.poisoned_by() {
            Some(work) => Err(Report::new(ClientError::Fatal { work })),
            None => Ok(()),
        }
    }

    /// Resolves once the session is poisoned, with the work whose panic poisoned it.
    pub(crate) async fn wait(&self) -> &'static str {
        let mut poisoned = self.work.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Some(work) = *poisoned.borrow_and_update() {
                return work;
            }
            if poisoned.changed().await.is_err() {
                // The sender lives as long as this latch, which the caller holds.
                std::future::pending::<()>().await;
            }
        }
    }

    /// Resolves once the session is poisoned, with the failure every waiter ends with.
    pub(crate) async fn poisoned(&self) -> Report<ClientError> {
        let work = self.wait().await;
        Report::new(ClientError::Fatal { work })
    }

    /// Starts `future` as a task of the session: a panic in its own code poisons the session as it
    /// unwinds, before the runtime contains it.
    pub(crate) fn spawn<F>(&self, work: &'static str, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        nervix_primitives::task::spawn(self.guard(work, future))
    }

    /// Runs `future`, a task of the session named `work`, to its end even when the caller stops
    /// waiting for it: one stopped halfway would leave what the client holds interrupted on a
    /// session that goes on. The guard stands inside the task that holds the reply channel, so a
    /// panic poisons the session before unwinding drops the channel and wakes the caller, ensuring
    /// the caller observes [`ClientError::Fatal`] rather than [`ClientError::SessionClosed`].
    pub(crate) async fn run_to_its_end<T: Send + 'static>(
        &self,
        work: &'static str,
        future: impl Future<Output = T> + Send + 'static,
    ) -> error_stack::Result<T, ClientError> {
        let (answer, answered) = oneshot::channel();
        let guarded = self.guard(work, future);
        nervix_primitives::task::spawn(async move {
            let value = guarded.await;
            answer
                .send(value)
                .discarded("a session task runs to its end without the caller that began it");
        });
        match answered.await {
            Ok(value) => Ok(value),
            // The task ended without an answer: its panic poisoned the session, or its runtime
            // shut down.
            Err(_) => {
                self.check()?;
                Err(Report::new(ClientError::SessionClosed))
            }
        }
    }

    /// Starts `future` as a detached task of the session on the runtime `handle` names, which
    /// nothing joins: a panic in its own code poisons the session as [`Self::spawn`]'s does.
    pub(crate) fn spawn_detached_on<F>(
        &self,
        handle: &nervix_primitives::runtime::Handle,
        work: &'static str,
        future: F,
    ) where
        F: Future<Output = ()> + Send + 'static,
    {
        drop(handle.spawn(self.guard(work, future)));
    }

    /// `future`, poisoning the session when its own poll unwinds.
    pub(crate) fn guard<F: Future>(&self, work: &'static str, future: F) -> Guarded<F> {
        Guarded {
            poison: self.clone(),
            work,
            future: Box::pin(future),
        }
    }
}

/// A session task's future, which poisons the session when its own poll unwinds.
pub(crate) struct Guarded<F> {
    poison: Poison,
    work: &'static str,
    future: Pin<Box<F>>,
}

impl<F: Future> Future for Guarded<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let mut unwinding = PoisonOnUnwind {
            poison: &this.poison,
            work: this.work,
            armed: true,
        };
        let polled = this.future.as_mut().poll(context);
        // The poll returned, so no panic unwound through it.
        unwinding.armed = false;
        polled
    }
}

/// Poisons the session when the poll holding it unwinds instead of returning: the poll disarms it
/// once it returns.
struct PoisonOnUnwind<'a> {
    poison: &'a Poison,
    work: &'static str,
    armed: bool,
}

impl Drop for PoisonOnUnwind<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.poison.poison(self.work);
        }
    }
}
