//! How a node joins a task it is taking down.
//!
//! Layer: data plane and control plane, over the tasks both of them spawn.
//!
//! - **Owns.** Joining a task a shutdown path stopped: accepting its cancellation, and recording
//!   how the task it names ended.
//! - **Depends on.** The primitive boundary's join handles and the tracing macros. Nothing about
//!   what the joined task was doing.
//! - **Must not know.** Domains, branches, relays, or any entity a task belongs to. A caller that
//!   needs those in the record logs them itself.
//!
//! Awaiting a handle ends in what the task finished with, or in its cancellation, which is
//! precisely the outcome an abort asked for and carries nothing a caller did not already know. A
//! task's panic is never an outcome of the join: it ends the process where it starts, and where no
//! panic endpoint is installed the join re-raises it in the task that awaits it.

use nervix_primitives::task::{AbortOnDropHandle, Cancelled, JoinHandle};
use tracing::trace;

/// Joining a task the node is stopping on purpose.
pub(crate) trait JoinShutdown {
    /// Await a task that has been asked to stop, accepting its cancellation. `task` names what was
    /// joined in the trace record of its end.
    async fn join_after_shutdown(self, task: &str);
}

impl<T> JoinShutdown for JoinHandle<T> {
    async fn join_after_shutdown(self, task: &str) {
        record_end(&self.await, task);
    }
}

impl<T> JoinShutdown for &mut JoinHandle<T> {
    async fn join_after_shutdown(self, task: &str) {
        record_end(&self.await, task);
    }
}

impl<T> JoinShutdown for &mut AbortOnDropHandle<T> {
    async fn join_after_shutdown(self, task: &str) {
        record_end(&self.await, task);
    }
}

/// Joining a task the node is stopping on purpose, for what it finished with.
pub(crate) trait JoinOutputShutdown<T> {
    /// Await a task that has been asked to stop and return what it finished with, or `None` when
    /// it was cancelled first.
    async fn output_after_shutdown(self, task: &str) -> Option<T>;
}

impl<T> JoinOutputShutdown<T> for JoinHandle<T> {
    async fn output_after_shutdown(self, task: &str) -> Option<T> {
        let joined = self.await;
        record_end(&joined, task);
        joined.ok()
    }
}

/// Records how a stopped task ended. A cancellation is the shutdown working, so neither ending is
/// more than a trace.
fn record_end<T>(joined: &Result<T, Cancelled>, task: &str) {
    match joined {
        Ok(_) => trace!(task, "joined a task that finished before it stopped"),
        Err(Cancelled) => trace!(task, "joined a task its cancellation stopped"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::captured_logs::CapturedLogs;

    /// What a join produced, and everything it reported while it ran.
    struct Captured<T> {
        output: T,
        logs: String,
    }

    /// Runs `join` under a scoped subscriber that captures what it reports.
    async fn capture<T>(join: impl Future<Output = T>) -> Captured<T> {
        let logs = CapturedLogs::default();
        // `#[nervix_primitives::test]` runs the whole future on the calling thread, so the thread-local
        // default the guard installs stays in force across the await.
        let guard = tracing::subscriber::set_default(logs.subscriber());
        let output = join.await;
        drop(guard);
        Captured {
            output,
            logs: logs.contents(),
        }
    }

    async fn join_capturing(handle: JoinHandle<()>, task: &str) -> String {
        capture(handle.join_after_shutdown(task)).await.logs
    }

    #[nervix_primitives::test]
    async fn an_aborted_task_is_joined_without_a_report() {
        let handle = nervix_primitives::task::spawn(async {
            std::future::pending::<()>().await;
        });
        handle.abort();

        assert_eq!(join_capturing(handle, "aborted task").await, "");
    }

    #[nervix_primitives::test]
    async fn a_task_that_finished_is_joined_without_a_report() {
        let handle = nervix_primitives::task::spawn(async {});

        assert_eq!(join_capturing(handle, "completed task").await, "");
    }

    #[nervix_primitives::test]
    async fn a_joined_task_yields_what_it_finished_with_and_nothing_once_aborted() {
        let finished = nervix_primitives::task::spawn(async { 7_u8 });
        let finished = capture(finished.output_after_shutdown("finished task")).await;
        assert_eq!(finished.output, Some(7));
        assert_eq!(finished.logs, "");

        let aborted = nervix_primitives::task::spawn(async {
            std::future::pending::<u8>().await;
        });
        aborted.abort();
        let aborted = capture(aborted.output_after_shutdown("aborted task")).await;
        assert_eq!(aborted.output, None);
        assert_eq!(aborted.logs, "", "a cancellation is the shutdown working");
    }
}
