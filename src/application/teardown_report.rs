//! The report of a terminal teardown still running once its node's shutdown timeout has passed.
//!
//! Layer: control plane.
//!
//! - **Owns.** Naming the step such a teardown stays on, with the runtime's own step while the
//!   runtime stops, and when a step is worth naming.
//! - **Depends on.** The shutdown coordinator's progress and the runtime's stop step.
//! - **Must not know.** Which task runs a step, what a step waits for, or how either of them ends.
//!
//! The report only reads: it ends nothing and delays nothing. It names no step before the shutdown
//! timeout has passed, and after that only a step the teardown stays on for the task grace period,
//! the operator's bound on each step of terminal teardown. So a teardown that begins after the
//! moves used the whole timeout, and goes on from step to step, reports nothing.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use meticulous::ResultExt as _;
use nervix_primitives::{sync::watch, time::sleep};
use tracing::warn;

use super::shutdown::{ShutdownCoordinator, ShutdownDeadline, TerminalTeardownStep};
use crate::runtime::RuntimeStopStep;

/// What a terminal teardown is on.
#[derive(Clone, Debug, Eq, PartialEq)]
struct TeardownPosition {
    step: TerminalTeardownStep,
    /// The runtime's own step, while the teardown stops the runtime.
    runtime: Option<RuntimeStopStep>,
}

impl TeardownPosition {
    /// Names this position, at `warn`, as what the teardown is still on past `deadline`.
    fn report(&self, deadline: ShutdownDeadline) {
        let runtime = self.runtime.as_ref().map(tracing::field::display);
        warn!(
            step = %self.step,
            runtime,
            shutdown_timeout = %humantime::format_duration(deadline.timeout()),
            "terminal teardown is still running past the shutdown timeout"
        );
    }
}

/// What names the step of a terminal teardown that is still running once the shutdown timeout has
/// passed.
pub(in crate::application) struct TerminalTeardownReport {
    coordinator: ShutdownCoordinator,
    runtime_step: watch::Receiver<RuntimeStopStep>,
}

impl TerminalTeardownReport {
    pub(in crate::application) fn new(
        coordinator: ShutdownCoordinator,
        runtime_step: watch::Receiver<RuntimeStopStep>,
    ) -> Self {
        Self {
            coordinator,
            runtime_step,
        }
    }

    /// Reports until terminal teardown has ended.
    pub(in crate::application) async fn run(mut self) {
        let Some(deadline) = self.coordinator.moves_deadline() else {
            return;
        };
        while let Some(position) = self.position() {
            nervix_primitives::task::consume_budget().await;
            let due_in = deadline
                .remaining()
                .max(self.coordinator.task_grace_period());
            let stays = nervix_primitives::select! {
                biased;
                () = self.leaves(&position) => false,
                () = nervix_primitives::declare_timer!(deadline, "Names a teardown step that outstays the shutdown timeout", sleep(due_in)) => true,
            };
            if stays {
                position.report(deadline);
                self.leaves(&position).await;
            }
        }
    }

    /// What the teardown is on, or `None` once it has ended.
    fn position(&mut self) -> Option<TeardownPosition> {
        let step = self.coordinator.progress().teardown_step?;
        let runtime = if step == TerminalTeardownStep::Runtime {
            Some(self.runtime_step.borrow_and_update().clone())
        } else {
            None
        };
        Some(TeardownPosition { step, runtime })
    }

    /// Waits until the teardown is no longer on `position`.
    async fn leaves(&mut self, position: &TeardownPosition) {
        while self.position().as_ref() == Some(position) {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::select! {
                biased;
                () = self.coordinator.teardown_left(position.step) => {}
                changed = self.runtime_step.changed(), if position.runtime.is_some() => {
                    changed.assured(
                        "the teardown holds the runtime, which holds the sender, until the \
                         runtime has stopped",
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use futures_util::future::join;
    use nervix_models::DomainName;

    use super::*;
    use crate::{
        application::shutdown::{ShutdownMoveOutcome, ShutdownPhaseOutcome},
        captured_logs::CapturedLogs,
    };

    const TIMEOUT: Duration = Duration::from_secs(60);
    const WITHIN_TIMEOUT: Duration = Duration::from_secs(59);
    const GRACE: Duration = Duration::from_secs(2);
    const WITHIN_GRACE: Duration = Duration::from_secs(1);
    const PAST_GRACE: Duration = Duration::from_secs(3);

    /// A coordinator whose moves have just begun.
    fn moving() -> ShutdownCoordinator {
        let coordinator = ShutdownCoordinator::new(TIMEOUT, GRACE);
        coordinator.request_stop();
        coordinator.stop_admission();
        coordinator.begin_save(ShutdownPhaseOutcome::Completed);
        coordinator.begin_moves(ShutdownPhaseOutcome::Completed);
        coordinator
    }

    fn domain() -> DomainName {
        DomainName::try_from("held").expect("an identifier-shaped domain name")
    }

    /// Runs the report of a terminal teardown beside `teardown`, which takes it to its end, and
    /// returns the records the report made.
    async fn reported(
        coordinator: &ShutdownCoordinator,
        runtime_step: watch::Receiver<RuntimeStopStep>,
        teardown: impl std::future::Future<Output = ()>,
    ) -> Vec<String> {
        let logs = CapturedLogs::default();
        // `#[nervix_primitives::test]` runs the whole future on the calling thread, so the
        // thread-local default the guard installs stays in force across the await.
        let guard = tracing::subscriber::set_default(logs.subscriber());
        let report = TerminalTeardownReport::new(coordinator.clone(), runtime_step);
        join(report.run(), teardown).await;
        drop(guard);
        logs.contents()
            .lines()
            .filter(|line| {
                line.contains("terminal teardown is still running past the shutdown timeout")
            })
            .map(str::to_string)
            .collect()
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn a_teardown_that_ends_within_the_shutdown_timeout_is_not_reported() {
        let coordinator = moving();
        coordinator.begin_terminal_teardown(ShutdownMoveOutcome::NowhereToMove);
        let (_runtime, runtime_step) = watch::channel(RuntimeStopStep::NotStopping);
        let reported = reported(&coordinator, runtime_step, async {
            sleep(WITHIN_TIMEOUT).await;
            coordinator.finish(ShutdownPhaseOutcome::Completed);
        })
        .await;
        assert_eq!(reported, Vec::<String>::new());
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn a_teardown_past_the_shutdown_timeout_names_each_step_it_stays_on() {
        let coordinator = moving();
        coordinator.begin_terminal_teardown(ShutdownMoveOutcome::NowhereToMove);
        let (runtime, runtime_step) = watch::channel(RuntimeStopStep::NotStopping);
        let reported = reported(&coordinator, runtime_step, async {
            // The step the teardown is on as the timeout passes has long outlasted the grace.
            sleep(TIMEOUT).await;
            sleep(WITHIN_GRACE).await;
            coordinator.enter_teardown_step(TerminalTeardownStep::ServiceTasks);
            sleep(WITHIN_GRACE).await;
            runtime.send_replace(RuntimeStopStep::Ingestors { domain: domain() });
            coordinator.enter_teardown_step(TerminalTeardownStep::Runtime);
            sleep(PAST_GRACE).await;
            runtime.send_replace(RuntimeStopStep::Execution { domain: domain() });
            sleep(WITHIN_GRACE).await;
            runtime.send_replace(RuntimeStopStep::SnapshotWrites);
            sleep(PAST_GRACE).await;
            coordinator.enter_teardown_step(TerminalTeardownStep::FailureDetection);
            sleep(WITHIN_GRACE).await;
            coordinator.enter_teardown_step(TerminalTeardownStep::Consensus);
            sleep(PAST_GRACE).await;
            coordinator.finish(ShutdownPhaseOutcome::Completed);
        })
        .await;

        struct Expected {
            step: &'static str,
            runtime: Option<&'static str>,
        }
        let expected = [
            Expected {
                step: "step=stopping the background tasks",
                runtime: None,
            },
            Expected {
                step: "step=stopping the runtime",
                runtime: Some("runtime=stopping the ingestors of domain 'held'"),
            },
            Expected {
                step: "step=stopping the runtime",
                runtime: Some("runtime=writing the last snapshots"),
            },
            Expected {
                step: "step=stopping consensus",
                runtime: None,
            },
        ];
        assert_eq!(reported.len(), expected.len(), "{reported:#?}");
        for (record, expected) in reported.iter().zip(expected) {
            assert!(record.contains("WARN"), "{record}");
            assert!(record.contains(expected.step), "{record}");
            assert!(record.contains("timeout=1m"), "{record}");
            match expected.runtime {
                Some(runtime) => assert!(record.contains(runtime), "{record}"),
                None => assert!(!record.contains("runtime="), "{record}"),
            }
        }
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn a_teardown_that_begins_past_the_shutdown_timeout_names_only_a_step_it_stays_on() {
        let coordinator = moving();
        let (_runtime, runtime_step) = watch::channel(RuntimeStopStep::NotStopping);
        sleep(TIMEOUT).await;
        coordinator.begin_terminal_teardown(ShutdownMoveOutcome::Disrupted);
        let reported = reported(&coordinator, runtime_step, async {
            for step in [
                TerminalTeardownStep::ServiceTasks,
                TerminalTeardownStep::Installations,
                TerminalTeardownStep::Runtime,
                TerminalTeardownStep::FailureDetection,
                TerminalTeardownStep::Consensus,
                TerminalTeardownStep::Membership,
                TerminalTeardownStep::Interconnect,
            ] {
                sleep(WITHIN_GRACE).await;
                coordinator.enter_teardown_step(step);
            }
            sleep(WITHIN_GRACE).await;
            coordinator.enter_teardown_step(TerminalTeardownStep::Storage);
            sleep(PAST_GRACE).await;
            coordinator.finish(ShutdownPhaseOutcome::Completed);
        })
        .await;
        assert_eq!(reported.len(), 1, "{reported:#?}");
        assert!(
            reported[0].contains("step=closing the stores"),
            "{reported:#?}"
        );
    }
}
