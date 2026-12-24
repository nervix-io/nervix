//! The process-wide application shutdown lifecycle.
//!
//! Layer: control plane.
//!
//! - **Owns.** The ordered transition from a stop request through admission shutdown and the cut
//!   of the client connections it leaves open, the save of what the node holds, the moves of its
//!   saved work to other nodes under the shutdown timeout, terminal teardown and the step it is on,
//!   and the outcome reported to the process boundary.
//! - **Depends on.** Tokio signaling primitives and monotonic time.
//! - **Must not know.** Which listeners, control-plane services, or runtime tasks observe each
//!   lifecycle signal.
//!
//! Only the moves have a deadline. The save waits only for work already in motion, which ends on
//! its own, and every task terminal teardown stops is given its own grace. A save or a teardown
//! that hangs is ended by the platform's supervisor, not by the node. The coordinator records the
//! step terminal teardown is on, so a teardown that lasts longer than it should names that step, and
//! the moment the teardown finished, from which the process's exit is bounded.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::time::Duration;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::{
    sync::{Arc, CancellationToken, watch},
    time::Instant,
};
use tracing::info;

mod fatal;
mod settings;
use fatal::FatalAction;
pub(in crate::application) use fatal::{FatalCause, FatalReport, PublicListenerKind, ServiceEnd};
pub use settings::{FatalShutdownTimeout, ShutdownSettings, ShutdownTimeout, TaskGracePeriod};

/// The shutdown timeout's default, which the application's argument tests compare with: how long a
/// stopping node's work may take to move to other nodes once the node has saved it.
#[cfg(test)]
pub(super) const DEFAULT_SHUTDOWN_TIMEOUT: Duration = ShutdownTimeout::DEFAULT;

/// The deadline of a stopping node's moves: the shutdown timeout, counted from the moment the node
/// finished saving what it holds.
///
/// It keeps the instant the moves began and the timeout measured from it rather than a single
/// instant, so a configured timeout of any length cannot overflow the monotonic clock.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ShutdownDeadline {
    started_at: Instant,
    timeout: Duration,
}

impl ShutdownDeadline {
    /// The deadline of moves that begin now and may take `timeout`.
    pub(in crate::application) fn starting_now(timeout: Duration) -> Self {
        Self {
            started_at: Instant::now(),
            timeout,
        }
    }

    /// The time left before the deadline, which is zero once it has passed.
    pub fn remaining(self) -> Duration {
        self.timeout
            .checked_sub(self.started_at.elapsed())
            .unwrap_or(Duration::ZERO)
    }

    pub fn has_passed(self) -> bool {
        self.started_at.elapsed() >= self.timeout
    }

    /// The shutdown timeout this deadline was counted with.
    pub fn timeout(self) -> Duration {
        self.timeout
    }

    /// The instant the deadline passes, or `None` when a timeout that long reaches past the
    /// monotonic clock, so the deadline never comes.
    pub fn passes_at(self) -> Option<Instant> {
        self.started_at.checked_add(self.timeout)
    }
}

/// The immutable request that starts one application shutdown lifecycle.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ShutdownRequest {
    requested_at: Instant,
}

impl ShutdownRequest {
    /// When the first stop request was accepted.
    pub fn requested_at(self) -> Instant {
        self.requested_at
    }
}

/// Whether this caller started shutdown or observed an existing request.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ShutdownRequestOutcome {
    Accepted(ShutdownRequest),
    AlreadyRequested(ShutdownRequest),
}

/// The application phase currently owned by the coordinator.
///
/// Phases are declared in the order a shutdown moves through them, so a later phase compares
/// greater than every phase before it.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum ShutdownPhase {
    Serving,
    StopRequested,
    /// The node takes no new work, lets the work in motion come to rest and saves what it holds.
    Saving,
    /// The node's saved work moves to other nodes, within the shutdown timeout.
    Moving,
    TerminalTeardown,
    Finished,
}

/// The steps of terminal teardown, in the order the node takes them.
///
/// Steps are declared in that order, so a later step compares greater than every step before it.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, strum::Display, strum::EnumString)]
pub enum TerminalTeardownStep {
    /// The background tasks stop, each within the task grace period, except what the runtime's stop
    /// relies on.
    #[strum(to_string = "stopping the background tasks")]
    BackgroundTasks,
    /// The service tasks the node still tracks end.
    #[strum(to_string = "ending the service tasks")]
    ServiceTasks,
    /// The installation of the committed state under way ends, and the node keeps the installation
    /// turn from then on.
    #[strum(to_string = "finishing the installation of the committed state")]
    Installations,
    /// The runtime stops the domain executions it still runs and the services behind them.
    #[strum(to_string = "stopping the runtime")]
    Runtime,
    /// Failure detection, which the runtime's stop relies on, stops.
    #[strum(to_string = "stopping failure detection")]
    FailureDetection,
    /// Consensus stops.
    #[strum(to_string = "stopping consensus")]
    Consensus,
    /// The node's advertisement that it is terminating propagates, and its cluster membership ends.
    #[strum(to_string = "leaving cluster membership")]
    Membership,
    /// The interconnect stops.
    #[strum(to_string = "stopping the interconnect")]
    Interconnect,
    /// The node's stores close.
    #[strum(to_string = "closing the stores")]
    Storage,
}

/// Where a shutdown stands, read at one moment.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ShutdownProgress {
    pub phase: ShutdownPhase,
    /// The step terminal teardown is on, while the node is in terminal teardown.
    pub teardown_step: Option<TerminalTeardownStep>,
    /// The deadline of the node's moves, once they have begun.
    pub moves_deadline: Option<ShutdownDeadline>,
}

/// How a shutdown phase without a deadline ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq, strum::EnumString)]
pub enum ShutdownPhaseOutcome {
    /// The phase finished its contract.
    Completed,
    /// The phase finished but had to leave work behind, such as a task that outlived its grace or
    /// a leader that did not answer.
    Abandoned,
}

impl ShutdownPhaseOutcome {
    pub(in crate::application) fn combine(self, other: Self) -> Self {
        match (self, other) {
            (Self::Abandoned, _) | (_, Self::Abandoned) => Self::Abandoned,
            (Self::Completed, Self::Completed) => Self::Completed,
        }
    }
}

/// How the moves of a stopping node's saved work ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq, strum::EnumString)]
pub enum ShutdownMoveOutcome {
    /// Every unit of the node moved to another node.
    Moved,
    /// No other node can take the node's work, so every unit stays saved on this node, and a
    /// restart restores it. The stop is a success.
    NowhereToMove,
    /// The shutdown timeout passed, or a move failed, while another node could have taken the
    /// work: the units that did not move stay saved on this node, and the cluster is disrupted
    /// until it restarts.
    Disrupted,
}

/// The terminal report shared with signal handlers and other process boundaries.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ShutdownOutcome {
    pub stop_admission: ShutdownPhaseOutcome,
    pub save: ShutdownPhaseOutcome,
    pub moves: ShutdownMoveOutcome,
    pub terminal_teardown: ShutdownPhaseOutcome,
}

impl ShutdownOutcome {
    /// Whether the node left work it could have moved, which a process reports as a failed
    /// shutdown.
    pub fn disrupted(self) -> bool {
        self.moves == ShutdownMoveOutcome::Disrupted
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CoordinatorState {
    Serving,
    StopRequested {
        request: ShutdownRequest,
    },
    Saving {
        request: ShutdownRequest,
        stop_admission: ShutdownPhaseOutcome,
    },
    Moving {
        request: ShutdownRequest,
        stop_admission: ShutdownPhaseOutcome,
        save: ShutdownPhaseOutcome,
        deadline: ShutdownDeadline,
    },
    TerminalTeardown {
        request: ShutdownRequest,
        stop_admission: ShutdownPhaseOutcome,
        save: ShutdownPhaseOutcome,
        moves: ShutdownMoveOutcome,
        deadline: ShutdownDeadline,
        step: TerminalTeardownStep,
    },
    Finished {
        request: ShutdownRequest,
        outcome: ShutdownOutcome,
        deadline: ShutdownDeadline,
        /// When terminal teardown finished.
        finished_at: Instant,
    },
}

impl CoordinatorState {
    fn phase(self) -> ShutdownPhase {
        match self {
            Self::Serving => ShutdownPhase::Serving,
            Self::StopRequested { .. } => ShutdownPhase::StopRequested,
            Self::Saving { .. } => ShutdownPhase::Saving,
            Self::Moving { .. } => ShutdownPhase::Moving,
            Self::TerminalTeardown { .. } => ShutdownPhase::TerminalTeardown,
            Self::Finished { .. } => ShutdownPhase::Finished,
        }
    }

    fn request(self) -> Option<ShutdownRequest> {
        match self {
            Self::Serving => None,
            Self::StopRequested { request }
            | Self::Saving { request, .. }
            | Self::Moving { request, .. }
            | Self::TerminalTeardown { request, .. }
            | Self::Finished { request, .. } => Some(request),
        }
    }

    fn outcome(self) -> Option<ShutdownOutcome> {
        match self {
            Self::Finished { outcome, .. } => Some(outcome),
            Self::Serving
            | Self::StopRequested { .. }
            | Self::Saving { .. }
            | Self::Moving { .. }
            | Self::TerminalTeardown { .. } => None,
        }
    }

    fn moves_deadline(self) -> Option<ShutdownDeadline> {
        match self {
            Self::Serving | Self::StopRequested { .. } | Self::Saving { .. } => None,
            Self::Moving { deadline, .. }
            | Self::TerminalTeardown { deadline, .. }
            | Self::Finished { deadline, .. } => Some(deadline),
        }
    }

    fn teardown_finished_at(self) -> Option<Instant> {
        match self {
            Self::Finished { finished_at, .. } => Some(finished_at),
            Self::Serving
            | Self::StopRequested { .. }
            | Self::Saving { .. }
            | Self::Moving { .. }
            | Self::TerminalTeardown { .. } => None,
        }
    }

    fn teardown_step(self) -> Option<TerminalTeardownStep> {
        match self {
            Self::TerminalTeardown { step, .. } => Some(step),
            Self::Serving
            | Self::StopRequested { .. }
            | Self::Saving { .. }
            | Self::Moving { .. }
            | Self::Finished { .. } => None,
        }
    }

    fn progress(self) -> ShutdownProgress {
        ShutdownProgress {
            phase: self.phase(),
            teardown_step: self.teardown_step(),
            moves_deadline: self.moves_deadline(),
        }
    }
}

struct ShutdownCoordinatorInner {
    task_grace_period: Duration,
    /// How long the moves may take once the node has saved what it holds.
    timeout: Duration,
    fatal: fatal::FatalShutdown,
    state: watch::Sender<CoordinatorState>,
    stop_requested: CancellationToken,
    admission_shutdown: CancellationToken,
    /// Cancelled once the client connections the public listeners still hold after admission
    /// closed are cut.
    connections_cut: CancellationToken,
    /// Cancelled when terminal teardown begins. The services the save and the moves rely on stay
    /// alive until then.
    drain_support_shutdown: CancellationToken,
    /// Cancelled once terminal teardown has stopped the runtime. The services the runtime's stop
    /// relies on stay alive until then.
    runtime_support_shutdown: CancellationToken,
}

/// A cloneable handle over the single owner of the application shutdown lifecycle.
#[derive(Clone)]
pub struct ShutdownCoordinator {
    inner: Arc<ShutdownCoordinatorInner>,
}

impl std::fmt::Debug for ShutdownCoordinator {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ShutdownCoordinator")
            .field("timeout", &self.inner.timeout)
            .field("phase", &self.phase())
            .field("request", &self.request())
            .finish_non_exhaustive()
    }
}

impl Default for ShutdownCoordinator {
    fn default() -> Self {
        Self::from_settings(ShutdownSettings::default())
    }
}

impl ShutdownCoordinator {
    /// A coordinator whose moves, once a stop is requested and the node has saved what it holds,
    /// must finish within `timeout`, and whose tasks each have `task_grace_period` to stop.
    pub fn new(timeout: Duration, task_grace_period: Duration) -> Self {
        Self::with_timeouts(
            timeout,
            task_grace_period,
            ShutdownSettings::default().fatal_shutdown_timeout(),
        )
    }

    pub(in crate::application) fn from_settings(settings: ShutdownSettings) -> Self {
        Self::with_timeouts(
            settings.shutdown_timeout(),
            settings.task_grace_period(),
            settings.fatal_shutdown_timeout(),
        )
    }

    fn with_timeouts(timeout: Duration, task_grace_period: Duration, fatal: Duration) -> Self {
        let (state, _) = watch::channel(CoordinatorState::Serving);
        Self {
            inner: Arc::new(ShutdownCoordinatorInner {
                task_grace_period,
                timeout,
                fatal: fatal::FatalShutdown::new(fatal),
                state,
                stop_requested: CancellationToken::new(),
                admission_shutdown: CancellationToken::new(),
                connections_cut: CancellationToken::new(),
                drain_support_shutdown: CancellationToken::new(),
                runtime_support_shutdown: CancellationToken::new(),
            }),
        }
    }

    #[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
    pub(in crate::application) fn fatal_process_reports(
        &self,
    ) -> nervix_primitives::sync::blocking::mpsc::Receiver<FatalReport> {
        self.inner.fatal.install_process()
    }

    pub(in crate::application) fn fatal_report(&self) -> Option<FatalReport> {
        self.inner.fatal.present()
    }

    pub(in crate::application) fn stop_after_fatal_service_failure(&self, cause: FatalCause) {
        let first = self.inner.fatal.record(cause, FatalAction::Graceful);
        self.request_stop();
        if first {
            tracing::error!(%cause, "fatal service failure; stopping this node");
        }
    }

    /// Requires the process to exit at once for `cause`. Returns whether `cause` is the node's
    /// first fatal failure.
    pub(in crate::application) fn require_immediate_fatal_exit(&self, cause: FatalCause) -> bool {
        self.inner.fatal.record(cause, FatalAction::Immediate)
    }

    /// The handle every owner of the node's own files runs its storage operations through. A
    /// fault of that storage is the node's immediate fatal cause.
    pub(in crate::application) fn node_files(&self) -> crate::node_files::NodeFiles {
        let shutdown = self.clone();
        crate::node_files::NodeFiles::owned_by(move |fault| {
            shutdown.stop_after_node_file_fault(fault);
        })
    }

    /// Records a storage fault in a node-owned file as an immediate fatal cause, without starting
    /// the graceful stop, whose save would write to the storage that just failed. In a process the
    /// native watchdog ends, the thread that saw the fault waits for that end instead of returning
    /// to work that would touch the failed storage again. A node sharing its process records the
    /// cause and returns, and the operation reports its ordinary error.
    fn stop_after_node_file_fault(&self, fault: crate::node_files::NodeFileFault) {
        let cause = FatalCause::NodeFile(fault);
        self.inner.fatal.record(cause, FatalAction::Immediate);
        tracing::error!(%cause, "a node-owned file failed; ending this process without saving");
        #[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
        if self.inner.fatal.supervises_process() {
            loop {
                // The native watchdog exits the process even if this thread is never woken.
                nervix_primitives::thread::park();
            }
        }
    }

    /// Starts shutdown exactly once. Every later request observes that same request, so none can
    /// restart it.
    pub fn request_stop(&self) -> ShutdownRequestOutcome {
        let mut outcome = None;
        self.inner.state.send_if_modified(|state| {
            let existing = state.request();
            match existing {
                Some(existing) => {
                    outcome = Some(ShutdownRequestOutcome::AlreadyRequested(existing));
                    false
                }
                None => {
                    let requested = ShutdownRequest {
                        requested_at: Instant::now(),
                    };
                    *state = CoordinatorState::StopRequested { request: requested };
                    outcome = Some(ShutdownRequestOutcome::Accepted(requested));
                    true
                }
            }
        });
        let outcome = outcome.assured(
            "the state update closure always records either the accepted or existing request",
        );
        if let ShutdownRequestOutcome::Accepted(_) = outcome {
            self.inner.stop_requested.cancel();
        }
        outcome
    }

    pub fn phase(&self) -> ShutdownPhase {
        self.inner.state.borrow().phase()
    }

    pub fn request(&self) -> Option<ShutdownRequest> {
        self.inner.state.borrow().request()
    }

    pub fn outcome(&self) -> Option<ShutdownOutcome> {
        self.inner.state.borrow().outcome()
    }

    /// The deadline of the node's moves, once they have begun.
    pub fn moves_deadline(&self) -> Option<ShutdownDeadline> {
        self.inner.state.borrow().moves_deadline()
    }

    /// The time each listener or background task has to stop cooperatively, and the process has to
    /// exit once terminal teardown has finished.
    pub(in crate::application) fn task_grace_period(&self) -> Duration {
        self.inner.task_grace_period
    }

    /// When terminal teardown finished, once it has.
    pub fn teardown_finished_at(&self) -> Option<Instant> {
        self.inner.state.borrow().teardown_finished_at()
    }

    /// Waits for the first stop request.
    pub async fn requested(&self) -> ShutdownRequest {
        self.inner.stop_requested.cancelled().await;
        self.request()
            .assured("the coordinator stores the request before publishing its stop signal")
    }

    /// Waits until all shutdown phases have reported their outcome.
    pub async fn completion(&self) -> ShutdownOutcome {
        let mut state = self.inner.state.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            let outcome = state.borrow().outcome();
            if let Some(outcome) = outcome {
                return outcome;
            }
            state.changed().await.assured(
                "this coordinator handle retains the lifecycle state sender while it waits",
            );
        }
    }

    pub(in crate::application) fn admission_token(&self) -> CancellationToken {
        self.inner.admission_shutdown.clone()
    }

    /// The signal that cuts the client connections a public listener accepted.
    pub(in crate::application) fn connections_cut_token(&self) -> CancellationToken {
        self.inner.connections_cut.clone()
    }

    /// The signal that ends the services the save and the moves rely on, cancelled when terminal
    /// teardown begins.
    pub(in crate::application) fn drain_support_token(&self) -> CancellationToken {
        self.inner.drain_support_shutdown.clone()
    }

    /// The signal that ends the services the runtime's stop relies on, cancelled once terminal
    /// teardown has left [`TerminalTeardownStep::Runtime`].
    pub(in crate::application) fn runtime_support_token(&self) -> CancellationToken {
        self.inner.runtime_support_shutdown.clone()
    }

    /// Where the shutdown stands, read at one moment.
    pub fn progress(&self) -> ShutdownProgress {
        self.inner.state.borrow().progress()
    }

    /// Waits until terminal teardown has left `step`, for a later step or for its end.
    pub(in crate::application) async fn teardown_left(&self, step: TerminalTeardownStep) {
        let mut state = self.inner.state.subscribe();
        while state.borrow_and_update().teardown_step() == Some(step) {
            nervix_primitives::task::consume_budget().await;
            state.changed().await.assured(
                "this coordinator handle retains the lifecycle state sender while it waits",
            );
        }
    }

    pub(in crate::application) fn stop_admission(&self) {
        self.request()
            .assured("the composition root stops admission only after a stop request");
        self.inner.admission_shutdown.cancel();
    }

    /// Cuts every client connection the public listeners still hold. Admission closed before, so
    /// the sessions those connections carry have already been told why they end.
    pub(in crate::application) fn cut_connections(&self) {
        if !self.inner.admission_shutdown.is_cancelled() {
            None::<()>.assured(
                "the composition root cuts the public listeners' connections only after it closed \
                 admission",
            );
        }
        self.inner.connections_cut.cancel();
    }

    pub(in crate::application) fn begin_save(&self, stop_admission: ShutdownPhaseOutcome) {
        let transitioned = self.inner.state.send_if_modified(|state| {
            let CoordinatorState::StopRequested { request } = *state else {
                return false;
            };
            *state = CoordinatorState::Saving {
                request,
                stop_admission,
            };
            true
        });
        if !transitioned {
            None::<()>.assured(
                "the composition root begins the save once after it completes admission shutdown",
            );
        }
        info!(
            outcome = ?stop_admission,
            "shutdown admission phase finished"
        );
    }

    /// Begins the moves once the node has saved what it holds, and returns their deadline: the
    /// shutdown timeout, counted from now.
    pub(in crate::application) fn begin_moves(
        &self,
        save: ShutdownPhaseOutcome,
    ) -> ShutdownDeadline {
        let deadline = ShutdownDeadline::starting_now(self.inner.timeout);
        let transitioned = self.inner.state.send_if_modified(|state| {
            let CoordinatorState::Saving {
                request,
                stop_admission,
            } = *state
            else {
                return false;
            };
            *state = CoordinatorState::Moving {
                request,
                stop_admission,
                save,
                deadline,
            };
            true
        });
        if !transitioned {
            None::<()>.assured("the composition root begins the moves once after the save");
        }
        info!(outcome = ?save, "shutdown save phase finished");
        deadline
    }

    pub(in crate::application) fn begin_terminal_teardown(&self, moves: ShutdownMoveOutcome) {
        let transitioned = self.inner.state.send_if_modified(|state| {
            let CoordinatorState::Moving {
                request,
                stop_admission,
                save,
                deadline,
            } = *state
            else {
                return false;
            };
            *state = CoordinatorState::TerminalTeardown {
                request,
                stop_admission,
                save,
                moves,
                deadline,
                step: TerminalTeardownStep::BackgroundTasks,
            };
            true
        });
        if !transitioned {
            None::<()>
                .assured("the composition root begins terminal teardown once after the moves end");
        }
        self.inner.drain_support_shutdown.cancel();
        info!(outcome = ?moves, "shutdown move phase finished");
    }

    /// Moves terminal teardown on to `step`, which comes after the step it is on. Once it has left
    /// [`TerminalTeardownStep::Runtime`], the services the runtime's stop relies on end.
    pub(in crate::application) fn enter_teardown_step(&self, step: TerminalTeardownStep) {
        let entered = self.inner.state.send_if_modified(|state| {
            let CoordinatorState::TerminalTeardown { step: current, .. } = state else {
                return false;
            };
            if step <= *current {
                return false;
            }
            *current = step;
            true
        });
        if !entered {
            None::<()>.assured(
                "the composition root takes each terminal-teardown step once, in their order",
            );
        }
        if step > TerminalTeardownStep::Runtime {
            self.inner.runtime_support_shutdown.cancel();
        }
    }

    pub(in crate::application) fn finish(&self, terminal_teardown: ShutdownPhaseOutcome) {
        let transitioned = self.inner.state.send_if_modified(|state| {
            let CoordinatorState::TerminalTeardown {
                request,
                stop_admission,
                save,
                moves,
                deadline,
                ..
            } = *state
            else {
                return false;
            };
            *state = CoordinatorState::Finished {
                request,
                outcome: ShutdownOutcome {
                    stop_admission,
                    save,
                    moves,
                    terminal_teardown,
                },
                deadline,
                finished_at: Instant::now(),
            };
            true
        });
        if !transitioned {
            None::<()>.assured(
                "the composition root reports terminal teardown once after that phase finishes",
            );
        }
        info!(
            outcome = ?terminal_teardown,
            "shutdown terminal-teardown phase finished"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn coordinator_with_timeout(timeout: Duration) -> ShutdownCoordinator {
        ShutdownCoordinator::new(timeout, ShutdownSettings::default().task_grace_period())
    }

    /// A node that shares its process records a storage fault in its own files as the immediate
    /// fatal cause, starts no graceful stop that would save to the failed storage, and returns the
    /// ordinary error to the operation that saw it.
    #[nervix_primitives::test]
    async fn a_storage_fault_in_a_node_owned_file_requires_an_immediate_exit() {
        use crate::node_files::{NodeFile, NodeFileOperation};

        let coordinator = coordinator_with_timeout(Duration::from_secs(30));
        let files = coordinator.node_files();
        let error = files
            .attempt(NodeFile::ResourceManifest, NodeFileOperation::Read, || {
                Err::<(), _>(std::io::Error::from_raw_os_error(libc::EIO))
            })
            .expect_err("the failed read returns its error to the in-process node");
        assert_eq!(error.raw_os_error(), Some(libc::EIO));

        let report = coordinator
            .fatal_report()
            .expect("the storage fault is the node's fatal cause");
        let FatalCause::NodeFile(fault) = report.primary else {
            panic!("the primary cause names the node-owned file: {report:?}");
        };
        assert_eq!(fault.file, NodeFile::ResourceManifest);
        assert_eq!(fault.operation, NodeFileOperation::Read);
        assert_eq!(report.immediate, Some(report.primary));
        assert_eq!(
            coordinator.request(),
            None,
            "no graceful stop saves to the failed storage"
        );
        assert_eq!(
            report.primary.to_string(),
            format!(
                "node-owned file failed: read of resource manifest: {}",
                std::io::Error::from_raw_os_error(libc::EIO)
            )
        );

        drop(
            files.attempt(NodeFile::ResourceContent, NodeFileOperation::Read, || {
                Err::<(), _>(std::io::Error::from_raw_os_error(libc::ENOENT))
            }),
        );
        assert_eq!(
            coordinator.fatal_report(),
            Some(report),
            "an ordinary absence changes nothing"
        );
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn repeated_stop_requests_keep_the_first_request() {
        let coordinator = coordinator_with_timeout(Duration::from_secs(30));
        let ShutdownRequestOutcome::Accepted(first) = coordinator.request_stop() else {
            panic!("the first stop request must start shutdown");
        };

        nervix_primitives::time::advance(Duration::from_secs(10)).await;
        let repeated = coordinator.request_stop();

        assert_eq!(repeated, ShutdownRequestOutcome::AlreadyRequested(first));
        assert_eq!(coordinator.request(), Some(first));
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn the_shutdown_timeout_starts_when_the_save_finishes() {
        let coordinator = coordinator_with_timeout(Duration::from_secs(30));
        coordinator.request_stop();
        coordinator.stop_admission();
        coordinator.begin_save(ShutdownPhaseOutcome::Completed);
        assert_eq!(coordinator.moves_deadline(), None);

        nervix_primitives::time::advance(Duration::from_secs(100)).await;
        let deadline = coordinator.begin_moves(ShutdownPhaseOutcome::Completed);

        assert_eq!(coordinator.phase(), ShutdownPhase::Moving);
        assert_eq!(coordinator.moves_deadline(), Some(deadline));
        assert_eq!(deadline.remaining(), Duration::from_secs(30));
        assert_eq!(deadline.timeout(), Duration::from_secs(30));
        assert!(!deadline.has_passed());

        nervix_primitives::time::advance(Duration::from_secs(30)).await;
        assert_eq!(deadline.remaining(), Duration::ZERO);
        assert!(deadline.has_passed());
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn the_coordinator_records_when_terminal_teardown_finished() {
        let coordinator = coordinator_with_timeout(Duration::from_secs(30));
        coordinator.request_stop();
        coordinator.stop_admission();
        coordinator.begin_save(ShutdownPhaseOutcome::Completed);
        coordinator.begin_moves(ShutdownPhaseOutcome::Completed);
        coordinator.begin_terminal_teardown(ShutdownMoveOutcome::NowhereToMove);
        assert_eq!(coordinator.teardown_finished_at(), None);

        nervix_primitives::time::advance(Duration::from_secs(5)).await;
        let finishing = Instant::now();
        coordinator.finish(ShutdownPhaseOutcome::Completed);

        assert_eq!(coordinator.teardown_finished_at(), Some(finishing));
    }

    #[test]
    fn an_abandoned_phase_outweighs_a_completed_one() {
        assert_eq!(
            ShutdownPhaseOutcome::Completed.combine(ShutdownPhaseOutcome::Completed),
            ShutdownPhaseOutcome::Completed
        );
        assert_eq!(
            ShutdownPhaseOutcome::Completed.combine(ShutdownPhaseOutcome::Abandoned),
            ShutdownPhaseOutcome::Abandoned
        );
        assert_eq!(
            ShutdownPhaseOutcome::Abandoned.combine(ShutdownPhaseOutcome::Completed),
            ShutdownPhaseOutcome::Abandoned
        );
    }

    #[test]
    fn only_moves_left_unfinished_make_a_disrupted_shutdown() {
        let finished = |moves| ShutdownOutcome {
            stop_admission: ShutdownPhaseOutcome::Completed,
            save: ShutdownPhaseOutcome::Completed,
            moves,
            terminal_teardown: ShutdownPhaseOutcome::Abandoned,
        };
        assert!(!finished(ShutdownMoveOutcome::Moved).disrupted());
        assert!(!finished(ShutdownMoveOutcome::NowhereToMove).disrupted());
        assert!(finished(ShutdownMoveOutcome::Disrupted).disrupted());
    }

    #[nervix_primitives::test]
    async fn what_the_runtime_stop_relies_on_stays_live_until_terminal_teardown_has_left_its_step()
    {
        let coordinator = ShutdownCoordinator::default();
        let runtime_support = coordinator.runtime_support_token();
        coordinator.request_stop();
        coordinator.stop_admission();
        coordinator.begin_save(ShutdownPhaseOutcome::Completed);
        coordinator.begin_moves(ShutdownPhaseOutcome::Completed);
        assert_eq!(coordinator.progress().teardown_step, None);

        coordinator.begin_terminal_teardown(ShutdownMoveOutcome::NowhereToMove);
        assert_eq!(
            coordinator.progress().teardown_step,
            Some(TerminalTeardownStep::BackgroundTasks)
        );
        assert!(!runtime_support.is_cancelled());
        for step in [
            TerminalTeardownStep::ServiceTasks,
            TerminalTeardownStep::Installations,
            TerminalTeardownStep::Runtime,
        ] {
            coordinator.enter_teardown_step(step);
            assert_eq!(coordinator.progress().teardown_step, Some(step));
            assert!(
                !runtime_support.is_cancelled(),
                "what the runtime's stop relies on ended while teardown was {step}"
            );
        }
        let left_the_runtime = coordinator.teardown_left(TerminalTeardownStep::Runtime);
        coordinator.enter_teardown_step(TerminalTeardownStep::FailureDetection);
        left_the_runtime.await;
        assert!(runtime_support.is_cancelled());
        for step in [
            TerminalTeardownStep::Consensus,
            TerminalTeardownStep::Membership,
            TerminalTeardownStep::Interconnect,
            TerminalTeardownStep::Storage,
        ] {
            coordinator.enter_teardown_step(step);
            assert_eq!(coordinator.progress().teardown_step, Some(step));
        }
        let left_the_storage = coordinator.teardown_left(TerminalTeardownStep::Storage);
        coordinator.finish(ShutdownPhaseOutcome::Completed);
        left_the_storage.await;
        assert_eq!(coordinator.progress().teardown_step, None);
    }

    #[nervix_primitives::test]
    async fn the_services_the_save_and_the_moves_rely_on_stay_live_until_terminal_teardown() {
        let coordinator = ShutdownCoordinator::default();
        let admission = coordinator.admission_token();
        let drain_support = coordinator.drain_support_token();

        coordinator.request_stop();
        coordinator.stop_admission();
        assert!(admission.is_cancelled());
        assert!(!drain_support.is_cancelled());

        coordinator.begin_save(ShutdownPhaseOutcome::Completed);
        assert_eq!(coordinator.phase(), ShutdownPhase::Saving);
        assert!(!drain_support.is_cancelled());

        coordinator.begin_moves(ShutdownPhaseOutcome::Completed);
        assert_eq!(coordinator.phase(), ShutdownPhase::Moving);
        assert!(!drain_support.is_cancelled());

        coordinator.begin_terminal_teardown(ShutdownMoveOutcome::NowhereToMove);
        assert!(drain_support.is_cancelled());
        coordinator.finish(ShutdownPhaseOutcome::Completed);

        let outcome = coordinator.completion().await;
        assert_eq!(
            outcome,
            ShutdownOutcome {
                stop_admission: ShutdownPhaseOutcome::Completed,
                save: ShutdownPhaseOutcome::Completed,
                moves: ShutdownMoveOutcome::NowhereToMove,
                terminal_teardown: ShutdownPhaseOutcome::Completed,
            }
        );
        assert!(!outcome.disrupted());
    }
}

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests {
    use nervix_model_harness::shuttle::{check_pct, check_random};
    use nervix_primitives::thread;
    use shuttle::future::block_on;

    use super::*;
    use crate::application::test_fixtures::{
        FAR_FUTURE_SHUTDOWN_TIMEOUT, shut_down_in_phase_order,
    };

    const MODEL_THREAD_JOINS: &str =
        "Shuttle fails the whole execution when a model thread panics, so no join observes one";
    const PCT_DEPTH: usize = 3;
    const PCT_ITERATIONS: usize = 1_000;
    const RANDOM_ITERATIONS: usize = 1_000;

    /// What an observer of a stopping node reads of its shutdown: its phase and, in terminal
    /// teardown, the step it is on.
    #[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
    struct ObservedShutdown {
        phase: ShutdownPhase,
        teardown_step: Option<TerminalTeardownStep>,
    }

    impl ObservedShutdown {
        fn of(shutdown: &ShutdownCoordinator) -> Self {
            let progress = shutdown.progress();
            Self {
                phase: progress.phase,
                teardown_step: progress.teardown_step,
            }
        }
    }

    /// Samples the phase of `shutdown` and its teardown step until it has finished, and fails when a
    /// sample precedes the one taken before it.
    fn observe_phases_until_finished(shutdown: &ShutdownCoordinator) {
        let mut previous = ObservedShutdown::of(shutdown);
        while previous.phase != ShutdownPhase::Finished {
            // The observer waits on nothing, so it yields between samples; otherwise a PCT schedule
            // that ranks it first would spin until the step bound instead of moving shutdown on.
            thread::yield_now();
            let observed = ObservedShutdown::of(shutdown);
            assert!(
                observed >= previous,
                "shutdown moved back from {previous:?} to {observed:?}"
            );
            previous = observed;
        }
    }

    /// Two stop requests race each other and a task waiting for the first request.
    fn racing_stop_requests() {
        let shutdown = ShutdownCoordinator::new(
            FAR_FUTURE_SHUTDOWN_TIMEOUT,
            ShutdownSettings::default().task_grace_period(),
        );
        let waiting = shutdown.clone();
        let waiter = thread::spawn(move || block_on(waiting.requested()));
        let first_requester = shutdown.clone();
        let first = thread::spawn(move || first_requester.request_stop());
        let second_requester = shutdown.clone();
        let second = thread::spawn(move || second_requester.request_stop());

        let first = first.join().assured(MODEL_THREAD_JOINS);
        let second = second.join().assured(MODEL_THREAD_JOINS);
        let accepted = match (first, second) {
            (
                ShutdownRequestOutcome::Accepted(accepted),
                ShutdownRequestOutcome::AlreadyRequested(observed),
            )
            | (
                ShutdownRequestOutcome::AlreadyRequested(observed),
                ShutdownRequestOutcome::Accepted(accepted),
            ) => {
                assert_eq!(
                    observed, accepted,
                    "the stop request that lost the race must observe the accepted request"
                );
                accepted
            }
            outcomes => {
                panic!("exactly one of two racing stop requests must be accepted, got {outcomes:?}")
            }
        };
        let awaited = waiter.join().assured(MODEL_THREAD_JOINS);
        assert_eq!(
            awaited, accepted,
            "a task waiting for the stop request must observe the accepted request"
        );
        assert_eq!(shutdown.request(), Some(accepted));
        assert_eq!(
            shutdown.request_stop(),
            ShutdownRequestOutcome::AlreadyRequested(accepted),
            "a stop request after the race must observe the accepted request rather than replace \
             it"
        );
    }

    /// The composition root moves shutdown through its phases while a phase observer samples them
    /// and completion waiters subscribe before and during the transitions.
    fn phases_racing_their_observers() {
        let shutdown = ShutdownCoordinator::new(
            FAR_FUTURE_SHUTDOWN_TIMEOUT,
            ShutdownSettings::default().task_grace_period(),
        );
        let early_waiting = shutdown.clone();
        let early_completion = thread::spawn(move || block_on(early_waiting.completion()));
        let observing = shutdown.clone();
        let phase_observer = thread::spawn(move || observe_phases_until_finished(&observing));
        let composing = shutdown.clone();
        let composition_root = thread::spawn(move || block_on(shut_down_in_phase_order(composing)));
        let late_waiting = shutdown.clone();
        let late_completion = thread::spawn(move || block_on(late_waiting.completion()));
        shutdown.request_stop();

        composition_root.join().assured(MODEL_THREAD_JOINS);
        phase_observer.join().assured(MODEL_THREAD_JOINS);
        let outcome = shutdown
            .outcome()
            .verified("the composition root finished shutdown before it was joined");
        assert_eq!(
            outcome,
            ShutdownOutcome {
                stop_admission: ShutdownPhaseOutcome::Completed,
                save: ShutdownPhaseOutcome::Completed,
                moves: ShutdownMoveOutcome::NowhereToMove,
                terminal_teardown: ShutdownPhaseOutcome::Completed,
            }
        );
        for completion in [early_completion, late_completion] {
            let observed = completion.join().assured(MODEL_THREAD_JOINS);
            assert_eq!(
                observed, outcome,
                "every completion waiter must observe the one outcome shutdown finished with"
            );
        }
        assert_eq!(
            block_on(shutdown.completion()),
            outcome,
            "a completion waiter that subscribes after shutdown finished must observe that outcome"
        );
    }

    /// Follows `shutdown` from step to step of its terminal teardown until that has ended, waiting
    /// for the end of each step it finds the teardown on.
    async fn follow_teardown_steps(shutdown: ShutdownCoordinator) {
        let mut previous = None;
        loop {
            let progress = shutdown.progress();
            match progress.teardown_step {
                Some(step) => {
                    assert!(
                        Some(step) > previous,
                        "teardown was on {step} again after it had left {previous:?}"
                    );
                    previous = Some(step);
                    shutdown.teardown_left(step).await;
                }
                None if progress.phase == ShutdownPhase::Finished => return,
                // Teardown has not begun, and the follower waits on nothing that says when it does.
                None => thread::yield_now(),
            }
        }
    }

    /// The composition root moves terminal teardown through its steps while one task waits for the
    /// end of the services the runtime's stop relies on, and another follows the steps.
    fn teardown_steps_racing_their_waiters() {
        let shutdown = ShutdownCoordinator::new(
            FAR_FUTURE_SHUTDOWN_TIMEOUT,
            ShutdownSettings::default().task_grace_period(),
        );
        let supporting = shutdown.clone();
        let runtime_support = thread::spawn(move || {
            block_on(supporting.runtime_support_token().cancelled());
            supporting.progress()
        });
        let following = shutdown.clone();
        let follower = thread::spawn(move || block_on(follow_teardown_steps(following)));
        let composing = shutdown.clone();
        let composition_root = thread::spawn(move || block_on(shut_down_in_phase_order(composing)));
        shutdown.request_stop();

        composition_root.join().assured(MODEL_THREAD_JOINS);
        let ended_at = runtime_support.join().assured(MODEL_THREAD_JOINS);
        let runtime_had_stopped = match ended_at.teardown_step {
            Some(step) => step > TerminalTeardownStep::Runtime,
            None => ended_at.phase == ShutdownPhase::Finished,
        };
        assert!(
            runtime_had_stopped,
            "the services the runtime's stop relies on ended while shutdown stood at {ended_at:?}"
        );
        follower.join().assured(MODEL_THREAD_JOINS);
    }

    #[test]
    fn shuttle_what_the_runtime_stop_relies_on_ends_only_after_it_and_every_step_wait_ends() {
        check_random(teardown_steps_racing_their_waiters, RANDOM_ITERATIONS);
        check_pct(
            teardown_steps_racing_their_waiters,
            PCT_ITERATIONS,
            PCT_DEPTH,
        );
    }

    #[test]
    fn shuttle_racing_stop_requests_accept_exactly_one() {
        check_random(racing_stop_requests, RANDOM_ITERATIONS);
        check_pct(racing_stop_requests, PCT_ITERATIONS, PCT_DEPTH);
    }

    #[test]
    fn shuttle_phases_only_advance_and_every_completion_waiter_observes_the_one_outcome() {
        check_random(phases_racing_their_observers, RANDOM_ITERATIONS);
        check_pct(phases_racing_their_observers, PCT_ITERATIONS, PCT_DEPTH);
    }
}
