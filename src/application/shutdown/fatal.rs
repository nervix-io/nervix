//! The first fatal failure of a node and the resulting process deadline.
//!
//! Layer: control plane.
//! - **Owns.** The typed cause, the first deadline and escalation to immediate exit.
//! - **Depends on.** The shutdown deadline and the notification sent to process supervision.
//! - **Must not know.** How a service runs, how shutdown saves work or how a process exits.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "records the node's fatal shutdown decision")
)]

use std::time::Duration;

use meticulous::ResultExt as _;
use nervix_primitives::sync::{
    blocking::{OnceLock, mpsc},
    watch,
};
use thiserror::Error;

use super::ShutdownDeadline;

/// A service ending is different from a request or a single failed operation it handles.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
#[strum(serialize_all = "snake_case")]
pub(in crate::application) enum ServiceEnd {
    Returned,
    Failed,
}

/// The public services a node is expected to keep available until it stops.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display, strum::IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub(in crate::application) enum PublicListenerKind {
    Grpc,
    Http,
    Https,
    Observability,
    Console,
    ConsoleTls,
}

/// A safe-to-report description of the operation that failed, independent of driver messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub(in crate::application) enum FatalCause {
    #[error("gossip server ended unexpectedly ({0})")]
    Gossip(ServiceEnd),
    #[error("public listener {service} ended unexpectedly ({end})")]
    Listener {
        service: PublicListenerKind,
        end: ServiceEnd,
    },
    #[error("node property detection did not finish")]
    NodePropertyDetection,
    /// The leader's resumed work found that Nervix broke one of its own invariants, expressed as a
    /// typed impossibility rather than a panic. The work is logged in full before the exit.
    #[error("broken invariant in {0}")]
    BrokenInvariant(crate::application::maintenance::LeaderWorkKind),
    /// One of the node's local databases could not open, read, write or sync, or its storage
    /// engine failed in the background. What it holds on disk is uncertain until the next start
    /// recovers it, so nothing may save, drain or hand off work first.
    #[error("{0}")]
    LocalDatabase(nervix_models::LocalDatabaseFailure),
    #[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
    #[error("secure random generation failed")]
    SecureRandomness,
    /// The storage under a file the node owns failed an operation. The node must not touch that
    /// storage again, so nothing more is saved on it.
    #[error("node-owned file failed: {0}")]
    NodeFile(crate::node_files::NodeFileFault),
}

/// Whether the node can safely continue to save work and tear itself down.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::application) enum FatalAction {
    Graceful,
    Immediate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::application) struct FatalReport {
    pub(in crate::application) primary: FatalCause,
    pub(in crate::application) deadline: ShutdownDeadline,
    /// The first cause that required an immediate exit, which may also be the primary cause.
    pub(in crate::application) immediate: Option<FatalCause>,
}

impl FatalReport {
    fn after(
        existing: Option<Self>,
        cause: FatalCause,
        action: FatalAction,
        timeout: Duration,
    ) -> Option<Self> {
        let immediate = match action {
            FatalAction::Graceful => None,
            FatalAction::Immediate => Some(cause),
        };
        match existing {
            None => Some(Self {
                primary: cause,
                deadline: ShutdownDeadline::starting_now(timeout),
                immediate,
            }),
            Some(report) if report.immediate.is_none() && immediate.is_some() => Some(Self {
                immediate,
                ..report
            }),
            Some(_) => None,
        }
    }
}

/// A node has one fatal decision regardless of whether it owns an operating-system process.
pub(super) struct FatalShutdown {
    timeout: Duration,
    report: watch::Sender<Option<FatalReport>>,
    process: OnceLock<mpsc::Sender<FatalReport>>,
}

impl FatalShutdown {
    pub(super) fn new(timeout: Duration) -> Self {
        Self {
            timeout,
            report: watch::channel(None).0,
            process: OnceLock::new(),
        }
    }

    #[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
    pub(super) fn install_process(&self) -> mpsc::Receiver<FatalReport> {
        let (sender, receiver) = mpsc::channel();
        self.process
            .set(sender)
            .assured("the entry point installs one fatal watchdog before starting the node");
        receiver
    }

    /// Whether a native watchdog ends this process on an immediate report.
    #[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
    pub(super) fn supervises_process(&self) -> bool {
        self.process.get().is_some()
    }

    pub(super) fn present(&self) -> Option<FatalReport> {
        *self.report.borrow()
    }

    /// Records at most one primary failure and one escalation. Send the change in commit order
    /// while holding only the decision's lock. The unbounded native channel waits for no caller.
    pub(super) fn record(&self, cause: FatalCause, action: FatalAction) -> bool {
        let mut first = false;
        self.report.send_if_modified(|state| {
            let Some(report) = FatalReport::after(*state, cause, action, self.timeout) else {
                return false;
            };
            first = state.is_none();
            *state = Some(report);
            if let Some(process) = self.process.get() {
                process
                    .send(report)
                    .assured("the native watchdog receives fatal reports until process exit");
            }
            true
        });
        first
    }
}

#[cfg(all(
    test,
    not(any(feature = "shuttle", feature = "loom", feature = "turmoil"))
))]
#[path = "fatal_properties.rs"]
mod properties;

#[cfg(all(test, feature = "shuttle"))]
#[path = "fatal_shuttle_tests.rs"]
mod shuttle_tests;
