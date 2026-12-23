//! Counts of the passes the node's control-plane maintenance loops run.
//!
//! Layer: infrastructure.
//! - **Owns.** The node-local Prometheus series counting each maintenance loop's passes.
//! - **Depends on.** Metrics registration.
//! - **Must not know.** What a pass does, what woke it, consensus or retention.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the infrastructure boundary declared above")
)]

use meticulous::ResultExt as _;
use prometheus::{IntCounterVec, Opts, Registry};

/// One of the node's control-plane maintenance loops.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MaintenanceLoop {
    /// Leadership, registry synchronization, resumption, recovery and expiry.
    Leader,
    /// Reconciliation of the live admission candidates with Raft membership.
    Membership,
    /// Release of retained archives and backup stages.
    ArchiveRetention,
    /// Restore staging reclamation.
    RestoreStaging,
    /// Installation of the committed runtime state on this node.
    RuntimeInstallation,
}

impl MaintenanceLoop {
    fn as_str(self) -> &'static str {
        match self {
            Self::Leader => "leader",
            Self::Membership => "membership",
            Self::ArchiveRetention => "archive_retention",
            Self::RestoreStaging => "restore_staging",
            Self::RuntimeInstallation => "runtime_installation",
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct MaintenanceMetrics {
    passes: IntCounterVec,
}

impl MaintenanceMetrics {
    pub(super) fn register(registry: &Registry) -> Self {
        let passes = IntCounterVec::new(
            Opts::new(
                "nervix_control_plane_maintenance_passes_total",
                "Passes each control-plane maintenance loop ran; a loop runs a pass only when an \
                 event changed what it would do or something it keeps became due.",
            ),
            &["loop"],
        )
        .assured("fixed metric and label names are valid");
        registry
            .register(Box::new(passes.clone()))
            .assured("maintenance metrics are registered once with a distinct fixed name");
        for maintenance in [
            MaintenanceLoop::Leader,
            MaintenanceLoop::Membership,
            MaintenanceLoop::ArchiveRetention,
            MaintenanceLoop::RestoreStaging,
            MaintenanceLoop::RuntimeInstallation,
        ] {
            // Every loop's series exists from startup, so a loop that never ran reports zero.
            passes.with_label_values(&[maintenance.as_str()]).reset();
        }
        Self { passes }
    }

    pub(super) fn record_pass(&self, maintenance: MaintenanceLoop) {
        self.passes.with_label_values(&[maintenance.as_str()]).inc();
    }
}
