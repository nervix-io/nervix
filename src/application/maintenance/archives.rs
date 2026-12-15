//! Archive retention: releasing the backup and restore archives, captured backup sections and
//! restored-state uploads this node keeps, once nothing can take them any more.
//!
//! Layer: control plane.
//! - **Owns.** The archive retention loop, the instants it sleeps until and the coordinator runs
//!   whose end it waits for.
//! - **Depends on.** The archive and stage owners, committed command executions and the
//!   interconnect's peer runs.
//! - **Must not know.** Leadership, restore planning or client sessions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::time::Duration;

use futures_util::{StreamExt as _, stream::FuturesUnordered};
use meticulous::ResultExt as _;
use nervix_models::Timestamp;
use nervix_primitives::{
    sync::CancellationToken,
    time::{Instant, sleep_until},
};

use crate::{
    application::{domain_clock::current_timestamp, session_service::SessionServiceImpl},
    metrics::MaintenanceLoop,
};

/// Runs archive retention on this node until `shutdown`.
///
/// A pass runs when an owner adds an archive or a stage, when a command execution changes (a
/// restore that ended elsewhere releases this node's copy of its archive), when a coordinator's run
/// that a stage waits for ends, and at the earliest instant something retained expires.
pub(in crate::application) async fn run_archive_retention(
    service: SessionServiceImpl,
    shutdown: CancellationToken,
) {
    // Subscribe to every input before the first read of any of them.
    let mut backups = service.inner.retained_backups.subscribe_additions();
    let mut restores = service.inner.restore_archives.subscribe_additions();
    let mut stages = service.subscribe_backup_stage_additions();
    let mut commands = service.inner.consensus.subscribe_command_executions();
    loop {
        nervix_primitives::task::consume_budget().await;
        service
            .inner
            .runtime
            .metrics()
            .record_maintenance_pass(MaintenanceLoop::ArchiveRetention);
        let now = current_timestamp();
        let backups_due = service.inner.retained_backups.sweep(now);
        let restores_due = service.release_restore_archives(now).await;
        let stage_retention = service.sweep_captured_backup_sections();
        let due = match (backups_due, restores_due) {
            (Some(backup), Some(restore)) => Some(backup.min(restore)),
            (due, None) | (None, due) => due,
        };
        let mut coordinator_ends = FuturesUnordered::new();
        for run in stage_retention.coordinators {
            let interconnect = service.inner.interconnect.clone();
            coordinator_ends.push(async move {
                interconnect.peer_run_ended(&run.node, run.epoch).await;
            });
        }
        nervix_primitives::select! {
            _ = shutdown.cancelled() => break,
            changed = backups.changed() => {
                changed.assured("the backup archive owner lives as long as the service");
            }
            changed = restores.changed() => {
                changed.assured("the restore archive owner lives as long as the service");
            }
            changed = stages.changed() => {
                changed.assured("the stage owners live as long as the service");
            }
            changed = commands.changed() => {
                changed.assured("the consensus store keeps its command sender for its lifetime");
            }
            () = until_retention_ends(due) => {}
            () = until_stage_expires(stage_retention.next_expiry) => {}
            Some(()) = coordinator_ends.next() => {}
        }
    }
}

/// Sleeps until `due`, the wall-clock instant the earliest retained archive's retry validity ends,
/// or forever without one. An earlier wake reads the archives again.
async fn until_retention_ends(due: Option<Timestamp>) {
    let Some(due) = due else {
        return std::future::pending().await;
    };
    let remaining = due
        .as_datetime()
        .signed_duration_since(current_timestamp().as_datetime())
        .to_std()
        .unwrap_or(Duration::ZERO);
    nervix_primitives::declare_timer!(
        deadline,
        "Releases a retained backup or restore archive at the instant its retry validity ends",
        sleep_until(Instant::now() + remaining)
    )
    .await;
}

/// Sleeps until the earliest captured section or restored upload expires, or forever without one.
async fn until_stage_expires(expiry: Option<Instant>) {
    let Some(expiry) = expiry else {
        return std::future::pending().await;
    };
    nervix_primitives::declare_timer!(
        deadline,
        "Releases a captured backup section or restored upload at the instant its retry validity \
         ends",
        sleep_until(expiry)
    )
    .await;
}
