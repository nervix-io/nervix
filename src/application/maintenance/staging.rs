//! Restore staging maintenance: freeing what restores and abandoned copies left in this node's
//! state store once nothing retains it.
//!
//! Layer: control plane.
//! - **Owns.** The restore staging loop and the inputs that wake it.
//! - **Depends on.** Committed restore retention, the state store's staging signals and the
//!   staging metrics.
//! - **Must not know.** Restore planning, archives, leadership or client sessions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use meticulous::ResultExt as _;
use nervix_primitives::sync::{CancellationToken, watch};

use crate::{application::session_service::SessionServiceImpl, metrics::MaintenanceLoop};

/// Runs restore staging maintenance on this node until `shutdown`.
///
/// A round runs when committed restore retention changes, when this node's store stages or
/// publishes restored state, releases the last hold on a chunk set or purges its header, and once
/// at startup for what a previous run left. The state store reclaims in bounded batches, so a
/// full Data limit cannot stop maintenance from freeing staging space.
pub(in crate::application) async fn run_restore_staging_maintenance(
    service: SessionServiceImpl,
    shutdown: CancellationToken,
) {
    // Subscribe to every input before the first read of any of them.
    let mut retention = service.inner.consensus.subscribe_restore_retention();
    let mut signals = service.inner.runtime.subscribe_restore_staging_signals();
    // The first round sweeps everything: leftovers of the previous run announce nothing.
    let mut sweep_owed = true;
    loop {
        nervix_primitives::task::consume_budget().await;
        service
            .inner
            .runtime
            .metrics()
            .record_maintenance_pass(MaintenanceLoop::RestoreStaging);
        let work = service.inner.runtime.take_restore_staging_work();
        service.report_replaced_restore_chunks();
        // Reclaim explicitly released sets before measuring what an active restore still owns.
        if !work.released.is_empty() {
            service.reclaim_released_copies(work.released).await;
        }
        if sweep_owed || work.sweep {
            service.sweep_restore_checkpoint_staging().await;
        }
        sweep_owed = false;
        nervix_primitives::select! {
            _ = shutdown.cancelled() => break,
            changed = retention.changed() => {
                changed.assured("the consensus store keeps its retention sender for its lifetime");
                sweep_owed = true;
            }
            () = store_recorded_work(signals.as_mut()) => {}
        }
    }
}

/// Resolves once the state store records new work for this maintenance, or never on a node that
/// keeps no state store.
async fn store_recorded_work(signals: Option<&mut watch::Receiver<u64>>) {
    match signals {
        Some(signals) => signals
            .changed()
            .await
            .assured("the state store keeps its staging signals for its lifetime"),
        None => std::future::pending().await,
    }
}
