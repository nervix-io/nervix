//! Restore staging maintenance: freeing what restores and abandoned copies left in this node's
//! state store once nothing retains it.
//!
//! Layer: control plane.
//! - **Owns.** The restore staging loop, the inputs it waits on, and the declared retry it owes
//!   while the bulk memory class has no room for a sweep's working set.
//! - **Depends on.** Committed restore retention, the state store's staging signals, the
//!   executor's bulk memory class and the staging metrics.
//! - **Must not know.** Restore planning, archives, leadership or client sessions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::{collections::BTreeSet, time::Duration};

use meticulous::ResultExt as _;
use nervix_primitives::{
    sync::{CancellationToken, watch},
    time::sleep,
};

use crate::{application::session_service::SessionServiceImpl, metrics::MaintenanceLoop};

/// How one round of staging maintenance ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::application) enum StagingRound {
    /// The round ran, or failed and was reported; only a new input runs another.
    Done,
    /// The bulk memory class had no room for the working set, so nothing was done.
    NoMemory,
}

/// Runs restore staging maintenance on this node until `shutdown`.
///
/// A round runs when committed restore retention changes, when this node's store stages or
/// publishes restored state, releases the last hold on a chunk set or purges its header, and once
/// at startup for what a previous run left. What a round could not do because bulk memory had no
/// room owes the declared memory retry, since nothing announces that room returned.
pub(in crate::application) async fn run_restore_staging_maintenance(
    service: SessionServiceImpl,
    shutdown: CancellationToken,
    memory_retry: Duration,
) {
    // Subscribe to every input before the first read of any of them.
    let mut retention = service.inner.consensus.subscribe_restore_retention();
    let mut signals = service.inner.runtime.subscribe_restore_staging_signals();
    // The first round sweeps everything: leftovers of the previous run announce nothing.
    let mut sweep_owed = true;
    // Released and purged chunk sets taken from the store and not reclaimed yet.
    let mut released = BTreeSet::new();
    loop {
        nervix_primitives::task::consume_budget().await;
        service
            .inner
            .runtime
            .metrics()
            .record_maintenance_pass(MaintenanceLoop::RestoreStaging);
        let work = service.inner.runtime.take_restore_staging_work();
        sweep_owed |= work.sweep;
        released.extend(work.released);
        service.report_replaced_restore_chunks();
        let mut memory_retry_owed = false;
        // The released chunk sets go first: a sweep keeps every generation a restore still
        // installs, with what an ended upload left in it, and it measures what remains.
        if !released.is_empty() {
            match service.reclaim_released_copies(&released).await {
                StagingRound::Done => released.clear(),
                StagingRound::NoMemory => memory_retry_owed = true,
            }
        }
        if sweep_owed && !memory_retry_owed {
            match service.sweep_restore_checkpoint_staging().await {
                StagingRound::Done => sweep_owed = false,
                StagingRound::NoMemory => memory_retry_owed = true,
            }
        }
        nervix_primitives::select! {
            _ = shutdown.cancelled() => break,
            changed = retention.changed() => {
                changed.assured("the consensus store keeps its retention sender for its lifetime");
                sweep_owed = true;
            }
            () = store_recorded_work(signals.as_mut()) => {}
            _ = nervix_primitives::declare_timer!(
                retry,
                "Runs a staging round again after bulk memory had no room for its working set; \
                 nothing announces that room returned until Node Memory 07 removes the pool",
                setting = "control-plane-restore-staging-memory-retry-interval" => sleep(memory_retry)
            ), if memory_retry_owed => {}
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
