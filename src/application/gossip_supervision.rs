//! Whether the gossip server runs for as long as the node does.
//!
//! Layer: control plane.
//!
//! - **Owns.** Reporting an unexpected end of the gossip server to the shutdown owner.
//! - **Depends on.** The end of the gossip server, the node's shutdown signal and the coordinator
//!   that requests its stop.
//! - **Must not know.** How gossip works or what stopping the node does.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use nervix_primitives::{sync::CancellationToken, task::JoinHandle};

use super::shutdown::{FatalCause, ServiceEnd, ShutdownCoordinator};
use crate::cluster::GossipServerEnd;

/// Starts watching the gossip server and returns the task the node must join at shutdown.
pub(in crate::application) fn spawn(
    end: impl Future<Output = GossipServerEnd> + Send + 'static,
    shutdown: CancellationToken,
    coordinator: ShutdownCoordinator,
) -> JoinHandle<()> {
    nervix_primitives::task::spawn(supervise(end, shutdown, coordinator))
}

/// Reports the end of the server while the cluster still expects it to report which peers are
/// live. The node may already be stopping and still expect gossip during its save or teardown.
async fn supervise(
    end: impl Future<Output = GossipServerEnd>,
    shutdown: CancellationToken,
    coordinator: ShutdownCoordinator,
) {
    let end = nervix_primitives::select! {
        biased;
        _ = shutdown.cancelled() => return,
        end = end => end,
    };
    let end = match end {
        GossipServerEnd::Returned => ServiceEnd::Returned,
        GossipServerEnd::Failed(_) => ServiceEnd::Failed,
    };
    coordinator.stop_after_fatal_service_failure(FatalCause::Gossip(end));
}

#[cfg(test)]
#[path = "gossip_supervision_tests.rs"]
mod tests;
