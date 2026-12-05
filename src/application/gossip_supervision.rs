//! Whether the gossip server runs for as long as the node does.
//!
//! Layer: control plane.
//!
//! - **Owns.** Requesting the node's stop once its gossip server ends while the node is running, and
//!   the reason the process reports for that stop.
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

use error_stack::Report;
use nervix_primitives::{
    sync::{CancellationToken, watch},
    task::JoinHandle,
};
use thiserror::Error;
use tracing::{debug, error};

use super::{
    error::AppError,
    shutdown::{ShutdownCoordinator, ShutdownRequestOutcome},
};
use crate::cluster::{ClusterHandle, GossipServerEnd};

/// The gossip server of a node that was running ended.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("the gossip server stopped while the node was running: {end}")]
pub struct GossipStopped {
    end: GossipServerEnd,
}

/// What the watch of the gossip server reported, if it stopped the node.
pub(in crate::application) struct GossipFailure {
    stopped: watch::Receiver<Option<GossipStopped>>,
}

impl GossipFailure {
    /// Why the gossip server stopped the node, if it did.
    pub(in crate::application) fn result(&self) -> Result<(), Report<AppError>> {
        match self.stopped.borrow().clone() {
            Some(stopped) => Err(Report::new(stopped).change_context(AppError::GossipStopped)),
            None => Ok(()),
        }
    }
}

/// Starts watching the gossip server, and returns the task with what it reports.
pub(in crate::application) fn spawn(
    cluster: &ClusterHandle,
    shutdown: CancellationToken,
    coordinator: ShutdownCoordinator,
) -> (JoinHandle<()>, GossipFailure) {
    let (sender, stopped) = watch::channel(None);
    let task = nervix_primitives::task::spawn(supervise(
        cluster.gossip_server_end(),
        shutdown,
        coordinator,
        sender,
    ));
    (task, GossipFailure { stopped })
}

/// Waits for the gossip server to end, and stops the node when it does so before the node is told
/// to stop. The node stops rather than run without gossip, because nothing then tells it which of
/// its peers are live.
async fn supervise(
    end: impl Future<Output = GossipServerEnd>,
    shutdown: CancellationToken,
    coordinator: ShutdownCoordinator,
    stopped: watch::Sender<Option<GossipStopped>>,
) {
    let end = nervix_primitives::select! {
        biased;
        _ = shutdown.cancelled() => return,
        end = end => end,
    };
    let failure = GossipStopped { end };
    error!(error = %failure, "stopping this node");
    stopped.send_replace(Some(failure));
    match coordinator.request_stop() {
        ShutdownRequestOutcome::Accepted(_) => {}
        ShutdownRequestOutcome::AlreadyRequested(_) => {
            debug!("the node was already stopping when its gossip server ended");
        }
    }
}

#[cfg(test)]
#[path = "gossip_supervision_tests.rs"]
mod tests;
