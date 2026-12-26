//! Layer: test harness.
//! Owns: the owner runtime a replica's catch-up rounds reach in the same process, and the record of
//! what those rounds asked it for.
//! May depend on: runtime internals and the state replication an owner and its replica run.
//! Must not know: the interconnect, production control-plane orchestration or edge protocols.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_models::CheckpointRevision;
use nervix_primitives::sync::{
    atomic::{AtomicBool, Ordering},
    watch,
};

use super::*;

/// A request a replica round sent its owner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::runtime) enum OwnerRequest {
    /// The entity's branch lifecycle, when newer than the revision the replica holds.
    Lifecycle { after_lsm: Option<u64> },
    /// One page of the owner's catalog of the entity's branch checkpoints.
    Listing,
    /// The checkpoint of one branch, when newer than the revision the replica holds.
    Checkpoint {
        branch: Option<BranchKey>,
        after_lsm: Option<u64>,
    },
}

/// An owner runtime a replica reaches in the same process, recording every request it answers.
pub(in crate::runtime) struct InProcessOwner {
    pub(in crate::runtime) runtime: Runtime,
    node: ClusterNodeName,
    /// The replica whose store the owner's checkpoints are received into.
    replica: Runtime,
    replica_node: ClusterNodeName,
    /// The requests answered since a test last took them, which a test can also wait for.
    requests: watch::Sender<Vec<OwnerRequest>>,
    /// Whether every catalog read fails, as one does when the owner does not answer in time.
    listing_fails: AtomicBool,
}

impl InProcessOwner {
    /// `runtime`, the owner `node`, which `replica` asks as the node `replica_node`.
    pub(in crate::runtime) fn new(
        runtime: Runtime,
        node: ClusterNodeName,
        replica: Runtime,
        replica_node: ClusterNodeName,
    ) -> Self {
        Self {
            runtime,
            node,
            replica,
            replica_node,
            requests: watch::Sender::new(Vec::new()),
            listing_fails: AtomicBool::new(false),
        }
    }

    /// Fail every catalog read from now on.
    pub(super) fn fail_listings(&self) {
        self.listing_fails.store(true, Ordering::Relaxed);
    }

    /// The requests answered since the last call, in order.
    pub(super) fn take_requests(&self) -> Vec<OwnerRequest> {
        self.requests.send_replace(Vec::new())
    }

    /// The requests as they are answered, for a test that waits for one.
    pub(super) fn watch_requests(&self) -> watch::Receiver<Vec<OwnerRequest>> {
        self.requests.subscribe()
    }

    fn record(&self, request: OwnerRequest) {
        self.requests.send_modify(|requests| requests.push(request));
    }
}

impl StateOwner for InProcessOwner {
    fn node(&self) -> &ClusterNodeName {
        &self.node
    }

    fn replica(&self) -> &ClusterNodeName {
        &self.replica_node
    }

    async fn checkpoint_after(
        &self,
        placement: &RuntimeStatePlacement,
        after: Option<CheckpointRevision>,
    ) -> error_stack::Result<Option<ReceivedCopy>, StateReplicationError> {
        let after_lsm = after.map(|revision| revision.lsm);
        self.record(OwnerRequest::Checkpoint {
            branch: placement.branch_key.clone(),
            after_lsm,
        });
        let Some(source) = self
            .runtime
            .capture_state_checkpoint(placement, after_lsm)
            .await?
        else {
            return Ok(None);
        };
        self.replica
            .receive_in_process(placement, source)
            .await
            .map(Some)
    }

    async fn lifecycle_after(
        &self,
        placement: &RuntimeStatePlacement,
        after: Option<CheckpointRevision>,
    ) -> error_stack::Result<
        Option<(PersistedRuntimeStateEntry, nervix_execution::Reservation)>,
        StateReplicationError,
    > {
        let after_lsm = after.map(|revision| revision.lsm);
        self.record(OwnerRequest::Lifecycle { after_lsm });
        let Some(source) = self
            .runtime
            .capture_state_checkpoint(placement, after_lsm)
            .await?
        else {
            return Ok(None);
        };
        self.runtime
            .read_in_process(source)
            .await
            .change_context(StateReplicationError::Capture {
                placement: placement.clone(),
            })
            .map(Some)
    }

    async fn checkpoint_listing(
        &self,
        lifecycle: &RuntimeStatePlacement,
        after: Option<BranchCheckpointCursor>,
    ) -> error_stack::Result<OwnerCheckpointListing, StateReplicationError> {
        self.record(OwnerRequest::Listing);
        if self.listing_fails.load(Ordering::Relaxed) {
            return Err(Report::new(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "the checkpoint catalog request timed out",
            ))
            .change_context(StateReplicationError::Request {
                target: self.node.clone(),
                placement: lifecycle.clone(),
            }));
        }
        Ok(self.runtime.branch_checkpoint_listing(lifecycle, after))
    }

    /// No interconnect joins the two runtimes, so nothing carries an acknowledgement.
    fn acknowledge(&self, _placement: &RuntimeStatePlacement, _revision: CheckpointRevision) {}
}
