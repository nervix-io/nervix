//! Layer: test harness.
//! Owns: the waits until a server that became a replica holds what the owner of a unit keeps: the
//! list of its branches with a copy of each, or one state the unit keeps whole.
//! Depends on: the authenticated snapshot probe and the cluster's servers.
//! Must not know: runtime maps, native checkpoint layouts or state installation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_models::CheckpointRevision;

use super::*;

impl Cluster {
    /// Wait until `replica` holds the list of branches that `owner` tells of `lifecycle`, and then
    /// a complete copy of the `kind` state of both branches in it.
    ///
    /// The owner is asked as a replica asks it, so an owner that runs the branches without telling
    /// of their list fails the wait, whatever it shows of them to a reader. A replica takes the
    /// copy of a branch only once it holds a list that names the branch.
    pub(crate) async fn wait_for_branches_on_replica(
        &self,
        owner: &str,
        replica: &str,
        lifecycle: StatePlacementEnvelope,
        kind: nervix_interconnect::RuntimeStateKind,
    ) -> io::Result<()> {
        let probe = self.probe_beside(owner).await?;
        let listed = probe
            .until_owner_list_is_held(owner, replica, &lifecycle)
            .await;
        probe.shutdown().await;
        listed?;
        self.wait_for_branch_replica_checkpoints(
            owner,
            replica,
            ExpectedBranchCheckpoints {
                lifecycle,
                kind,
                branches: 2,
            },
        )
        .await
    }

    /// Wait until `replica` holds revision `revision` of the state at `placement`, or a later one.
    pub(crate) async fn wait_for_revision_on_replica(
        &self,
        replica: &str,
        placement: &StatePlacementEnvelope,
        revision: u64,
    ) -> io::Result<()> {
        let probe = self.snapshot_probe(replica).await?;
        let held = probe
            .until_told(replica, placement, |held| held.lsm >= revision)
            .await;
        probe.shutdown().await;
        held?;
        Ok(())
    }
}

impl SnapshotProbe {
    /// Waits until `owner` tells of the list of branches at `lifecycle`, and until `replica` holds
    /// that list or a later one.
    async fn until_owner_list_is_held(
        &self,
        owner: &str,
        replica: &str,
        lifecycle: &StatePlacementEnvelope,
    ) -> io::Result<()> {
        let told = self.until_told(owner, lifecycle, |_| true).await?;
        self.until_told(replica, lifecycle, |held| held >= told)
            .await?;
        Ok(())
    }

    /// The revision of the state at `placement` that `node` answers a replica with, once it is one
    /// that `wanted` accepts.
    async fn until_told(
        &self,
        node: &str,
        placement: &StatePlacementEnvelope,
        wanted: impl Fn(CheckpointRevision) -> bool,
    ) -> io::Result<CheckpointRevision> {
        let wait = PhaseDeadline::after(PROBE_WAIT);
        loop {
            nervix_primitives::task::consume_budget().await;
            let told = self.told_revision(node, placement).await?;
            if let Some(told) = told
                && wanted(told)
            {
                return Ok(told);
            }
            if wait.has_passed() {
                return Err(io::Error::other(format!(
                    "after {PROBE_WAIT:?} node {node} tells of revision {told:?} of {placement:?}"
                )));
            }
            wait.pause(Duration::from_millis(25)).await;
        }
    }

    /// The revision of the state at `placement` that `node` answers a replica with now, if any.
    async fn told_revision(
        &self,
        node: &str,
        placement: &StatePlacementEnvelope,
    ) -> io::Result<Option<CheckpointRevision>> {
        let answer = self
            .ask(
                node,
                StateSyncRequest {
                    placement: placement.clone(),
                    after: None,
                },
            )
            .await?;
        // A node that has not learned yet that it keeps the unit refuses the request.
        let Ok(copy) = answer.result else {
            return Ok(None);
        };
        Ok(copy.map(|copy| copy.revision()))
    }
}
