//! A node's answers to the questions of the leader's stop owner: the steps of a stop's drain, and
//! the report of what its teardown cut.
//!
//! Layer: control plane.
//! - **Owns.** Taking the stop's questions only from a coordinator this node sees leading, and
//!   answering them from this node's runtime as each step asks.
//! - **Depends on.** The stop's question contracts, consensus leadership and the runtime's stop
//!   steps and cut ledger.
//! - **Must not know.** How the drain exchange carries the questions, or how the stop's owner
//!   decides from the views.

use nervix_interconnect::{
    RemoteOperationFailure,
    domain_stop::{StopDrainStatus, StopDrainStep, StopReportAnswer},
};
use nervix_models::{ClusterNodeName, DomainName};

use crate::{application::session_service::SessionServiceImpl, runtime::Runtime};

/// Takes the `step` of `domain`'s stop drain on the node that runs `runtime`, announcing each new
/// view to `progress`, and returns the view the step settled on.
///
/// The settling step comes after every node confirmed that nothing moves on it. An acknowledgement
/// one of them sent before that has left the sender's count once this node queued it, and shows in
/// no count here until this node applied it. So the step first waits for `applied`, which ends
/// once this node applied everything its peers were told had arrived, and only then reads.
pub(super) async fn take_drain_step(
    runtime: &Runtime,
    applied: impl Future<Output = ()>,
    domain: &DomainName,
    began_at_revision: u64,
    step: StopDrainStep,
    progress: impl FnMut(StopDrainStatus),
) -> StopDrainStatus {
    match step {
        StopDrainStep::Release => match runtime.release_stopping_domain(domain, progress).await {},
        StopDrainStep::Confirm => runtime.confirm_stopping_domain(domain, began_at_revision),
        StopDrainStep::Settle => {
            applied.await;
            runtime.settle_stopping_domain(domain, progress).await
        }
    }
}

impl SessionServiceImpl {
    /// Holds the `step` of `domain`'s stop drain that `coordinator` asks for the stop that began
    /// at `began_at_revision`, once this node sees it leading, announcing each new view to
    /// `progress`, and answers once the step settles. The release step stands, so it answers only
    /// when its node stops observing the leadership.
    ///
    /// A node that has not applied the stopping record yet still runs its intake, so its view
    /// reports its ingestors as admitting and the drain cannot rest on its work.
    pub(in crate::application) async fn answer_stop_drain(
        &self,
        coordinator: &ClusterNodeName,
        domain: &DomainName,
        began_at_revision: u64,
        step: StopDrainStep,
        progress: impl FnMut(StopDrainStatus),
    ) -> Result<StopDrainStatus, RemoteOperationFailure> {
        self.wait_for_leading_coordinator(coordinator, domain)
            .await?;
        let applied = self.inner.interconnect.wait_until_incoming_applied();
        Ok(take_drain_step(
            &self.inner.runtime,
            applied,
            domain,
            began_at_revision,
            step,
            progress,
        )
        .await)
    }

    /// Answers what this node's teardown cut for the stop that ended `domain` at `start_version`,
    /// once this node sees `coordinator` leading and the teardown ended.
    pub(in crate::application) async fn answer_stop_report(
        &self,
        coordinator: &ClusterNodeName,
        domain: &DomainName,
        start_version: u64,
    ) -> Result<StopReportAnswer, RemoteOperationFailure> {
        self.wait_for_leading_coordinator(coordinator, domain)
            .await?;
        Ok(self
            .inner
            .runtime
            .stop_report_once_torn_down(domain, start_version)
            .await)
    }
}
