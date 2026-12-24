//! The strict consensus read: what admits one process to start its runtime, what confirms a
//! domain's records for a reader of the running cluster, and what lets a leader conclude something
//! from the state it applied.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Obtaining a quorum-confirmed read index from the current leader and waiting for
//!   its local application. The leader holds a requested read while it waits for a quorum.
//! - **Depends on.** Raft metrics, read-index confirmation and the authenticated interconnect.
//! - **Must not know.** How the runtime installs or serves a revision, why a domain's records are
//!   confirmed, or what a leader concludes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the strict consensus read")
)]

use openraft::{
    error::LinearizableReadError,
    raft::{
        ReadPolicy,
        linearizable_read::{Linearizer, ReadLogId},
    },
};

use super::*;

#[derive(Debug, Error)]
pub enum RuntimeAdmissionReadError {
    #[error("no leader is known for the strict consensus read")]
    NoLeader,
    #[error("the strict consensus read could not reach the leader")]
    LeaderUnreachable,
    #[error("leadership changed during the strict consensus read")]
    LeadershipChanged,
    #[error("raft stopped during the strict consensus read")]
    RaftStopped,
}

impl Observer {
    /// Establish a strict read boundary with the current leader, apply through it locally, and
    /// take one coherent runtime-state snapshot.
    pub async fn admitted_runtime_state(
        &self,
    ) -> Result<AdmittedRuntimeState, Report<RuntimeAdmissionReadError>> {
        let boundary = self.apply_through_strict_read().await?;
        let runtime_state = self.current_runtime_state().await;
        Ok(AdmittedRuntimeState {
            committed_log_index: boundary.index(),
            runtime_state,
        })
    }

    /// The committed records of `domain` once this node applied everything that any node had
    /// applied before the call. A node applies an entry as soon as it learns that a quorum holds
    /// it, which can be before the leader itself has applied it.
    pub async fn confirmed_domain_records(
        &self,
        domain: &DomainName,
    ) -> Result<DomainRecords, Report<RuntimeAdmissionReadError>> {
        self.apply_through_strict_read().await?;
        Ok(self.domain_records(domain))
    }

    /// Establishes a strict read boundary with the current leader and returns it once this node
    /// has applied through it.
    async fn apply_through_strict_read(
        &self,
    ) -> Result<ReadLogId<TypeConfig>, Report<RuntimeAdmissionReadError>> {
        let mut topology = self.subscribe_topology();
        let tenure = self
            .current_leader_tenure()
            .ok_or(RuntimeAdmissionReadError::NoLeader)?;
        let leader = tenure.leader_id();
        if leader == self.local_node_id() {
            return self.confirm_read(&tenure, &mut topology).await;
        }
        let request = async {
            self.inner.connectivity.wait_until_restored().await;
            self.inner
                .interconnect
                .request_with_capacity_notice(leader, wire::RuntimeAdmissionRead)
                .await
                .change_context(RuntimeAdmissionReadError::LeaderUnreachable)
        };
        let response = nervix_primitives::select! {
            biased;
            error = self.wait_for_tenure_end(&tenure, &mut topology) => return Err(Report::new(error)),
            response = request => response?,
        };
        // The responding leader withholds its reply while a majority cannot be reached.
        // A negative answer ends this leader's attempt and waits for another tenure.
        let log_id = response
            .change_context(RuntimeAdmissionReadError::LeadershipChanged)?
            .into_log_id();
        let read_log_id = ReadLogId::from_log_id(log_id);
        Linearizer::new(leader.clone(), read_log_id.clone(), None)
            .await_ready(&self.inner.raft)
            .await
            .change_context(RuntimeAdmissionReadError::RaftStopped)?;
        Ok(read_log_id)
    }

    async fn wait_for_tenure_end(
        &self,
        tenure: &LeaderTenure,
        topology: &mut RaftTopologyWatcher,
    ) -> RuntimeAdmissionReadError {
        loop {
            nervix_primitives::task::consume_budget().await;
            if self.current_leader_tenure().as_ref() != Some(tenure) {
                return RuntimeAdmissionReadError::LeadershipChanged;
            }
            if !topology.changed().await {
                return RuntimeAdmissionReadError::RaftStopped;
            }
        }
    }

    /// Has a quorum confirm that this node leads `tenure`, and waits until this node applied
    /// everything that was committed before.
    async fn confirm_read(
        &self,
        tenure: &LeaderTenure,
        topology: &mut RaftTopologyWatcher,
    ) -> Result<ReadLogId<TypeConfig>, Report<RuntimeAdmissionReadError>> {
        let mut progress = self.subscribe_placement_proposal_progress();
        let confirm = async {
            self.inner.connectivity.wait_until_restored().await;
            loop {
                nervix_primitives::task::consume_budget().await;
                progress.before_attempt();
                match self
                    .inner
                    .raft
                    .ensure_linearizable(ReadPolicy::ReadIndex)
                    .await
                {
                    Ok(boundary) => return Ok(boundary),
                    Err(RaftError::APIError(LinearizableReadError::QuorumNotEnough(_))) => {
                        // A strict read still needs its own proof. The next Raft acknowledgement
                        // only says that it is useful to ask for one again.
                        if !progress.changed(PlacementProposalBlock::Quorum).await {
                            return Err(Report::new(RuntimeAdmissionReadError::RaftStopped));
                        }
                    }
                    Err(error @ RaftError::APIError(LinearizableReadError::ForwardToLeader(_))) => {
                        return Err(Report::new(error)
                            .change_context(RuntimeAdmissionReadError::LeadershipChanged));
                    }
                    Err(error @ RaftError::Fatal(_)) => {
                        return Err(Report::new(error)
                            .change_context(RuntimeAdmissionReadError::RaftStopped));
                    }
                }
            }
        };
        nervix_primitives::select! {
            biased;
            error = self.wait_for_tenure_end(tenure, topology) => Err(Report::new(error)),
            boundary = confirm => boundary,
        }
    }
}

impl Proposer {
    /// Confirms with a quorum that this node still leads `tenure`. Afterwards this node's state
    /// holds everything the cluster committed before the call, so whatever the leader concludes
    /// from it was true when it asked, and not only as far as a leader knows that was deposed
    /// without hearing of it.
    ///
    /// While too few members answer it waits, with no limit of its own: it ends with the tenure,
    /// with this node's consensus, or when its caller drops it.
    pub async fn confirm_tenure(
        &self,
        tenure: &LeaderTenure,
    ) -> Result<(), Report<ConsensusError>> {
        let mut topology = self.subscribe_topology();
        match self.confirm_read(tenure, &mut topology).await {
            Ok(_) => Ok(()),
            Err(error) => {
                let observed = match self.observed_end_of(tenure) {
                    Some(observed) => observed,
                    None => LeadershipObservation::NoLeader,
                };
                Err(error.change_context(ConsensusError::LeadershipLost { observed }))
            }
        }
    }
}

impl ProtocolReceiver {
    /// Answers another node's read once this node leads and a quorum confirms it.
    ///
    /// The asking node can know of an election before this node sees it, and it withdraws its
    /// request once it sees the tenure it asked end. So this node holds the request until it can
    /// answer or its Raft stops, and never refuses it for what it sees of the leadership itself.
    pub(super) async fn runtime_admission_read(
        &self,
    ) -> Result<ReadLogId<TypeConfig>, Report<RuntimeAdmissionReadError>> {
        let observer = Observer {
            inner: self.inner.clone(),
        };
        let mut topology = observer.subscribe_topology();
        let mut refused = None;
        loop {
            nervix_primitives::task::consume_budget().await;
            let Some(tenure) = topology
                .next_tenure_of(observer.local_node_id(), refused.as_ref())
                .await
            else {
                return Err(Report::new(RuntimeAdmissionReadError::RaftStopped));
            };
            let error = match observer.confirm_read(&tenure, &mut topology).await {
                Ok(boundary) => return Ok(boundary),
                Err(error) => error,
            };
            let RuntimeAdmissionReadError::LeadershipChanged = error.current_context() else {
                return Err(error);
            };
            refused = Some(tenure);
        }
    }
}
