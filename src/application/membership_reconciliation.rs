//! Cluster bootstrap and membership reconciliation orchestration.
//!
//! Layer: control plane.
//! - **Owns.** Waking bootstrap and membership on their inputs, and publishing their results.
//! - **Depends on.** Consensus administration, cluster and shutdown handles.
//! - **Must not know.** Graph execution, licensing, cryptographic encoding or Plexus.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns membership orchestration")
)]

use std::future::{Future, pending};

use error_stack::{Report, ResultExt as _};
use nervix_consensus::{
    Administrator, ConsensusError, LeadershipObservation, MembershipCandidates, MembershipRetry,
    Observer, Proposer, RaftTopologyWatcher, WritableTenure,
};
use nervix_models::{
    AdmissionVerdicts, ClusterNodeName, ClusterParameterRecord, ClusterParameterValues,
};
use nervix_primitives::{
    sync::{Arc, CancellationToken, oneshot, watch},
    task::{self, JoinHandle, consume_budget},
};
use nervix_recovery::Discarded as _;
use tracing::{error, warn};

use super::{cluster_identity, error::AppError, shutdown::ShutdownCoordinator};
use crate::{
    ConfiguredFaultInjection,
    cluster::{ClusterHandle, LiveNodeWatcher},
    metrics::{MaintenanceLoop, RuntimeMetrics},
};

pub(super) struct MembershipReconciliation {
    pub cluster: Arc<ClusterHandle>,
    pub administrator: Administrator,
    pub proposer: Proposer,
    pub shutdown: CancellationToken,
    pub allow_bootstrap: bool,
    pub parameter_seeds: ClusterParameterValues,
    pub metrics: RuntimeMetrics,
    pub fault: ConfiguredFaultInjection,
}

pub(super) fn spawn(
    reconciliation: MembershipReconciliation,
    coordinator: ShutdownCoordinator,
) -> (JoinHandle<()>, oneshot::Receiver<Report<AppError>>) {
    let (report_failure, failure) = oneshot::channel();
    let task = task::spawn(async move {
        if let Some(Err(cause)) = reconciliation
            .shutdown
            .run_until_cancelled(reconciliation.run())
            .await
        {
            error!(error = %format_args!("{cause:#}"), "cluster membership stopped");
            // Bootstrap errors belong to the startup result. When a membership observation
            // ends, the application can still report a storage failure or settle a snapshot.
            if matches!(
                cause.current_context(),
                AppError::StartConsensus
                    | AppError::SeedClusterIdentity
                    | AppError::SeedClusterParameters
            ) {
                report_failure.send(cause).discarded(
                    "the startup owner either observes this failure or has already stopped",
                );
                let _ = coordinator.request_stop();
            } else {
                // Gossip can outlive consensus while recovery settles. Withdraw this worker's
                // last judgment so it cannot be used to admit a newcomer afterward.
                reconciliation
                    .shutdown
                    .run_until_cancelled(reconciliation.cluster.publish_admission_verdicts(None))
                    .await
                    .discarded("shutdown also ends local admission judgment");
            }
        }
    });
    (task, failure)
}

impl MembershipReconciliation {
    async fn run(&self) -> Result<(), Report<AppError>> {
        let change_membership = async {
            self.bootstrap().await?;
            self.reconcile().await
        };
        nervix_primitives::select! {
            result = change_membership => result,
            result = self.publish_parameters() => result,
            result = self.publish_verdicts() => result,
        }
    }

    async fn bootstrap(&self) -> Result<(), Report<AppError>> {
        let observer = self.administrator.observer();
        let mut topology = observer.subscribe_topology();
        let mut identity = observer.subscribe_membership_inputs();
        let mut parameters = observer.subscribe_cluster_parameters();
        if self.allow_bootstrap {
            // Either answer completes the one bootstrap operation. A persisted node already has
            // what it needs, so its store need not answer this question again.
            self.administrator
                .maybe_initialize()
                .await
                .change_context(AppError::StartConsensus)?;
        }

        loop {
            consume_budget().await;
            topology.mark_seen();
            identity.mark_unchanged();
            parameters.mark_unchanged();
            let tenure = topology.leader_tenure();
            let has_identity = observer.cluster_identity().is_some();
            let has_parameters = !self.allow_bootstrap || observer.cluster_parameters().is_some();
            if has_identity && has_parameters {
                return Ok(());
            }

            if tenure
                .as_ref()
                .is_some_and(|led| led.leader_id() == self.proposer.local_node_id())
            {
                let attempted_under = self.proposer.current_writable_tenure();
                if let Err(cause) = self.seed_missing_record(has_identity).await {
                    let context = if has_identity {
                        AppError::SeedClusterParameters
                    } else {
                        AppError::SeedClusterIdentity
                    };
                    let Some(retry) = Retry::after(&cause, attempted_under) else {
                        return Err(cause.change_context(context));
                    };
                    warn!(error = %format_args!("{cause:#}"), "{context}");
                    let open = nervix_primitives::select! {
                        open = topology.changed_tenure(tenure.as_ref()) => open,
                        _ = self.retry_ready(Some(&retry)) => true,
                    };
                    if !open {
                        return Err(Report::new(AppError::MembershipConsensusStopped));
                    }
                    continue;
                }
            }

            // Subscribed before reading either record. An initially absent record can be seeded
            // by this pass or be applied from the current leader before the wait begins.
            let open = nervix_primitives::select! {
                open = topology.changed() => open,
                result = identity.changed() => result.is_ok(),
                result = parameters.changed() => result.is_ok(),
            };
            if !open {
                return Err(Report::new(AppError::MembershipConsensusStopped));
            }
        }
    }

    async fn seed_missing_record(&self, has_identity: bool) -> Result<(), Report<ConsensusError>> {
        if has_identity {
            self.proposer
                .seed_cluster_parameters(self.parameter_seeds)
                .await
        } else {
            cluster_identity::seed(&self.proposer, &self.fault).await
        }
    }

    async fn reconcile(&self) -> Result<(), Report<AppError>> {
        let observer = self.administrator.observer();
        let mut inputs = ReconciliationInputs::subscribe(&self.cluster, &observer).await;
        let mut candidates = MembershipCandidates::default();
        let mut last_tenure = None;
        let mut retry = None;
        loop {
            consume_budget().await;
            self.metrics
                .record_maintenance_pass(MaintenanceLoop::Membership);
            inputs.mark_seen();
            let tenure = inputs.topology.leader_tenure();
            if tenure != last_tenure {
                retry = None;
                last_tenure = tenure;
            }
            let attempted_under = self.proposer.current_writable_tenure();
            let result = self
                .administrator
                .reconcile_nodes(async {
                    let current = self.cluster.gossip_state().await.membership_candidates();
                    if let Some(Retry::Membership(wait)) = &retry
                        && wait.candidate_changed(&candidates, &current)
                    {
                        // The failed operation was for a run that changed or left.
                        retry = None;
                    }
                    candidates = current.clone();
                    (current, retry.is_none())
                })
                .await;
            if let Err(cause) = result {
                retry = Retry::after(&cause, attempted_under);
                if retry.is_none() {
                    return Err(cause.change_context(AppError::ReconcileMembership));
                }
                warn!(error = %format_args!("{cause:#}"), "raft membership reconciliation is waiting to retry");
            }
            nervix_primitives::select! {
                _ = self.retry_ready(retry.as_ref()) => retry = None,
                wake = inputs.changed(&candidates) => match wake {
                    InputChange::GossipStopped => return Ok(()),
                    InputChange::ConsensusStopped => return Err(Report::new(AppError::MembershipConsensusStopped)),
                    InputChange::Changed => {}
                },
            }
        }
    }

    /// Publish committed records independently of a membership mutation waiting for replies.
    async fn publish_parameters(&self) -> Result<(), Report<AppError>> {
        let observer = self.administrator.observer();
        let mut committed = observer.subscribe_cluster_parameters();
        let mut published = None;
        loop {
            consume_budget().await;
            committed.mark_unchanged();
            let record = observer.cluster_parameters();
            if let Some(record) = record
                && Some(record) != published
            {
                self.cluster.publish_cluster_parameters(record, false).await;
                published = Some(record);
            }
            if committed.changed().await.is_err() {
                return Err(Report::new(AppError::MembershipConsensusStopped));
            }
        }
    }

    async fn publish_verdicts(&self) -> Result<(), Report<AppError>> {
        let topology = self.administrator.observer().subscribe_topology();
        publish_verdict_changes(
            self.administrator.subscribe_admission_verdicts(),
            GossipVerdictPublication {
                local: self.proposer.local_node_id(),
                cluster: &self.cluster,
                topology,
            },
        )
        .await;
        Err(Report::new(AppError::MembershipConsensusStopped))
    }

    async fn retry_ready(&self, retry: Option<&Retry>) {
        let ready = match retry {
            None | Some(Retry::Leadership) => false,
            Some(Retry::Lease {
                term,
                attempted_under,
            }) => self
                .proposer
                .wait_for_write_after_refusal(*term, attempted_under.as_ref())
                .await
                .is_ok(),
            Some(Retry::LogRoom) => {
                self.proposer.wait_for_log_room().await;
                true
            }
            Some(Retry::Membership(progress)) => {
                self.administrator
                    .wait_for_membership_progress(progress)
                    .await
            }
        };
        if !ready {
            // The topology subscription is already following the tenure and notices when it ends.
            pending::<()>().await;
        }
    }
}

enum Retry {
    Leadership,
    Lease {
        term: u64,
        attempted_under: Option<WritableTenure>,
    },
    LogRoom,
    Membership(MembershipRetry),
}

impl Retry {
    fn after(
        cause: &Report<ConsensusError>,
        attempted_under: Option<WritableTenure>,
    ) -> Option<Self> {
        match cause.current_context() {
            ConsensusError::LeadershipLost {
                observed: LeadershipObservation::UnconfirmedLease { term },
            } => Some(Self::Lease {
                term: *term,
                attempted_under,
            }),
            ConsensusError::LeadershipLost { .. } => Some(Self::Leadership),
            ConsensusError::LogRetentionSaturated { .. } => Some(Self::LogRoom),
            _ => cause
                .downcast_ref::<MembershipRetry>()
                .cloned()
                .map(Self::Membership),
        }
    }
}

enum InputChange {
    Changed,
    GossipStopped,
    ConsensusStopped,
}

/// Subscriptions stay registered through every pass, so changes during a pass are retained.
struct ReconciliationInputs<'a> {
    gossip: GossipInput<'a>,
    topology: RaftTopologyWatcher,
    committed: watch::Receiver<u64>,
}

impl<'a> ReconciliationInputs<'a> {
    async fn subscribe(cluster: &'a ClusterHandle, observer: &Observer) -> Self {
        let topology = observer.subscribe_topology();
        let committed = observer.subscribe_membership_inputs();
        let gossip = GossipInput::subscribe(cluster).await;
        Self {
            gossip,
            topology,
            committed,
        }
    }

    fn mark_seen(&mut self) {
        self.gossip.live_nodes.mark_seen();
        self.topology.mark_seen();
        self.committed.mark_unchanged();
    }

    async fn changed(&mut self, candidates: &MembershipCandidates) -> InputChange {
        wait_for_reconciliation_input(
            wait_for_change(candidates, &mut self.gossip),
            self.topology.changed(),
            async { self.committed.changed().await.is_ok() },
        )
        .await
    }
}

async fn wait_for_reconciliation_input(
    live_change: impl Future<Output = bool> + Send,
    topology_change: impl Future<Output = bool> + Send,
    committed_change: impl Future<Output = bool> + Send,
) -> InputChange {
    nervix_primitives::select! {
        biased;
        open = topology_change => if open { InputChange::Changed } else { InputChange::ConsensusStopped },
        open = committed_change => if open { InputChange::Changed } else { InputChange::ConsensusStopped },
        open = live_change => if open { InputChange::Changed } else { InputChange::GossipStopped },
    }
}

/// An input whose subscription was registered before the owner reads its first value.
trait RetainedInput<T>: Send {
    fn read(&self) -> impl Future<Output = T> + Send;
    fn changed(&mut self) -> impl Future<Output = bool> + Send;
}

struct GossipInput<'a> {
    cluster: &'a ClusterHandle,
    live_nodes: LiveNodeWatcher,
}

impl<'a> GossipInput<'a> {
    async fn subscribe(cluster: &'a ClusterHandle) -> Self {
        Self {
            cluster,
            live_nodes: cluster.watch_live_nodes().await,
        }
    }
}

impl RetainedInput<MembershipCandidates> for GossipInput<'_> {
    async fn read(&self) -> MembershipCandidates {
        self.cluster.gossip_state().await.membership_candidates()
    }

    async fn changed(&mut self) -> bool {
        self.live_nodes.changed().await
    }
}

impl RetainedInput<Option<ClusterParameterRecord>> for GossipInput<'_> {
    async fn read(&self) -> Option<ClusterParameterRecord> {
        self.cluster.live_cluster_parameters().await
    }

    async fn changed(&mut self) -> bool {
        self.live_nodes.changed().await
    }
}

struct CommittedParameters<'a> {
    observer: &'a Observer,
    committed: watch::Receiver<u64>,
}

impl RetainedInput<Option<ClusterParameterRecord>> for CommittedParameters<'_> {
    async fn read(&self) -> Option<ClusterParameterRecord> {
        self.observer.cluster_parameters()
    }

    async fn changed(&mut self) -> bool {
        self.committed.changed().await.is_ok()
    }
}

/// Filter gossip before entering a consensus pass. Changing subscription interest or publishing
/// the pass's results into gossip does not change its membership candidates.
async fn wait_for_change<T: PartialEq + Sync>(
    preceding: &T,
    input: &mut impl RetainedInput<T>,
) -> bool {
    while input.changed().await {
        consume_budget().await;
        if input.read().await != *preceding {
            return true;
        }
    }
    false
}

trait VerdictPublication: Send {
    fn current_local_term(&self) -> Option<u64>;
    fn topology_changed(&mut self) -> impl Future<Output = bool> + Send;
    fn publish(&self, verdicts: Option<&AdmissionVerdicts>) -> impl Future<Output = ()> + Send;
}

struct GossipVerdictPublication<'a> {
    local: &'a ClusterNodeName,
    cluster: &'a ClusterHandle,
    topology: RaftTopologyWatcher,
}

impl VerdictPublication for GossipVerdictPublication<'_> {
    fn current_local_term(&self) -> Option<u64> {
        match self.topology.leader_tenure() {
            Some(tenure) if tenure.leader_id() == self.local => Some(tenure.term()),
            _ => None,
        }
    }

    async fn topology_changed(&mut self) -> bool {
        self.topology.changed().await
    }

    async fn publish(&self, verdicts: Option<&AdmissionVerdicts>) {
        self.cluster.publish_admission_verdicts(verdicts).await;
    }
}

/// Follow judged verdicts and Raft leadership even while the reconciliation turn is held.
async fn publish_verdict_changes(
    mut verdicts: watch::Receiver<Option<AdmissionVerdicts>>,
    mut publication: impl VerdictPublication,
) {
    let mut published = None;
    loop {
        consume_budget().await;
        let judged = verdicts.borrow_and_update().clone();
        let current =
            judged.filter(|judged| publication.current_local_term() == Some(judged.leader_term()));
        if current != published {
            publication.publish(current.as_ref()).await;
            published = current;
        }
        let open = nervix_primitives::select! {
            biased;
            open = publication.topology_changed() => open,
            result = verdicts.changed() => result.is_ok(),
        };
        if !open {
            return;
        }
    }
}

pub(super) async fn wait_for_initial_parameters(
    cluster: &ClusterHandle,
    observer: &Observer,
    from_peers: bool,
) -> Result<ClusterParameterRecord, Report<AppError>> {
    if from_peers {
        return wait_for_parameters(GossipInput::subscribe(cluster).await).await;
    }
    wait_for_parameters(CommittedParameters {
        observer,
        committed: observer.subscribe_cluster_parameters(),
    })
    .await
}

async fn wait_for_parameters(
    mut input: impl RetainedInput<Option<ClusterParameterRecord>>,
) -> Result<ClusterParameterRecord, Report<AppError>> {
    loop {
        consume_budget().await;
        if let Some(record) = input.read().await {
            return Ok(record);
        }
        if !input.changed().await {
            return Err(Report::new(AppError::ClusterParameterSourceStopped));
        }
    }
}

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;
