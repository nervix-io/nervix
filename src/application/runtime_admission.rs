//! Admission and serialized installation of ownership-sensitive runtime execution.
//!
//! Layer: control plane.
//!
//! - **Owns.** The process-local linearizable catch-up proof and ordering of coherent runtime-state
//!   installation and activation after that proof and this run's committed capacity claim: the
//!   one installation turn, the task each installation or activation runs to its end in, the order
//!   of planning a revision and switching the hostnames an earlier plan held, the staged build and
//!   publication of the registry view of each admitted revision, with the wait of every reader that
//!   needs one, and the record and log of the newest revision this node could not build.
//! - **Depends on.** Consensus observation, the registry view, execution primitive
//!   synchronization and shutdown, and the test harness's hold of a view build, which a node built
//!   without the harness never takes.
//! - **Must not know.** Runtime graph internals, connector implementations, or scheduling policy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::time::Duration;

use error_stack::Report;
use meticulous::ResultExt as _;
use nervix_consensus::{
    ConsensusConflict, ConsensusError, ConsensusRuntimeState, Observer, Proposer,
    RunAdmissionRefusal, RuntimeAdmissionReadError,
};
use nervix_interconnect::Transport;
use nervix_models::{
    AdmissionGeneration, ClusterNodeName, ClusterParameterRecord, DomainName, NodeGraphs,
    ProposeRunAdmissionRequest, RefusedGraphs, RunAdmissionDecision, RunAdmissionId,
};
use nervix_primitives::sync::{
    Arc, CancellationToken, Mutex, OwnedMutexGuard, StdArc, blocking::OnceLock, watch,
};
use tracing::{debug, error, info, warn};

use crate::{
    cluster::ClusterHandle,
    registry::{
        CommittedRevision, InstalledSchedule, RefusedDomain, Registry, RegistryError,
        RegistryRevision, RegistryView, ViewPublication,
    },
    runtime::{
        CommittedRuntimeFacts, EndedSave, HostnameSwitch, LocalSave, LocalSaveReport, Runtime,
        RuntimeError,
    },
};

/// What this node's runtime applied of the committed schedule.
#[derive(Debug, Default)]
struct AppliedSchedule {
    /// The last revision this node applied whole to every domain; none before its first. A revision
    /// that left hostnames with their previous owners is not applied whole until it switched them.
    revision: Option<u64>,
    /// The committed schedule each domain's execution runs, which that domain's next change is
    /// planned against.
    installed: InstalledSchedule,
}

/// An admitted revision whose registry view this node could not build.
#[derive(Debug, Clone, PartialEq, Eq)]
struct RefusedView {
    revision: RegistryRevision,
    /// The first domain, in name order, whose Models do not build.
    domain: DomainName,
    /// The validation failure with its whole chain. It names the domain's entities and no
    /// revision, so the same cause reads the same at every revision that keeps it.
    reason: String,
}

/// One verified, run-bound scheduler admission currently held by this process.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::application) struct ActiveAdmission {
    pub(in crate::application) committed_log_index: u64,
    pub(in crate::application) decision: RunAdmissionDecision,
}

/// The process-start barrier and runtime-installation sequencer shared by every installation path.
pub(in crate::application) struct RuntimeAdmission {
    retry_interval: Duration,
    identity: nervix_models::ClusterNodeIdentity,
    /// The verified run-bound scheduler decision currently authorizing this process, absent until
    /// admitted or after an earlier grant is revoked (for example when this run is recorded lost).
    active_admission: watch::Sender<Option<ActiveAdmission>>,
    /// The admission generation to request on the next admission attempt within this process run.
    next_generation: Mutex<AdmissionGeneration>,
    /// Turns `true` while `active_admission` holds a verified decision and `false` when revoked,
    /// so waiters that subscribed before reading [`Self::is_admitted`] wake on every transition.
    admitted: watch::Sender<bool>,
    attempt: Mutex<()>,
    /// The turn of every local installation and activation. A section keeps it in the task it runs
    /// in until it ends, so the turn is shared with that task through Tokio's owned guard, which
    /// takes the standard `Arc`.
    installation: StdArc<Mutex<()>>,
    /// The installation turn this stopping node keeps for good, so that no installation begins once
    /// its save, or terminal teardown, stops what it runs.
    finished: OnceLock<OwnedMutexGuard<()>>,
    /// What this node applied of the committed schedule. A failed revision is retried, and a later
    /// one applied, against the schedule each domain's execution runs, including after a local WASM
    /// reset application.
    applied_schedule: Mutex<AppliedSchedule>,
    /// The registry that holds the view of the newest admitted revision this node installed.
    registry: Arc<Registry>,
    /// The revision of the registry view this node published last, none before its first. A
    /// reader that subscribed before it read the registry learns of every publication.
    registry_published: watch::Sender<Option<RegistryRevision>>,
    /// The newest admitted revision this node could not build, until it publishes the view of that
    /// revision or of a later one.
    refused_view: watch::Sender<Option<RefusedView>>,
    /// The test harness's seams, which can hold a view build between two domains; a node built
    /// without the harness holds a marker that never does.
    fault_injection: crate::ConfiguredFaultInjection,
}

impl RefusedView {
    /// The refusal as the node's cluster status names it.
    fn into_status(self) -> RefusedGraphs {
        RefusedGraphs {
            revision: self.revision.runtime(),
            domain: self.domain,
            reason: self.reason,
        }
    }
}

impl RuntimeAdmission {
    pub(in crate::application) fn new(
        identity: nervix_models::ClusterNodeIdentity,
        retry_interval: Duration,
        registry: Arc<Registry>,
        fault_injection: crate::ConfiguredFaultInjection,
    ) -> Self {
        Self {
            retry_interval,
            identity,
            active_admission: watch::channel(None).0,
            next_generation: Mutex::new(AdmissionGeneration::FIRST),
            admitted: watch::channel(false).0,
            attempt: Mutex::new(()),
            installation: StdArc::new(Mutex::new(())),
            finished: OnceLock::new(),
            applied_schedule: Mutex::new(AppliedSchedule::default()),
            registry,
            registry_published: watch::channel(None).0,
            refused_view: watch::channel(None).0,
            fault_injection,
        }
    }

    /// The registry view of the newest admitted revision this node installed, or none before its
    /// first: a node that has not caught up with a majority since it started has no view.
    pub(in crate::application) fn registry_view(&self) -> Option<StdArc<RegistryView>> {
        self.registry.view()
    }

    /// Whether this node loaded the committed graphs of an admitted revision since it started. It
    /// stays so: a node that cannot build a newer revision keeps the view, and runs the graphs, of
    /// the last one it built.
    pub(in crate::application) fn has_loaded_graphs(&self) -> bool {
        self.registry.view().is_some()
    }

    /// The revision whose committed graphs this node loaded last, and the newer revision it could
    /// not build.
    pub(in crate::application) fn graphs(&self) -> NodeGraphs {
        // The refusal is read first, so a view published between the two reads is seen with it, and
        // a refusal that view covers is left out.
        let refused = self.refused_view.borrow().clone();
        let Some(view) = self.registry.view() else {
            return NodeGraphs {
                loaded_revision: None,
                refused: refused.map(RefusedView::into_status),
            };
        };
        let loaded = view.revision();
        let refused = match refused {
            Some(refused) if refused.revision.supersedes(loaded) => Some(refused.into_status()),
            Some(_) | None => None,
        };
        NodeGraphs {
            loaded_revision: Some(loaded.runtime()),
            refused,
        }
    }

    /// Subscribes to the registry views this node publishes. Subscribe before reading
    /// [`Self::registry_view`], so a publication between the read and the wait wakes it.
    pub(in crate::application) fn subscribe_registry_views(
        &self,
    ) -> watch::Receiver<Option<RegistryRevision>> {
        self.registry_published.subscribe()
    }

    /// The registry view of the newest admitted revision this node installed, once it installed
    /// one. The installation that publishes it follows this node's catch-up with a majority.
    pub(in crate::application) async fn admitted_registry_view(&self) -> StdArc<RegistryView> {
        let mut published = self.registry_published.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Some(view) = self.registry.view() {
                return view;
            }
            published.changed().await.assured(
                "the admission owns the publication sender and outlives every reader it serves",
            );
        }
    }

    /// Builds the registry view of the admitted `state` with its committed `parameters`, one domain
    /// per cooperative unit, and publishes it unless a view of the same or a newer revision is
    /// published already. A domain the published view holds with the same Models keeps its built
    /// graph. A revision with a domain that does not build publishes nothing: the node keeps the
    /// view it had, and [`Self::graphs`] names the domain and the reason until a later revision
    /// builds.
    pub(in crate::application) async fn install_registry_view(
        &self,
        state: &ConsensusRuntimeState,
        parameters: &ClusterParameterRecord,
    ) -> error_stack::Result<ViewPublication, RegistryError> {
        let revision = RegistryRevision::new(state.revision, parameters.revision);
        if let Some(published) = self.registry.view()
            && !revision.supersedes(published.revision())
        {
            return Ok(ViewPublication::Superseded {
                published: published.revision(),
            });
        }
        let mut stage = self
            .registry
            .stage(revision, &parameters.values, &state.schedule);
        while stage
            .build_next()
            .map_err(|refused| self.refuse_view(revision, refused))?
        {
            nervix_primitives::task::consume_budget().await;
            // A recovery scenario can end the node here, with one domain of the revision built and
            // the view not yet published.
            self.fault_injection
                .pause_registry_view_build_if_armed(self.identity.node_id())
                .await;
        }
        let staged = stage.finish();
        let reused = staged.reused;
        let rebuilt = staged.rebuilt.len();
        let domains = staged.view.domain_count();
        let view_revision = staged.view.revision();
        let mut described = Vec::with_capacity(rebuilt);
        for domain in staged.rebuilt {
            if let Some(description) = staged.view.describe_domain(&domain) {
                described.push((domain, description));
            }
        }
        let publication = self.registry.publish(staged.view);
        match publication {
            ViewPublication::Published => {
                self.refused_view.send_if_modified(|held| match held {
                    Some(refused) if !refused.revision.supersedes(view_revision) => {
                        *held = None;
                        true
                    }
                    Some(_) | None => false,
                });
                self.registry_published.send_replace(Some(view_revision));
                for (domain, description) in described {
                    info!(
                        domain = domain.as_str(),
                        revision = view_revision.runtime(),
                        node_count = description.node_count,
                        edge_count = description.edge_count,
                        "built the graph of a domain's committed Models\n{}",
                        description.graph
                    );
                }
                info!(
                    revision = view_revision.runtime(),
                    parameters_revision = view_revision.parameters().get(),
                    domains,
                    rebuilt,
                    reused,
                    "published the registry view of an admitted revision"
                );
            }
            ViewPublication::Superseded { published } => {
                debug!(
                    revision = view_revision.runtime(),
                    published = published.runtime(),
                    "a newer registry view was published while this one was built"
                );
            }
        }
        Ok(publication)
    }

    /// Records that `refused` keeps this node from building the view of `revision`, and returns the
    /// report of the failed installation. The cause is logged when it is not the one the node holds
    /// already: a later revision that keeps the cause, and another attempt at the same revision,
    /// log nothing.
    fn refuse_view(
        &self,
        revision: RegistryRevision,
        refused: RefusedDomain,
    ) -> Report<RegistryError> {
        let RefusedDomain { domain, cause } = refused;
        let refused = RefusedView {
            revision,
            domain: domain.clone(),
            reason: format!("{cause:#}"),
        };
        let report = cause.change_context(RegistryError::CommittedDomain {
            domain,
            revision: revision.runtime(),
        });
        let mut changed = false;
        self.refused_view.send_if_modified(|held| {
            match held {
                Some(held) if !revision.supersedes(held.revision) => return false,
                Some(held) => {
                    changed = held.domain != refused.domain || held.reason != refused.reason;
                }
                None => changed = true,
            }
            *held = Some(refused);
            true
        });
        if !changed {
            return report;
        }
        match self.registry.view() {
            Some(view) => warn!(
                revision = revision.runtime(),
                running = view.revision().runtime(),
                error = %format_args!("{report:#}"),
                "cannot load the committed graphs; this node keeps the ones it runs and tries \
                 again when the next change commits"
            ),
            None => error!(
                revision = revision.runtime(),
                error = %format_args!("{report:#}"),
                "cannot load the committed graphs; this node runs none, is not ready and tries \
                 again when the next change commits"
            ),
        }
        report
    }

    pub(in crate::application) fn retry_interval(&self) -> Duration {
        self.retry_interval
    }

    /// A session may classify an absent or stopped endpoint as final only after this node has
    /// caught up through a quorum-confirmed log boundary and received a matching run-bound
    /// scheduler admission decision. Before that, its local domain snapshot may still describe
    /// the state from before a committed START or move.
    pub(in crate::application) fn is_admitted(&self) -> bool {
        self.active_admission.borrow().is_some()
    }

    /// The currently active run-bound scheduler admission decision, absent until admitted or
    /// while re-establishing admission after a revoked grant.
    pub(in crate::application) fn active_decision(&self) -> Option<RunAdmissionDecision> {
        self.active_admission
            .borrow()
            .as_ref()
            .map(|active| active.decision.clone())
    }

    /// Verifies that the locally held admission grant still matches the committed consensus state
    /// for this node's run. Returns `false` if this node is not admitted or if consensus revoked
    /// or replaced its grant (for example because the run was recorded lost).
    pub(in crate::application) fn verify_still_admitted(&self, consensus: &Observer) -> bool {
        let Some(active) = self.active_admission.borrow().clone() else {
            return false;
        };
        consensus
            .run_admission_decision(self.identity.node_id())
            .is_some_and(|committed| {
                committed.admission == active.decision.admission
                    && committed.basis.decision_log_index
                        == active.decision.basis.decision_log_index
            })
    }

    /// Subscribes to this node's admission. Subscribe before reading [`Self::is_admitted`], so an
    /// admission between the read and the wait wakes it.
    pub(in crate::application) fn subscribe_admitted(&self) -> watch::Receiver<bool> {
        self.admitted.subscribe()
    }

    /// Applies what this node has left to apply of `state`. A revision that hands hostnames to other
    /// domains leaves them with their previous owners first, and is applied again once
    /// [`Self::switch_held_hostnames`] switched them.
    pub(in crate::application) async fn apply_planned_cluster_state(
        &self,
        runtime: &Runtime,
        local_node_id: &ClusterNodeName,
        state: &ConsensusRuntimeState,
    ) -> error_stack::Result<(), RuntimeError> {
        let mut applied = self.applied_schedule.lock().await;
        if applied
            .revision
            .is_some_and(|revision| state.revision <= revision)
        {
            return Ok(());
        }
        let committed = CommittedRevision {
            runtime_revision: Some(state.revision),
            schedule: &state.schedule,
            domains: &state.domains,
        };
        let planned =
            match applied
                .installed
                .plan(local_node_id, committed, &runtime.served_hostnames())
            {
                Ok(planned) => planned,
                Err(error) => {
                    runtime.record_failed_runtime_application(state.revision);
                    return Err(error.change_context(RuntimeError::PlanScheduleRevision));
                }
            };
        let application = runtime
            .apply_planned_cluster_state(
                local_node_id,
                state.revision,
                CommittedRuntimeFacts {
                    domains: &state.domains,
                    domain_clock_authorities: &state.domain_clock_authorities,
                    mqtt_session_retirements: &state.mqtt_session_retirements,
                    checkpoint_lineages: &state.checkpoint_lineages,
                    recorded_moves: &state.recorded_moves,
                },
                &planned,
            )
            .await;
        // An attempt that fails part way has still brought the domains before the failing one to
        // this revision, so each domain's next change is planned from what its execution runs now.
        let attempt = applied.installed.record_attempt(
            &planned,
            &state.schedule,
            &runtime.installed_revision_digests(),
        );
        if application.is_err() && !attempt.advanced.is_empty() {
            let domains = attempt
                .advanced
                .iter()
                .map(DomainName::as_str)
                .collect::<Vec<_>>();
            info!(
                %local_node_id,
                revision = state.revision,
                ?domains,
                "a failed application brought these domains to its revision; the next change of \
                 each is planned from the revision it runs"
            );
        }
        if !attempt.unplanned.is_empty() {
            let domains = attempt
                .unplanned
                .iter()
                .map(DomainName::as_str)
                .collect::<Vec<_>>();
            warn!(
                %local_node_id,
                revision = state.revision,
                ?domains,
                "these domains run a revision schedule application did not install; their next \
                 change replaces their execution"
            );
        }
        application?;
        if planned.transfers.hostnames.is_empty() {
            applied.revision = Some(state.revision);
        }
        Ok(())
    }

    /// Switches the hostnames that the application of `revision` held and whose next owners this
    /// node runs, and answers what the node has left to do for the revision. No revision is planned
    /// meanwhile: a plan made from what the node served before the switch would give the hostnames
    /// back.
    pub(in crate::application) async fn switch_held_hostnames(
        &self,
        runtime: &Runtime,
        revision: u64,
    ) -> error_stack::Result<HostnameSwitch, RuntimeError> {
        let _planning = self.applied_schedule.lock().await;
        runtime.switch_held_hostnames(revision).await
    }

    /// Waits for this node's installation turn, which serializes each local runtime installation
    /// or activation. `shutdown` ends the wait; once this node keeps the turn for good, only
    /// `shutdown` ends it.
    pub(in crate::application) async fn begin_installation(
        &self,
        shutdown: &CancellationToken,
    ) -> Option<InstallationTurn> {
        let installation = StdArc::clone(&self.installation).lock_owned();
        tokio::pin!(installation);
        nervix_primitives::select! {
            biased;
            _ = shutdown.cancelled() => None,
            turn = &mut installation => Some(InstallationTurn { turn }),
        }
    }

    /// Runs `save`, the save of this stopping node, and returns what it cut. Installations go on
    /// until everything the node runs rests. The save stops all of it under the installation turn,
    /// and this node then keeps the turn for good, so none begins from there on. `shutdown` ends
    /// the wait for the turn.
    pub(in crate::application) async fn save_ending_installations(
        &self,
        save: LocalSave,
        shutdown: &CancellationToken,
    ) -> LocalSaveReport {
        let EndedSave { report, hold } = save.run(|| self.begin_installation(shutdown)).await;
        // Without the turn, `shutdown` came while the node rested, and it ends every wait for the
        // turn, so no installation begins any more either.
        if let Some(turn) = hold {
            self.end_installations(turn);
        }
        report
    }

    /// Keeps `turn` for good, so that no installation begins on this node any more. An application
    /// that asks for the turn from now on waits until its own shutdown ends the wait.
    fn end_installations(&self, turn: InstallationTurn) {
        let InstallationTurn { turn } = turn;
        self.finished.set(turn).assured(
            "the caller has the turn, and once `finished` holds it the turn is never free again, \
             so nobody has it a second time",
        );
    }

    /// Waits for the installation or activation still under way, and keeps the turn, so that none
    /// begins any more.
    ///
    /// Terminal teardown calls this once drain support has ended, before it stops the runtime. A
    /// section keeps its turn until it ends, so taking the turn waits for the last one under way.
    /// The turn is kept for good: an application that checked the shutdown before drain support
    /// ended, and asks for the turn only now, waits for it until that shutdown ends its wait,
    /// instead of beginning a section while the runtime stops. A node that saved what it holds
    /// keeps the turn already.
    pub(in crate::application) async fn finish_installations(&self) {
        if self.finished.get().is_some() {
            return;
        }
        let turn = StdArc::clone(&self.installation).lock_owned().await;
        self.end_installations(InstallationTurn { turn });
    }

    /// Return state after the own-run record commits, the leader proves a fresh strict quorum
    /// read, and the leader scheduler commits a matching run-bound admission decision after this
    /// run's admission request. If a previously held grant was revoked in consensus (for example
    /// because this run was recorded lost during a partition), this advances the admission
    /// generation within the same process, resets runtime progress for the new admission, and
    /// obtains a fresh scheduler decision before returning state.
    pub(in crate::application) async fn runtime_state(
        &self,
        consensus: &Proposer,
        cluster: &ClusterHandle,
        interconnect: &Transport,
        progress: &super::completion::ApplicationProgressState,
        shutdown: &CancellationToken,
    ) -> Option<ConsensusRuntimeState> {
        if shutdown.is_cancelled() {
            return None;
        }
        if self.verify_still_admitted(consensus) {
            return Some(consensus.current_runtime_state().await);
        }

        let attempt = self.attempt.lock();
        tokio::pin!(attempt);
        let _attempt = nervix_primitives::select! {
            biased;
            _ = shutdown.cancelled() => return None,
            attempt = &mut attempt => attempt,
        };
        if shutdown.is_cancelled() {
            return None;
        }
        if self.verify_still_admitted(consensus) {
            return Some(consensus.current_runtime_state().await);
        }
        // If this process previously held an admission grant that consensus has since revoked
        // (e.g. recorded lost and returning within the same process), revoke the local grant and
        // advance the admission generation so progress and schedules are scoped to the fresh
        // admission.
        let revoked_previous = self.active_admission.borrow().clone();
        if let Some(previous) = revoked_previous {
            self.active_admission.send_replace(None);
            self.admitted.send_replace(false);
            let mut generation = self.next_generation.lock().await;
            if let Ok(next) = previous.decision.admission.generation.next()
                && next > *generation
            {
                *generation = next;
            }
            let next_generation = *generation;
            drop(generation);
            progress.begin_admission_generation(next_generation);
            self.applied_schedule.lock().await.revision = None;
            info!(
                previous_generation = previous.decision.admission.generation.get(),
                next_generation = next_generation.get(),
                "previous run admission grant was revoked; requiring a fresh scheduler decision"
            );
        }

        let mut topology = consensus.subscribe_topology();
        let mut availability = cluster.subscribe_state_changes().await;
        let mut reported_wait = false;
        loop {
            nervix_primitives::task::consume_budget().await;
            let recorded = shutdown
                .run_until_cancelled(consensus.wait_for_node_record(&self.identity))
                .await?;
            if !recorded {
                return None;
            }

            // 1. Fresh strict quorum read applied locally.
            let committed_log_index = loop {
                nervix_primitives::task::consume_budget().await;
                let connections = interconnect.connection_changes();
                tokio::pin!(connections);
                let admission = nervix_primitives::select! {
                    biased;
                    _ = shutdown.cancelled() => return None,
                    admission = consensus.admitted_runtime_state() => admission,
                };
                match admission {
                    Ok(admission) => break admission.committed_log_index(),
                    Err(error) => {
                        if !reported_wait {
                            warn!(
                                error = %format_args!("{error:#}"),
                                "runtime execution is waiting for linearizable consensus catch-up"
                            );
                            reported_wait = true;
                        }
                        let waits_for_peer = match error.current_context() {
                            RuntimeAdmissionReadError::LeaderUnreachable => true,
                            RuntimeAdmissionReadError::NoLeader
                            | RuntimeAdmissionReadError::LeadershipChanged => false,
                            RuntimeAdmissionReadError::RaftStopped => return None,
                        };
                        nervix_primitives::select! {
                            biased;
                            _ = shutdown.cancelled() => return None,
                            changed = topology.changed() => {
                                if !changed {
                                    return None;
                                }
                            }
                            () = availability.wait_for_change_or_next_unavailability(), if waits_for_peer => {}
                            () = &mut connections, if waits_for_peer => {}
                        }
                    }
                }
            };

            // 2. Submit a run-bound admission request after the strict read.
            let generation = *self.next_generation.lock().await;
            let admission_id = RunAdmissionId::new(self.identity.clone(), generation);
            let request = ProposeRunAdmissionRequest {
                admission: admission_id.clone(),
                strict_read_log_index: committed_log_index,
            };
            let request_log_index = loop {
                nervix_primitives::task::consume_budget().await;
                let connections = interconnect.connection_changes();
                tokio::pin!(connections);
                let submitted = nervix_primitives::select! {
                    biased;
                    _ = shutdown.cancelled() => return None,
                    submitted = consensus.request_run_admission(request.clone()) => submitted,
                };
                match submitted {
                    Ok(log_index) => break log_index,
                    Err(error) => {
                        if matches!(
                            error.current_context(),
                            ConsensusError::Conflict(ConsensusConflict::RunAdmission {
                                refusal: RunAdmissionRefusal::StaleGeneration,
                            })
                        ) {
                            if let Some(existing) =
                                consensus.run_admission_decision(self.identity.node_id())
                                && existing.admission == admission_id
                            {
                                break existing.basis.request_log_index;
                            }
                            let mut next_gen = self.next_generation.lock().await;
                            if let Ok(bumped) = next_gen.next() {
                                *next_gen = bumped;
                                progress.begin_admission_generation(bumped);
                            }
                            break u64::MAX;
                        }
                        debug!(
                            error = %format_args!("{error:#}"),
                            "waiting to commit run-admission request"
                        );
                        let waits_for_peer = matches!(
                            error.current_context(),
                            ConsensusError::RunAdmissionRequestPending
                        );
                        nervix_primitives::select! {
                            biased;
                            _ = shutdown.cancelled() => return None,
                            changed = topology.changed() => {
                                if !changed {
                                    return None;
                                }
                            }
                            () = availability.wait_for_change_or_next_unavailability(), if waits_for_peer => {}
                            () = &mut connections, if waits_for_peer => {}
                        }
                    }
                }
            };
            if request_log_index == u64::MAX {
                continue;
            }

            // 3. Wait event-driven for the leader scheduler's matching committed decision.
            let waited = shutdown
                .run_until_cancelled(
                    consensus.wait_for_run_admission_decision(&admission_id, request_log_index),
                )
                .await?;
            let Some(decision) = waited else {
                debug!(
                    admission = %admission_id,
                    request_log_index,
                    "pending run-admission request cleared before decision; retrying admission"
                );
                continue;
            };
            if decision
                .authorizes_request(&admission_id, request_log_index)
                .is_err()
            {
                continue;
            }
            if consensus
                .run_admission_decision(self.identity.node_id())
                .as_ref()
                != Some(&decision)
            {
                continue;
            }
            self.active_admission.send_replace(Some(ActiveAdmission {
                committed_log_index,
                decision: decision.clone(),
            }));
            self.admitted.send_replace(true);
            info!(
                committed_log_index,
                request_log_index = decision.basis.request_log_index,
                scheduler_decision_log_index = decision.basis.decision_log_index,
                admission_generation = decision.admission.generation.get(),
                "runtime execution admitted after linearizable consensus catch-up"
            );
            return Some(consensus.current_runtime_state().await);
        }
    }
}

/// This node's turn to install or activate the committed runtime state. One section runs at a
/// time, in the order the turns were taken.
pub(in crate::application) struct InstallationTurn {
    turn: OwnedMutexGuard<()>,
}

impl InstallationTurn {
    /// Runs `section` to its end in a task that holds this turn, and returns what it returned.
    ///
    /// The section is the installation or activation this turn began. A caller that goes away only
    /// stops waiting: the section still ends, and both the next turn and
    /// [`RuntimeAdmission::finish_installations`] wait for it. `None` means the section's task
    /// ended without an outcome, which only the async runtime's own shutdown does. A section's panic
    /// re-raises in the caller that waits for it, as a section run inline would, where no panic
    /// endpoint ended the process first.
    pub(in crate::application) async fn run<Section>(
        self,
        section: Section,
    ) -> Option<Section::Output>
    where
        Section: Future + Send + 'static,
        Section::Output: Send + 'static,
    {
        let Self { turn } = self;
        let task = nervix_primitives::task::spawn(async move {
            let outcome = section.await;
            drop(turn);
            outcome
        });
        // A cancelled section has no outcome; a panic in it re-raises in this join.
        task.await.ok()
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "runtime_admission_shuttle_tests.rs"]
mod shuttle_tests;

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use meticulous::OptionExt as _;
    use nervix_models::{
        ClusterSchedule, CreateRelay, Model, NodeSchedule, RelayParametrization, ScheduledDomain,
        SchemaFingerprint,
    };
    use nonzero_ext::nonzero;

    use super::*;
    use crate::runtime::hostname_fixtures::{
        Node, Reader, SHOP, claimed, claimed_answers, given, given_answers, graph, hostnames,
        running_domains,
    };

    /// The admitted state of `revision`: one domain whose one relay is named after the revision,
    /// so a view's Models say which revision built them.
    pub(super) fn admitted_state(revision: u64) -> nervix_consensus::ConsensusRuntimeState {
        admitted_state_of(revision, &["orders"])
    }

    /// The admitted state of `revision` in which each of `domains` holds the Models of
    /// [`admitted_state`]'s domain.
    fn admitted_state_of(
        revision: u64,
        domains: &[&str],
    ) -> nervix_consensus::ConsensusRuntimeState {
        let mut scheduled = Vec::with_capacity(domains.len());
        for domain in domains {
            let domain = nervix_models::DomainName::parse(domain)
                .assured("the model domain names are valid literals");
            scheduled.push(nervix_models::ScheduledDomain::new(
                domain,
                revision_nodes(revision),
                Vec::new(),
            ));
        }
        nervix_consensus::ConsensusRuntimeState {
            parameters: None,
            revision,
            schedule: nervix_models::ClusterSchedule::from_iter(scheduled),
            checkpoint_lineages: BTreeMap::new(),
            domains: std::collections::BTreeMap::new(),
            domain_clock_authorities: std::collections::BTreeMap::new(),
            mqtt_session_retirements: std::collections::BTreeMap::new(),
            recorded_moves: nervix_models::RecordedMoves::default(),
        }
    }

    /// The admitted state of `revision` in which the domain `billing` holds one relay whose schema
    /// `missing` does not exist, so its Models do not build, beside the domain of
    /// [`admitted_state`].
    fn state_that_does_not_build(
        revision: u64,
        missing: &str,
    ) -> nervix_consensus::ConsensusRuntimeState {
        let relay = NodeSchedule::new(
            Model::Relay(CreateRelay {
                labels: Default::default(),
                memory_request: None,
                name: nervix_models::RelayName::parse("invoices")
                    .assured("the fixture relay name is valid"),
                schema: nervix_models::SchemaName::parse(missing)
                    .assured("the fixture schema name is valid"),
                buffer: nonzero!(2usize),
                parametrization: RelayParametrization::unparametrized(),
                materialized_state: None,
            }),
            SchemaFingerprint::from_digest([1; 32]),
        );
        let billing = ScheduledDomain::new(
            DomainName::parse("billing").assured("the fixture domain name is valid"),
            vec![relay],
            Vec::new(),
        );
        let orders = ScheduledDomain::new(
            DomainName::parse("orders").assured("the fixture domain name is valid"),
            revision_nodes(revision),
            Vec::new(),
        );
        let mut state = admitted_state(revision);
        state.schedule = ClusterSchedule::from_iter([billing, orders]);
        state
    }

    /// Installs a state that does not build. The failed installation names the domain and the
    /// revision.
    async fn refuse(admission: &RuntimeAdmission, revision: u64, missing: &str) {
        let outcome = admission
            .install_registry_view(&state_that_does_not_build(revision, missing), &parameters())
            .await;
        let report = match outcome {
            Ok(publication) => {
                panic!("a revision whose relay names no schema was built: {publication:?}")
            }
            Err(report) => report,
        };
        let RegistryError::CommittedDomain {
            domain,
            revision: refused,
        } = report.current_context()
        else {
            panic!("the failed installation names no committed domain: {report:#}");
        };
        assert_eq!((domain.as_str(), *refused), ("billing", revision));
    }

    /// The scheduled Models of one domain at `revision`: a schema and one relay named after the
    /// revision.
    fn revision_nodes(revision: u64) -> impl Iterator<Item = nervix_models::NodeSchedule> {
        let schema = nervix_models::Model::Schema(nervix_models::CreateSchema {
            labels: Default::default(),
            name: nervix_models::SchemaName::parse("event")
                .assured("the model schema name is a valid literal"),
            fields: vec![nervix_models::SchemaField {
                name: nervix_models::FieldName::parse("value")
                    .assured("the model field name is a valid literal"),
                ty: nervix_models::ParseAsType::U32,
                optional: false,
                sensitive: false,
            }],
        });
        let relay = nervix_models::Model::Relay(nervix_models::CreateRelay {
            labels: Default::default(),
            memory_request: None,
            name: nervix_models::RelayName::parse(&format!("revision_{revision}"))
                .assured("the model relay name is a valid literal"),
            schema: nervix_models::SchemaName::parse("event")
                .assured("the model schema name is a valid literal"),
            buffer: nonzero_ext::nonzero!(2usize),
            parametrization: nervix_models::RelayParametrization::unparametrized(),
            materialized_state: None,
        });
        [schema, relay].into_iter().map(|model| {
            nervix_models::NodeSchedule::new(
                model,
                nervix_models::SchemaFingerprint::from_digest([1; 32]),
            )
        })
    }

    /// The revision a view's Models name, which must be the revision the view says it describes.
    pub(super) fn revision_its_models_name(view: &crate::registry::RegistryView) -> u64 {
        let domain = nervix_models::DomainName::parse("orders")
            .assured("the model domain name is a valid literal");
        let models = view.domain_models(&domain);
        let mut named = None;
        for model in models.models() {
            if let nervix_models::Model::Relay(relay) = model {
                let Some(revision) = relay.name.as_str().strip_prefix("revision_") else {
                    continue;
                };
                named = Some(
                    revision
                        .parse::<u64>()
                        .assured("every model relay name ends in its revision"),
                );
            }
        }
        named.assured("every view of the model holds the relay of its revision")
    }

    /// An admission for the node the tests install views on.
    fn admission() -> RuntimeAdmission {
        RuntimeAdmission::new(
            nervix_models::ClusterNodeIdentity::new(
                ClusterNodeName::parse("node-1").assured("the fixture node name is valid"),
                nervix_models::ClusterNodeIncarnation::new(1),
            ),
            Duration::from_millis(500),
            Arc::new(Registry::new()),
            crate::ConfiguredFaultInjection::default(),
        )
    }

    /// The committed parameters every installation of these tests carries.
    fn parameters() -> ClusterParameterRecord {
        ClusterParameterRecord {
            revision: std::num::NonZeroU64::MIN,
            values: nervix_models::ClusterParameterValues::default(),
        }
    }

    /// An installation of an older or of the same revision leaves the newer view published, and
    /// says which view stays.
    #[nervix_primitives::test]
    async fn an_installation_of_an_older_or_the_same_revision_keeps_the_newer_view() {
        let admission = admission();
        let published = admission
            .install_registry_view(&admitted_state(2), &parameters())
            .await
            .assured("the fixture state builds");
        assert_eq!(published, ViewPublication::Published);
        for revision in [1, 2] {
            let outcome = admission
                .install_registry_view(&admitted_state(revision), &parameters())
                .await
                .assured("the fixture state builds");
            let ViewPublication::Superseded { published } = outcome else {
                panic!("revision {revision} replaced the view of revision 2: {outcome:?}");
            };
            assert_eq!(published.runtime(), 2);
        }
        let view = admission
            .registry_view()
            .assured("the first installation published a view");
        assert_eq!(view.revision().runtime(), 2);
        assert_eq!(revision_its_models_name(&view), 2);
    }

    /// A node that starts with a revision that does not build has loaded no graph, not even the
    /// healthy domain's. It names the domain and the reason until a later revision builds.
    #[nervix_primitives::test]
    async fn a_revision_that_does_not_build_is_named_until_a_later_one_builds() {
        let admission = admission();
        assert_eq!(
            admission.graphs(),
            NodeGraphs {
                loaded_revision: None,
                refused: None,
            }
        );
        refuse(&admission, 4, "absent").await;
        assert!(!admission.has_loaded_graphs());
        let graphs = admission.graphs();
        assert_eq!(graphs.loaded_revision, None);
        let refused = graphs.refused.assured("the installation refused a domain");
        assert_eq!((refused.domain.as_str(), refused.revision), ("billing", 4));
        assert!(
            refused.reason.contains("absent"),
            "the reason does not name the missing schema: {}",
            refused.reason
        );
        admission
            .install_registry_view(&admitted_state(5), &parameters())
            .await
            .assured("the fixture state builds");
        assert!(admission.has_loaded_graphs());
        assert_eq!(
            admission.graphs(),
            NodeGraphs {
                loaded_revision: Some(5),
                refused: None,
            }
        );
    }

    /// A node that runs graphs keeps them beside the newer revision it could not build, and an
    /// older revision that ends later replaces neither.
    #[nervix_primitives::test]
    async fn a_node_keeps_its_graphs_beside_the_newest_revision_it_could_not_build() {
        let admission = admission();
        admission
            .install_registry_view(&admitted_state(2), &parameters())
            .await
            .assured("the fixture state builds");
        refuse(&admission, 6, "newer").await;
        refuse(&admission, 5, "older").await;
        assert!(admission.has_loaded_graphs());
        let graphs = admission.graphs();
        assert_eq!(graphs.loaded_revision, Some(2));
        let refused = graphs.refused.assured("the newest revision did not build");
        assert_eq!(refused.revision, 6);
        assert!(
            refused.reason.contains("newer"),
            "the older revision's reason replaced the newer one's: {}",
            refused.reason
        );
    }

    /// The log states a cause once, whether the same revision is tried again or a later one keeps
    /// it, and states it again when it changes or comes back.
    #[nervix_primitives::test]
    async fn a_cause_is_logged_once_and_again_when_it_changes() {
        const REFUSED: &str = "cannot load the committed graphs; this node runs none, is not \
                               ready and tries again when the next change commits";
        const KEPT: &str = "cannot load the committed graphs; this node keeps the ones it runs \
                            and tries again when the next change commits";
        let admission = admission();
        let mut logs = crate::runtime::report_observer::ReportLogObserver::new();
        logs.observe(async {
            refuse(&admission, 4, "absent").await;
            refuse(&admission, 4, "absent").await;
            refuse(&admission, 5, "absent").await;
        })
        .await;
        let first = logs.drain(REFUSED);
        assert_eq!(first.len(), 1, "one cause was logged as {first:?}");
        assert!(
            first[0].fields["error"].contains("absent"),
            "the log does not name the missing schema: {first:?}"
        );
        logs.observe(async {
            refuse(&admission, 6, "missing").await;
        })
        .await;
        assert_eq!(logs.drain(REFUSED).len(), 1, "a new cause was not logged");
        logs.observe(async {
            admission
                .install_registry_view(&admitted_state(7), &parameters())
                .await
                .assured("the fixture state builds");
            refuse(&admission, 8, "missing").await;
            refuse(&admission, 9, "missing").await;
        })
        .await;
        assert_eq!(
            logs.drain(KEPT).len(),
            1,
            "a cause that came back was not logged once"
        );
    }

    /// A reader that waits for the node's first view reads the view published next.
    #[nervix_primitives::test]
    async fn a_reader_waiting_for_the_first_view_reads_the_one_published_next() {
        use std::future::Future as _;

        let admission = admission();
        let mut reader = std::pin::pin!(admission.admitted_registry_view());
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        // Its first poll subscribes to the publications and finds no view, so it waits for one.
        assert!(
            reader.as_mut().poll(&mut context).is_pending(),
            "a reader read a view before any was published"
        );
        admission
            .install_registry_view(&admitted_state(3), &parameters())
            .await
            .assured("the fixture state builds");
        let view = reader.await;
        assert_eq!(revision_its_models_name(&view), 3);
    }

    /// A subscriber learns of every view this node publishes, with its revision, and of nothing
    /// from an installation that a newer view superseded.
    #[nervix_primitives::test]
    async fn a_subscriber_learns_of_each_published_view_and_of_no_superseded_one() {
        let admission = admission();
        let mut views = admission.subscribe_registry_views();
        assert_eq!(*views.borrow_and_update(), None);
        admission
            .install_registry_view(&admitted_state(2), &parameters())
            .await
            .assured("the fixture state builds");
        assert!(
            views
                .has_changed()
                .assured("the admission keeps its sender")
        );
        let published = (*views.borrow_and_update()).assured("the installation published a view");
        assert_eq!(published.runtime(), 2);
        admission
            .install_registry_view(&admitted_state(1), &parameters())
            .await
            .assured("the fixture state builds");
        assert!(
            !views
                .has_changed()
                .assured("the admission keeps its sender"),
            "an installation that a newer view superseded announced a publication"
        );
    }

    /// A build held after one of its revision's two domains publishes no view until it goes on,
    /// so a node that ends there leaves no view of half a revision, and once it goes on it
    /// publishes both domains together.
    #[cfg(feature = "testing")]
    #[nervix_primitives::test]
    async fn a_build_held_between_two_domains_publishes_no_view_until_it_goes_on() {
        let node = ClusterNodeName::parse("node-1").assured("the fixture node name is valid");
        let faults = crate::ConfiguredFaultInjection::default();
        let admission = RuntimeAdmission::new(
            nervix_models::ClusterNodeIdentity::new(
                node.clone(),
                nervix_models::ClusterNodeIncarnation::new(1),
            ),
            Duration::from_millis(500),
            Arc::new(Registry::new()),
            faults.clone(),
        );
        faults.pause_registry_view_build_on(node.clone());
        let state = admitted_state_of(3, &["billing", "orders"]);
        let parameters = parameters();
        let mut installation = std::pin::pin!(admission.install_registry_view(&state, &parameters));
        nervix_primitives::select! {
            outcome = &mut installation => {
                panic!("the held build ended before the test let it go on: {outcome:?}");
            }
            () = faults.wait_for_registry_view_build_pause(&node) => {}
        }
        assert!(
            admission.registry_view().is_none(),
            "a build held between two domains published a view"
        );
        faults.release_registry_view_build_pause(&node);
        let outcome = installation.await.assured("the fixture state builds");
        assert_eq!(outcome, ViewPublication::Published);
        let view = admission
            .registry_view()
            .assured("the build published its view once it went on");
        assert_eq!(view.revision().runtime(), 3);
        assert_eq!(view.domain_count(), 2);
        assert_eq!(revision_its_models_name(&view), 3);
    }

    /// The committed state of `revision`, which runs every domain of `graphs`.
    fn running_state(revision: u64, graphs: &[ScheduledDomain]) -> ConsensusRuntimeState {
        ConsensusRuntimeState {
            parameters: None,
            revision,
            schedule: ClusterSchedule::from_iter(graphs.iter().cloned()),
            checkpoint_lineages: BTreeMap::new(),
            domains: running_domains(graphs),
            domain_clock_authorities: BTreeMap::new(),
            mqtt_session_retirements: BTreeMap::new(),
            recorded_moves: nervix_models::RecordedMoves::default(),
        }
    }

    /// A revision that gives a hostname to another domain is complete only once the hostname passed
    /// on. Every application until then leaves the hostname with its previous owner and something
    /// to apply after the switch.
    #[nervix_primitives::test]
    async fn a_revision_that_passes_a_hostname_on_is_applied_again_after_the_switch() {
        let admission = admission();
        let node = Node::start().await;
        let apply = async |state: &ConsensusRuntimeState| {
            admission
                .apply_planned_cluster_state(&node.runtime, &node.name, state)
                .await
                .assured("nothing in the revision can fail on this node");
            node.runtime.held_hostnames()
        };
        let switch = async |revision| {
            admission
                .switch_held_hostnames(&node.runtime, revision)
                .await
                .assured("the endpoint ingestors of the next owner start")
        };
        let applied_revision = async || admission.applied_schedule.lock().await.revision;

        let before = running_state(1, &[graph("orders", &given(SHOP)), graph("billing", &[])]);
        assert_eq!(apply(&before).await, hostnames(&[]));
        assert_eq!(applied_revision().await, Some(1));
        node.runtime
            .start_running_domain_ingestors()
            .await
            .assured("the endpoint ingestors of the first revision start");

        let after = running_state(
            2,
            &[
                graph("orders", &[]),
                graph("billing", &claimed(SHOP, Reader::Here)),
            ],
        );
        for _ in 0..2 {
            assert_eq!(apply(&after).await, hostnames(&[SHOP]));
            assert_eq!(applied_revision().await, Some(1));
        }
        assert_eq!(node.answers(SHOP), given_answers("orders"));

        assert_eq!(
            switch(2).await,
            HostnameSwitch::Switched(hostnames(&[SHOP]))
        );
        assert_eq!(node.answers(SHOP), claimed_answers("billing"));
        assert_eq!(applied_revision().await, Some(1));

        assert_eq!(apply(&after).await, hostnames(&[]));
        assert_eq!(applied_revision().await, Some(2));
        assert_eq!(switch(2).await, HostnameSwitch::Settled);
        assert_eq!(apply(&after).await, hostnames(&[]));
        assert_eq!(node.answers(SHOP), claimed_answers("billing"));
        node.runtime.shutdown().await;
    }

    #[nervix_primitives::test]
    async fn stale_state_keeps_the_last_applied_schedule_as_the_next_predecessor() {
        let admission = RuntimeAdmission::new(
            nervix_models::ClusterNodeIdentity::new(
                ClusterNodeName::parse("node-1").expect("fixture node"),
                nervix_models::ClusterNodeIncarnation::new(1),
            ),
            nervix_models::NodeOperationalCapabilities::default()
                .control_plane
                .runtime_state_retry_interval(),
            Arc::new(Registry::new()),
            crate::ConfiguredFaultInjection::default(),
        );
        let runtime = Runtime::new();
        let local = ClusterNodeName::parse("node-1").assured("the fixture node name is valid");
        let current = ConsensusRuntimeState {
            parameters: None,
            revision: 2,
            schedule: ClusterSchedule::default(),
            checkpoint_lineages: BTreeMap::new(),
            domains: BTreeMap::new(),
            domain_clock_authorities: BTreeMap::new(),
            mqtt_session_retirements: BTreeMap::new(),
            recorded_moves: nervix_models::RecordedMoves::default(),
        };
        admission
            .apply_planned_cluster_state(&runtime, &local, &current)
            .await
            .assured("the empty current revision applies");

        let stale = ConsensusRuntimeState {
            parameters: None,
            revision: 1,
            checkpoint_lineages: BTreeMap::new(),
            schedule: ClusterSchedule::from_iter([ScheduledDomain::new(
                nervix_models::DomainName::parse("testing")
                    .assured("the fixture domain name is valid"),
                vec![NodeSchedule::new(
                    Model::Relay(CreateRelay {
                        labels: Default::default(),
                        memory_request: None,
                        name: nervix_models::RelayName::parse("events")
                            .assured("the fixture relay name is valid"),
                        schema: nervix_models::SchemaName::parse("missing_schema")
                            .assured("the fixture schema name is valid"),
                        buffer: nonzero!(2usize),
                        parametrization: RelayParametrization::unparametrized(),
                        materialized_state: None,
                    }),
                    SchemaFingerprint::from_digest([1; 32]),
                )],
                Vec::new(),
            )]),
            domains: BTreeMap::new(),
            domain_clock_authorities: BTreeMap::new(),
            mqtt_session_retirements: BTreeMap::new(),
            recorded_moves: nervix_models::RecordedMoves::default(),
        };
        admission
            .apply_planned_cluster_state(&runtime, &local, &stale)
            .await
            .assured("a stale state does not plan or replace its predecessor");
        let applied = admission.applied_schedule.lock().await;
        assert_eq!(applied.revision, Some(2));
    }

    /// A section runs in a task of its own, where the runtime would contain a panic. Where no panic
    /// endpoint ends the process first, the caller that waits for it panics with the section's own
    /// payload, as it did when the section ran inline, and the section gives the turn back as it
    /// unwinds, so the next one can begin. The catch below is the test's own.
    #[nervix_primitives::test]
    async fn a_section_that_panics_panics_its_caller_and_gives_the_turn_back() {
        let admission = RuntimeAdmission::new(
            nervix_models::ClusterNodeIdentity::new(
                ClusterNodeName::parse("node-1").assured("the fixture node name is valid"),
                nervix_models::ClusterNodeIncarnation::new(1),
            ),
            Duration::from_millis(500),
            Arc::new(Registry::new()),
            crate::ConfiguredFaultInjection::default(),
        );
        let shutdown = CancellationToken::new();
        let Some(turn) = admission.begin_installation(&shutdown).await else {
            panic!("the turn is free and the shutdown is not cancelled, so the turn begins");
        };

        let caller = nervix_primitives::task::spawn(turn.run(async {
            std::panic::panic_any("the section's own panic");
        }));
        let rejoined =
            futures_util::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(caller)).await;
        let Err(payload) = rejoined else {
            panic!("the caller returned although the section it waited for panicked");
        };
        assert_eq!(
            payload.downcast_ref::<&str>(),
            Some(&"the section's own panic"),
            "the caller panics with the section's payload"
        );
        assert!(
            admission.installation.try_lock().is_ok(),
            "the section gave the turn back as it unwound"
        );
    }
}
