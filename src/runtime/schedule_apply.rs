//! Application of validated schedules to one node's runtime.
//!
//! Layer: data plane.
//! - **Owns.** Materializing, replacing and removing local tasks named by an execution schedule.
//! - **Depends on.** Typed schedules, runtime lifecycle handles and installed domain capabilities.
//! - **Must not know.** Plexus parsing, registry validation or placement-policy computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "schedule publication installs one typed execution revision and its ownership \
                  bindings"
    )
)]

use error_stack::ResultExt as _;

use super::{
    entity_gate::EntityGateHold,
    entity_swap::{DeferredSwapWork, EntitySwapContext, ProcessorChange},
    entity_swap_restore::{EntitySwapJournal, EntitySwapStep, IngestorSwap, ReboundNodeSwap},
    ingestor_start::RetiringIngestorInput,
    partition_claims::UnitPartitionTransition,
    relay_repartition::InstalledRegistrations,
    state_left_behind::ToldOfStateLeftBehind,
    swap_stops::{ForcedRecoveryRoutes, SwapStops},
    *,
};

/// How a domain's schedule delta reached its running execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum ScheduleDeltaApplication {
    /// The running execution took the delta in place.
    Incremental,
    /// The delta replaces the domain's execution as a whole, which only a domain that is not
    /// running its previous revision in place takes.
    RebuildRequired,
}

/// The domain and ownership facts carried by one committed runtime revision.
pub(crate) struct CommittedRuntimeFacts<'a> {
    pub(crate) domains: &'a BTreeMap<DomainName, DomainState>,
    pub(crate) domain_clock_authorities: &'a BTreeMap<DomainName, DomainClockAuthority>,
    pub(crate) mqtt_session_retirements:
        &'a BTreeMap<DomainName, nervix_models::OwedSessionRetirements>,
    pub(crate) checkpoint_lineages: &'a BTreeMap<DomainNodeUnitRef, CheckpointLineage>,
    /// The planned moves the state records, which a unit a move switched here follows.
    pub(crate) recorded_moves: &'a RecordedMoves,
}

/// What one entity swap replaces on this node, beside the revision it installs.
struct SwapTargets<'a> {
    change: &'a EntitySwapExecution,
    entities: &'a [NodeRef],
    explicitly_replaced: &'a BTreeSet<NodeRef>,
    reassignments: &'a [NodeRef],
    /// The revision the domain's execution ran before the swap.
    installed: Option<&'a ExecutionRevision>,
    local_node_id: Option<&'a ClusterNodeName>,
}

/// What publishing a swapped revision needs once every entity of it has been replaced.
struct SwapPublication {
    processor_plans: HashMap<NodeUnitRef, StdArc<PublishedProcessorPlan>>,
    error_arms: Arc<BoundErrorArms>,
    materialized_routing_changed: bool,
}

/// What the turn of every domain in one pass over a schedule shares.
#[derive(Clone, Copy)]
struct SchedulePass<'a> {
    local_node_id: &'a ClusterNodeName,
    /// Whether the pass starts the ingestors itself, before the cluster prepared the schedule.
    start_ingestors: bool,
    /// The committed runtime revision, when one committed the schedule.
    revision: Option<u64>,
}

/// What a domain's execution runs under, beside its revision.
#[derive(PartialEq, Eq)]
pub(in crate::runtime) struct StandingExecution {
    /// Whether the node keeps the domain stopped.
    pub(in crate::runtime) passive_only: bool,
    start_version: u64,
}

impl StandingExecution {
    pub(in crate::runtime) fn of(execution: &DomainExecution) -> Self {
        Self {
            passive_only: execution.passive_only,
            start_version: execution.start_version,
        }
    }

    /// What the committed `state` of a domain has its execution run under.
    pub(in crate::runtime) fn committed(state: &RuntimeDomainState) -> Self {
        Self {
            passive_only: matches!(state.status, nervix_models::DomainStatus::Stopped),
            start_version: state.start_version,
        }
    }
}

impl Runtime {
    /// Applies `schedule` the way the control plane applies a committed one, planning each domain's
    /// change against the schedule its execution runs, and starting ingestors directly. A hostname
    /// that passes to another domain switches at once, since its next owners start here.
    #[cfg(test)]
    pub(in crate::runtime) async fn apply_cluster_schedule(
        &self,
        local_node_id: &ClusterNodeName,
        schedule: &ClusterSchedule,
    ) -> error_stack::Result<(), RuntimeError> {
        let mut installed = self.inner.test_installed_schedule.lock().await;
        let _application = self.inner.schedule_application.lock().await;
        let domains = self.test_committed_domains();
        loop {
            let revision_plan = installed
                .plan(
                    local_node_id,
                    crate::registry::CommittedRevision {
                        runtime_revision: None,
                        schedule,
                        domains: &domains,
                    },
                    &self.served_hostnames(),
                )
                .change_context(RuntimeError::PlanScheduleRevision)?;
            let application = Box::pin(self.apply_cluster_schedule_locked(
                local_node_id,
                &revision_plan,
                true,
                None,
            ))
            .await;
            installed.record_attempt(&revision_plan, schedule, &self.installed_revision_digests());
            application?;
            if self.inner.endpoint_intake_routes.switch().is_empty() {
                return Ok(());
            }
        }
    }

    /// The state of each domain of this runtime, as the cluster state that installed it committed
    /// it.
    #[cfg(test)]
    fn test_committed_domains(&self) -> BTreeMap<DomainName, DomainState> {
        let mut domains = BTreeMap::new();
        for domain in self.inner.domains.iter() {
            domains.insert(domain.key().clone(), domain.committed_state(domain.key()));
        }
        domains
    }

    /// Applies one committed cluster state that records no move, the way the control plane does,
    /// planning each domain's change against the schedule its execution runs.
    #[cfg(test)]
    pub(in crate::runtime) async fn apply_cluster_state(
        &self,
        local_node_id: &ClusterNodeName,
        revision: u64,
        domains: &BTreeMap<DomainName, DomainState>,
        domain_clock_authorities: &BTreeMap<DomainName, DomainClockAuthority>,
        schedule: &ClusterSchedule,
    ) -> error_stack::Result<(), RuntimeError> {
        self.apply_cluster_state_recording(
            local_node_id,
            revision,
            domains,
            domain_clock_authorities,
            schedule,
            &RecordedMoves::default(),
        )
        .await
    }

    /// Applies one committed cluster state whose records hold `recorded_moves`, the way the
    /// control plane does, planning each domain's change against the schedule its execution runs.
    #[cfg(test)]
    pub(in crate::runtime) async fn apply_cluster_state_recording(
        &self,
        local_node_id: &ClusterNodeName,
        revision: u64,
        domains: &BTreeMap<DomainName, DomainState>,
        domain_clock_authorities: &BTreeMap<DomainName, DomainClockAuthority>,
        schedule: &ClusterSchedule,
        recorded_moves: &RecordedMoves,
    ) -> error_stack::Result<(), RuntimeError> {
        let mut installed = self.inner.test_installed_schedule.lock().await;
        let revision_plan = installed
            .plan(
                local_node_id,
                crate::registry::CommittedRevision {
                    runtime_revision: Some(revision),
                    schedule,
                    domains,
                },
                &self.served_hostnames(),
            )
            .change_context(RuntimeError::PlanScheduleRevision)?;
        let mqtt_session_retirements = BTreeMap::new();
        let checkpoint_lineages = BTreeMap::new();
        let application = self
            .apply_planned_cluster_state(
                local_node_id,
                revision,
                CommittedRuntimeFacts {
                    domains,
                    domain_clock_authorities,
                    mqtt_session_retirements: &mqtt_session_retirements,
                    checkpoint_lineages: &checkpoint_lineages,
                    recorded_moves,
                },
                &revision_plan,
            )
            .await;
        installed.record_attempt(&revision_plan, schedule, &self.installed_revision_digests());
        application
    }

    /// The source digest of the revision each domain execution on this node runs, which the
    /// control plane plans that domain's next change against.
    pub(crate) fn installed_revision_digests(&self) -> BTreeMap<DomainName, [u8; 32]> {
        let mut digests = BTreeMap::new();
        for execution in self.inner.executions.iter() {
            digests.insert(execution.key().clone(), execution.revision.source_digest);
        }
        digests
    }

    /// Takes one pass of `revision`, whose changes `revision_plan` holds. A revision that hands
    /// hostnames to other domains takes another pass once the node switched them, which the caller
    /// plans anew.
    pub(crate) async fn apply_planned_cluster_state(
        &self,
        local_node_id: &ClusterNodeName,
        revision: u64,
        facts: CommittedRuntimeFacts<'_>,
        revision_plan: &PlannedClusterRevision,
    ) -> error_stack::Result<(), RuntimeError> {
        let mut installation = self.inner.schedule_application.lock().await;
        let Some(pass) = installation.begin(revision) else {
            return Ok(());
        };

        self.install_checkpoint_lineages_for_domains(
            facts.checkpoint_lineages,
            revision_plan,
            Some(facts.domains),
            local_node_id,
        );

        Box::pin(self.capture_stop_teardowns(facts.domains)).await;
        self.sync_committed_domains(revision, facts.domains, facts.domain_clock_authorities);
        // An MQTT instance this application starts reads what it owes its broker session from
        // the same committed state.
        self.sync_mqtt_session_retirements(facts.mqtt_session_retirements);
        // A unit a recorded move switched here takes the move's copy, so the moves this state
        // records are published before the schedule is applied.
        self.inner
            .recorded_moves
            .store(StdArc::new(facts.recorded_moves.clone()));
        let applied = Box::pin(self.apply_cluster_schedule_locked(
            local_node_id,
            revision_plan,
            false,
            Some(revision),
        ))
        .await;
        if let Err(error) = applied {
            // The pass ends unfinished here, so the revision is applied again rather than being
            // suppressed as one this node already holds.
            self.record_failed_runtime_application(revision);
            return Err(error);
        }
        // What a move left on this node goes once its record no longer holds the move: a copy its
        // switch to this node used was activated above.
        let discarded = match self.discard_unrecorded_handoff_preparations(facts.recorded_moves) {
            Ok(discarded) => discarded,
            Err(error) => {
                // What the pass installed runs, so it ends unfinished like a failed application.
                self.record_failed_runtime_application(revision);
                return Err(error.change_context(RuntimeError::DiscardEndedMoves { revision }));
            }
        };
        if discarded > 0 {
            debug!(
                %local_node_id,
                revision,
                discarded,
                "discarded the copies of moves that are no longer recorded"
            );
        }
        #[cfg(feature = "testing")]
        self.inner.fault_injection.record_recorded_move_application(
            local_node_id,
            u64::try_from(discarded).assured("a node prepares far fewer than u64::MAX copies"),
        );
        if revision_plan.transfers.hostnames.is_empty() {
            pass.complete();
        } else {
            pass.prepare();
        }
        self.record_applied_runtime_revision(revision, revision_plan.transfers.givers.keys());
        Ok(())
    }

    /// Applies `revision_plan`, the committed runtime `revision` when one committed it, to every
    /// domain this node runs.
    pub(super) async fn apply_cluster_schedule_locked(
        &self,
        local_node_id: &ClusterNodeName,
        revision_plan: &PlannedClusterRevision,
        start_ingestors: bool,
        revision: Option<u64>,
    ) -> error_stack::Result<(), RuntimeError> {
        let pass = SchedulePass {
            local_node_id,
            start_ingestors,
            revision,
        };
        if let Err(error) = self.apply_domain_changes(pass, revision_plan).await {
            // The domains the pass brought to the revision answer as it says, since the one that
            // failed can go on failing for long.
            self.publish_unfinished_routes(revision_plan, self.domains_behind(revision_plan));
            return Err(error);
        }
        self.retain_assigned_wasm_modules(local_node_id, revision_plan);
        self.inner.memory_accounts.end_unused();
        // Every domain now runs its part of the revision. Their routes become current here in one
        // step, so a request finds the routes the previous revision left or the ones this revision
        // gives, never some of each.
        self.publish_installed_routes(&revision_plan.transfers);

        Ok(())
    }

    /// Lets the units run on of every domain that `revision_plan` changes nothing about but its
    /// pause. They rested for a change of their own domain, and nothing of another domain's change
    /// concerns them, which can take long or fail at every attempt. A domain that the pass still
    /// changes waits for its turn: the units that run on are the ones its change leaves.
    fn let_resumed_units_run_on(
        &self,
        pass: SchedulePass<'_>,
        revision_plan: &PlannedClusterRevision,
    ) {
        for (domain, change) in &revision_plan.domains {
            if !self.runs_domain_change(domain, change) {
                continue;
            }
            let Some(state) = self.inner.domains.get(domain) else {
                continue;
            };
            let status = state.status.clone();
            let stopping_began_at = state.stopping_began_at;
            drop(state);
            match status {
                nervix_models::DomainStatus::Running => {
                    self.let_units_run_on(domain, pass.revision);
                }
                nervix_models::DomainStatus::Stopping => {
                    self.let_unrested_stopping_units_run_on(domain, stopping_began_at);
                }
                nervix_models::DomainStatus::Paused | nervix_models::DomainStatus::Stopped => {}
            }
        }
    }

    /// Installs the next service of every partition that `revision_plan` moves, and then brings one
    /// domain after another to the plan, up to the first that fails.
    async fn apply_domain_changes(
        &self,
        pass: SchedulePass<'_>,
        revision_plan: &PlannedClusterRevision,
    ) -> error_stack::Result<(), RuntimeError> {
        self.let_resumed_units_run_on(pass, revision_plan);
        // Input waits for the partitions the plan moves, and whatever else the plan changes, in
        // whichever domain, can wait for that input or fail. So their next services come first.
        let mut partition_failures =
            Box::pin(self.install_partitions_moved_by(revision_plan, pass.local_node_id)).await;
        let mut standing = BTreeMap::new();
        for execution in self.inner.executions.iter() {
            standing.insert(execution.key().clone(), StandingExecution::of(&execution));
        }
        // A rebuild that failed can have removed a domain's execution and left the rest of the
        // domain, such as the requests its ingestors kept, for the attempt that follows it. None
        // follows once the domain is no longer scheduled.
        let mut present = BTreeSet::from_iter(standing.keys().cloned());
        for half_built in self.inner.domain_instantiation_errors.iter() {
            present.insert(half_built.key().clone());
        }
        // Delta application and full rebuild each own substantial state. Poll them indirectly so
        // applying a cluster revision does not embed both state machines in this coordinator.
        for domain in &present {
            nervix_primitives::task::consume_budget().await;
            if !revision_plan.domains.contains_key(domain) {
                Box::pin(self.rebuild_domain_in_pass(pass, domain, None)).await?;
            }
        }
        for (domain, change) in &revision_plan.domains {
            nervix_primitives::task::consume_budget().await;
            Box::pin(self.apply_domain_change(
                pass,
                change,
                standing.get(domain),
                partition_failures.remove(domain),
            ))
            .await?;
        }
        Ok(())
    }

    /// The domains whose executions on this node do not run what `revision_plan` gives them, because
    /// the pass that failed did not bring them to it.
    fn domains_behind(&self, revision_plan: &PlannedClusterRevision) -> BTreeSet<DomainName> {
        let mut behind = BTreeSet::new();
        for execution in self.inner.executions.iter() {
            if !revision_plan.domains.contains_key(execution.key()) {
                behind.insert(execution.key().clone());
            }
        }
        for (domain, change) in &revision_plan.domains {
            if !self.runs_domain_change(domain, change) {
                behind.insert(domain.clone());
            }
        }
        behind
    }

    /// Whether this node runs `domain` at the revision of `change`, under the domain's committed
    /// state.
    fn runs_domain_change(&self, domain: &DomainName, change: &PlannedDomainChange) -> bool {
        let Some(execution) = self.inner.executions.get(domain) else {
            return false;
        };
        let source_digest = execution.revision.source_digest;
        let standing = StandingExecution::of(&execution);
        drop(execution);
        let Some(state) = self.inner.domains.get(domain) else {
            return false;
        };
        source_digest == change.revision.source_digest
            && standing == StandingExecution::committed(&state)
    }

    /// One domain's turn in `pass`: brings its execution to the revision of `change`. `standing` is
    /// the execution the domain had when the pass began. `partition_failure` says why the pass could
    /// not install a partition that the change moves. The turn fails with it.
    async fn apply_domain_change(
        &self,
        pass: SchedulePass<'_>,
        change: &PlannedDomainChange,
        standing: Option<&StandingExecution>,
        partition_failure: Option<Report<RuntimeError>>,
    ) -> error_stack::Result<(), RuntimeError> {
        let revision = &change.revision;
        let domain = &revision.domain;
        // The control plane plans each domain's change against the schedule its execution
        // runs, and schedule application installs every execution, so the predecessor
        // matches. An execution found running another revision would have been installed
        // outside it: if it already runs the desired schedule it takes no change, and any other
        // one is rebuilt rather than given a delta planned for another predecessor.
        let (already_applied, predecessor_matches) = match self.inner.executions.get(domain) {
            Some(execution) => (
                execution.revision.source_digest == revision.source_digest,
                Some(execution.revision.source_digest) == change.predecessor_digest,
            ),
            None => (false, false),
        };
        let predecessor_matches = predecessor_matches || already_applied;
        let delta = if already_applied {
            &ExecutionDelta::Unchanged
        } else {
            &change.delta
        };
        let Some(domain_state) = self.inner.domains.get(domain) else {
            return Ok(());
        };
        let domain_status = domain_state.status.clone();
        let stopping_began_at = domain_state.stopping_began_at;
        let desired = StandingExecution::committed(&domain_state);
        drop(domain_state);

        if let nervix_models::DomainStatus::Paused = domain_status {
            self.engage_domain_ingestor_quiesce(domain);
        }
        // A stopping domain's intake ends on every node at once, whatever each ingestor's
        // `ON QUIESCE` declares; its graph runs on while the work in motion finishes.
        if let nervix_models::DomainStatus::Stopping = domain_status {
            self.engage_domain_stop_intake(domain);
        }
        // A domain takes nothing of its change while it lacks a service the change moves.
        if let Some(failure) = partition_failure {
            return Err(failure);
        }
        // The entities the change drops are destroyed before the rest of it runs on this node,
        // whatever that does, and nothing waits for what they hold.
        if !already_applied {
            Box::pin(self.destroy_dropped_entities(domain, revision, pass.revision)).await?;
        }
        // An execution takes the change in place only where it runs the change's predecessor under
        // the same start.
        let in_place = predecessor_matches && standing == Some(&desired);
        if !matches!(delta, ExecutionDelta::Unchanged) || !in_place {
            let delta_application = if !desired.passive_only && in_place {
                Box::pin(self.apply_schedule_delta(revision, delta)).await?
            } else {
                ScheduleDeltaApplication::RebuildRequired
            };
            if let ScheduleDeltaApplication::RebuildRequired = delta_application {
                Box::pin(self.rebuild_domain_in_pass(pass, domain, Some(revision.clone()))).await?;
                // A rebuild installs the schedule without the in-place swap's withdrawal step.
                // Resolve its durable confirmation holds before waking any former-owner senders.
                self.resolve_installed_forced_recovery_holds(revision)
                    .change_context_lazy(|| RuntimeError::build_domain_execution(domain))?;
                self.inner
                    .replica_acknowledgement_gates
                    .installed_for_revision(revision);
            }
            self.retire_unassigned_ingestors(domain, pass.local_node_id)
                .await;
        }
        match domain_status {
            nervix_models::DomainStatus::Running => {
                self.let_units_run_on(domain, pass.revision);
            }
            nervix_models::DomainStatus::Stopping => {
                self.let_unrested_stopping_units_run_on(domain, stopping_began_at);
            }
            nervix_models::DomainStatus::Paused | nervix_models::DomainStatus::Stopped => {}
        }

        if !desired.passive_only && !matches!(delta, ExecutionDelta::Unchanged) {
            self.release_unassigned_graph_state(domain, pass.local_node_id);
        }
        // A test build can hold the installation here, where it holds only a part of the
        // revision: the first domain the revision changes is applied, and the next is not.
        #[cfg(feature = "testing")]
        if !already_applied {
            self.inner
                .fault_injection
                .pause_runtime_installation_after_a_domain_if_armed(pass.local_node_id)
                .await;
        }
        if let nervix_models::DomainStatus::Running = domain_status {
            let build = || RuntimeError::build_domain_execution(domain);
            self.purge_stale_runtime_state(domain)
                .change_context(ExecutionBuildError::PurgeStaleState)
                .change_context_lazy(build)?;
            if pass.start_ingestors {
                Box::pin(self.start_missing_domain_ingestors(domain))
                    .await
                    .change_context_lazy(build)?;
            }
            self.release_domain_ingestor_quiesce(domain);
            self.release_domain_stop_intake(domain);
        }
        Ok(())
    }

    /// Replaces the whole execution of `domain` by one of `revision`, or ends it for a schedule that
    /// no longer holds the domain, and records why where that fails.
    async fn rebuild_domain_in_pass(
        &self,
        pass: SchedulePass<'_>,
        domain: &DomainName,
        revision: Option<Arc<ExecutionRevision>>,
    ) -> error_stack::Result<(), RuntimeError> {
        let rebuilt = Box::pin(self.rebuild_domain_from_revision(
            pass.local_node_id,
            domain,
            revision,
            pass.start_ingestors,
        ))
        .await;
        match &rebuilt {
            Ok(()) => {
                self.inner.domain_instantiation_errors.remove(domain);
            }
            Err(error) => {
                self.inner
                    .domain_instantiation_errors
                    .insert(domain.clone(), format!("{error:#}"));
            }
        }
        rebuilt
    }

    /// Applies a changed schedule without tearing the domain down when the delta allows it, and
    /// answers [`ScheduleDeltaApplication::RebuildRequired`] when the delta replaces the domain's
    /// execution as a whole. An entity swap that fails is the delta's failure: the swap leaves the
    /// entities it was replacing running, and nothing wider stands in for it.
    pub(super) async fn apply_schedule_delta(
        &self,
        desired: &Arc<ExecutionRevision>,
        delta: &ExecutionDelta,
    ) -> error_stack::Result<ScheduleDeltaApplication, RuntimeError> {
        match delta {
            ExecutionDelta::Unchanged => Ok(ScheduleDeltaApplication::Incremental),
            ExecutionDelta::Dynamic(updates) => {
                #[cfg(feature = "testing")]
                if self
                    .swap_window_for_relay_capacity_change(desired, updates)
                    .await?
                {
                    return Ok(ScheduleDeltaApplication::Incremental);
                }
                Box::pin(self.apply_dynamic_schedule_update(
                    &desired.domain,
                    desired.clone(),
                    updates,
                ))
                .await?;
                Ok(ScheduleDeltaApplication::Incremental)
            }
            ExecutionDelta::EntitySwap(change) => {
                Box::pin(self.swap_scheduled_nodes(&desired.domain, desired.clone(), change))
                    .await?;
                Ok(ScheduleDeltaApplication::Incremental)
            }
            ExecutionDelta::Rebuild => Ok(ScheduleDeltaApplication::RebuildRequired),
        }
    }

    /// Runs the same local swap and retry as an entity change, for a scenario that needs to
    /// replace a window processor while leaving the identities of its saved windows valid.
    #[cfg(feature = "testing")]
    async fn swap_window_for_relay_capacity_change(
        &self,
        desired: &Arc<ExecutionRevision>,
        updates: &[DynamicExecutionUpdate],
    ) -> error_stack::Result<bool, RuntimeError> {
        let [DynamicExecutionUpdate::RelayCapacity { relay, capacity }] = updates else {
            return Ok(false);
        };
        let Some(dispatcher) = self.inner.remote_dispatcher.load_full() else {
            return Ok(false);
        };
        let node = dispatcher.local_node_id();
        let domain = &desired.domain;
        let faults = &self.inner.fault_injection;
        let Some(window) = faults.window_swap_for_relay_capacity_change(node, domain, relay) else {
            return Ok(false);
        };
        let change = EntitySwapExecution {
            entities: vec![window],
            reassignments: Vec::new(),
            dynamic_updates: vec![DynamicExecutionUpdate::RelayCapacity {
                relay: relay.clone(),
                capacity: *capacity,
            }],
            state_purges: BTreeMap::new(),
            gate_relays: Vec::new(),
            forced_recovery_relays: Vec::new(),
            stop_order: crate::registry::SwapStopOrder::default(),
            state_left_behind: crate::registry::StateLeftBehind::default(),
        };
        Box::pin(self.swap_scheduled_nodes(domain, desired.clone(), &change)).await?;
        faults.complete_window_swap_for_relay_capacity_change(node, domain);
        Ok(true)
    }

    /// The reassigned nodes whose runtime must change on this cluster node: those that started or
    /// stopped executing here. A node that keeps executing here across a reassignment keeps its
    /// task, its buffers, and its branch-local state. Relays are excluded because their ownership
    /// and optional state task are rebound with the placement runtime, and lookups because they
    /// load on every cluster node regardless of assignment.
    pub(super) fn locally_relocated_nodes(
        &self,
        domain: &DomainName,
        desired: &ExecutionRevision,
        reassignments: &[NodeRef],
    ) -> Vec<NodeRef> {
        let dispatcher = self.inner.remote_dispatcher.load();
        let Some(dispatcher) = dispatcher.as_deref() else {
            return Vec::new();
        };
        let local_node_id = dispatcher.local_node_id();
        let Some(execution) = self.inner.executions.get(domain) else {
            return Vec::new();
        };
        reassignments
            .iter()
            .filter(|entity| {
                entity.kind != ModelKind::Relay
                    && entity.kind != ModelKind::Ingestor
                    && entity.kind != ModelKind::Lookup
                    && Self::scheduled_node(&execution.revision, entity).is_some_and(|existing| {
                        Self::scheduled_node(desired, entity).is_some_and(|desired_node| {
                            existing.units_executing_on(local_node_id)
                                != desired_node.units_executing_on(local_node_id)
                        })
                    })
            })
            .cloned()
            .collect()
    }

    pub(super) fn scheduled_node<'a>(
        revision: &'a ExecutionRevision,
        entity: &NodeRef,
    ) -> Option<&'a ExecutionNode> {
        revision.nodes.get(entity)
    }

    pub(super) fn processor_units_to_swap(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        desired: &ExecutionRevision,
        replace_all: bool,
        local: Option<&ClusterNodeName>,
    ) -> Vec<Unit> {
        let execution = self.inner.executions.get(domain);
        let previous = execution
            .as_ref()
            .and_then(|execution| execution.revision.nodes.get(entity));
        let next = desired.nodes.get(entity);
        let mut units = BTreeSet::new();
        if let Some(previous) = previous {
            units.extend(previous.units.keys().copied());
        }
        if let Some(next) = next {
            units.extend(next.units.keys().copied());
        }
        units
            .into_iter()
            .filter(|unit| {
                replace_all
                    || previous.is_some_and(|node| {
                        Self::scheduled_unit_executes_locally(node, *unit, local)
                    }) != next.is_some_and(|node| {
                        Self::scheduled_unit_executes_locally(node, *unit, local)
                    })
            })
            .collect()
    }

    /// Rebuilds the placement-derived runtime of every reassigned node: the replicated states this
    /// cluster node owns or replicates for it, including a materialized relay's state task. Nodes
    /// the schedule did not reassign are never touched.
    pub(super) async fn rebind_reassigned_nodes(
        &self,
        revision: &ExecutionRevision,
        reassignments: &[NodeRef],
        local_node_id: Option<&ClusterNodeName>,
        repartitioned: &BTreeSet<RelayName>,
        journal: &mut EntitySwapJournal,
        deferred: &mut DeferredSwapWork,
    ) -> error_stack::Result<bool, RuntimeError> {
        let domain = &revision.domain;
        let Some(local_node_id) = local_node_id else {
            return Ok(false);
        };
        if reassignments.is_empty() {
            return Ok(false);
        }
        let build = || RuntimeError::build_domain_execution(domain);
        let activation_plan = &revision.activation;
        let shutdown = match self.inner.executions.get(domain) {
            Some(execution) => execution.shutdown.clone(),
            None => {
                return Err(Report::new(ExecutionBuildError::ExecutionUnavailable {
                    step: ExecutionStep::ScheduleReassignment,
                })
                .change_context(build()));
            }
        };
        let mut relay_states_moved = false;
        for entity in reassignments {
            nervix_primitives::task::consume_budget().await;
            let Some(desired_node) = Self::scheduled_node(revision, entity) else {
                return Err(Report::new(ExecutionBuildError::MissingDesiredNode {
                    node: entity.clone(),
                })
                .change_context(build()));
            };
            // A relay is rebound unit by unit: the units this node owned, the owner each unit had,
            // and the units it owns now decide which state tasks stop and start, and which owner
            // tasks start. The owner of a unit that leaves this node ended when the swap held the
            // relay.
            let mut changed_units = desired_node.units.keys().copied().collect::<BTreeSet<_>>();
            let (previous_local_units, previous_unit_owners) = if let Some(execution) =
                self.inner.executions.get(domain)
                && let Some(existing) = Self::scheduled_node(&execution.revision, entity)
            {
                let ingestor_layout_replaced = entity.kind == ModelKind::Ingestor
                    && existing.units.keys().ne(desired_node.units.keys());
                if ingestor_layout_replaced {
                    // Retire the previous placement tasks even for units removed by a shrink.
                    // Then bind prepared state for every replacement, including retained owners.
                    changed_units.extend(existing.units.keys().copied());
                } else {
                    changed_units.retain(|unit| {
                        existing.units.get(unit).is_none_or(|previous| {
                            let desired = &desired_node.units[unit];
                            previous.primary_node != desired.primary_node
                                || previous.assigned_nodes != desired.assigned_nodes
                        })
                    });
                }
                let local = existing
                    .units_executing_on(local_node_id)
                    .intersection(&changed_units)
                    .copied()
                    .collect::<BTreeSet<_>>();
                (local, existing.unit_execution_nodes())
            } else {
                (BTreeSet::new(), BTreeMap::new())
            };
            let desired_local_units = desired_node
                .units_executing_on(local_node_id)
                .intersection(&changed_units)
                .copied()
                .collect::<BTreeSet<_>>();
            let step = journal.record(ReboundNodeSwap::new(entity.clone(), changed_units.clone()));
            if entity.kind == ModelKind::Ingestor {
                for unit in previous_local_units.difference(&desired_local_units) {
                    let key = DomainNodeUnitRef::new(entity.in_domain(domain), *unit);
                    // A unit whose rows reach a relay the swap holds stopped before the swap held
                    // any relay, recorded in the journal then, and one whose layout is replaced
                    // stopped with it. A stopping node's save stops the node's units as well, and
                    // lets the node go on installing if it then finds work in motion again.
                    let stops_here = !journal.stopped_before_holds(&key)
                        && self.inner.ingestors.contains_key(&key);
                    if stops_here {
                        self.stop_ingestor_unit(
                            domain,
                            &IngestorName::from(&entity.identifier),
                            *unit,
                            RouteStop::Finish,
                        )
                        .await
                        .change_context_lazy(build)?;
                        journal.step(step).record_ingestor_unit_stopped(*unit);
                    }
                    self.withdraw_ingestor_unit_metrics(
                        domain,
                        &IngestorName::from(&entity.identifier),
                        *unit,
                    );
                }
                #[cfg(feature = "testing")]
                if !previous_local_units.is_subset(&desired_local_units) {
                    self.hold_ingestor_swap(domain, entity, Some(local_node_id))
                        .await;
                }
            }

            self.activate_prepared_forced_ownership_recovery_state(
                revision,
                desired_node,
                local_node_id,
                true,
            )
            .change_context_lazy(|| ExecutionBuildError::ActivateForcedRecoveryState {
                node: desired_node.identity(),
            })
            .change_context_lazy(build)?;
            self.activate_prepared_ownership_handoff_state(
                revision,
                desired_node,
                local_node_id,
                true,
            )
            .change_context_lazy(|| ExecutionBuildError::ActivateHandoffState {
                node: desired_node.identity(),
            })
            .change_context_lazy(build)?;
            let relay_services = if entity.kind == ModelKind::Relay
                && let Some(execution) = self.inner.executions.get(domain)
                && let Some(services) = execution
                    .relay_services
                    .get(&RelayName::from(&entity.identifier))
            {
                Some(services.clone())
            } else {
                None
            };
            // A relay the swap repartitions has its owner and state tasks replaced with its
            // services, by the repartition and the swap's relay transition.
            let repartitioned_relay = entity.kind == ModelKind::Relay
                && repartitioned.contains(&RelayName::from(&entity.identifier));

            let previous_tasks = if let Some(mut execution) = self.inner.executions.get_mut(domain)
            {
                changed_units
                    .iter()
                    .filter_map(|unit| {
                        execution
                            .placement_tasks
                            .remove(&NodeUnitRef::new(entity.clone(), *unit))
                    })
                    .collect::<Vec<_>>()
            } else {
                Vec::new()
            };
            if !previous_tasks.is_empty() {
                journal.step(step).placement().record_aborted();
            }
            for previous in previous_tasks {
                nervix_primitives::task::consume_budget().await;
                previous.abort().await;
            }

            let state = PlacedNodeState::of(desired_node, revision);
            let materialized_relay = if let Some(PlacedNodeState::MaterializedRelay(_)) = &state {
                Some(RelayName::from(&entity.identifier))
            } else {
                None
            };
            if let Some(PlacedNodeState::MaterializedRelay(schema)) = &state {
                self.prepare_relay_restores(
                    domain,
                    desired_node,
                    local_node_id,
                    schema,
                    Some(&changed_units),
                )
                .await
                .change_context_lazy(build)?;
            }
            for unit in desired_local_units.difference(&previous_local_units) {
                let (Some(relay), Some(previous_owner)) =
                    (materialized_relay.as_ref(), previous_unit_owners.get(unit))
                else {
                    continue;
                };
                let state_placement = self
                    .owner_state_placement_for_unit(
                        domain,
                        RuntimeStateKind::MaterializedRelay,
                        ModelKind::Relay,
                        relay,
                        *unit,
                        None,
                    )
                    .change_context_lazy(|| ExecutionBuildError::PlaceState {
                        node: entity.clone(),
                    })
                    .change_context_lazy(build)?;
                let local_replica = self
                    .inner
                    .replicated_materialized_stream_states
                    .get(&state_placement)
                    .map(|state| state.clone());
                if let Some(local_replica) = local_replica {
                    let read = ReplicatedMaterializedRelayState::read(&local_replica);
                    let after = read.current_revision();
                    let Some(installer) =
                        ReplicatedMaterializedRelayState::current_installer(&local_replica)
                    else {
                        return Err(Report::new(ExecutionBuildError::PromotedReplicaInstaller {
                            relay: relay.clone(),
                        })
                        .change_context(build()));
                    };
                    let _installed_revision = self
                        .install_materialized_snapshot_from(
                            previous_owner,
                            &read,
                            &installer,
                            Some(after),
                        )
                        .await
                        .change_context_lazy(|| ExecutionBuildError::RefreshPromotedReplica {
                            relay: relay.clone(),
                        })
                        .change_context_lazy(build)?;
                }
            }
            // A unit this node keeps owning keeps its state, but the placement below rebinds that
            // state to a new assignment generation, which retires the originator the unit's running
            // state task applies rows through. Each such task therefore stops first, applying the
            // rows already queued to it under the generation they were dispatched in, and the unit
            // starts a new task once the placement has issued the successor. The relay's local
            // dispatch stays gated meanwhile, so nothing is queued between the two.
            if let Some(relay) = materialized_relay.as_ref()
                && !repartitioned_relay
            {
                let mut stop_failure = None;
                for unit in previous_local_units.intersection(&desired_local_units) {
                    let previous =
                        self.inner
                            .executions
                            .get_mut(domain)
                            .and_then(|mut execution| {
                                execution
                                    .relay_state_tasks
                                    .remove(&RelayUnitRef::new(relay.clone(), *unit))
                            });
                    let Some(task) = previous else {
                        continue;
                    };
                    let stopped = task.stop(self.graceful_task_stop()).await;
                    let withdrawn = if let Some(services) = relay_services.as_ref()
                        && !desired_node.is_holding_unit(*unit)
                    {
                        services.remove_local_unit_runtime_consumer(AckMode::Detached, *unit);
                        true
                    } else {
                        false
                    };
                    journal
                        .step(step)
                        .placement()
                        .record_state_task_stopped(*unit, withdrawn);
                    if let Err(error) = stopped
                        && stop_failure.is_none()
                    {
                        stop_failure = Some(error);
                    }
                }
                if let Some(error) = stop_failure {
                    return Err(error
                        .change_context(ExecutionBuildError::StopRelayStateTask {
                            relay: relay.clone(),
                        })
                        .change_context(build()));
                }
            }
            // The placement binds the domain offsets of every changed unit to its desired roles,
            // and the binding hands a unit that keeps running here the originator it issues. A
            // restore binds them back, however many of the units the build reaches.
            if matches!(state, Some(PlacedNodeState::KafkaDomainOffsets))
                && !previous_local_units.is_disjoint(&desired_local_units)
            {
                journal.step(step).placement().record_kept_offsets_rebound();
            }
            let placement = self
                .build_scheduled_node_placement(
                    domain,
                    &shutdown,
                    desired_node,
                    local_node_id,
                    state,
                    Some(&changed_units),
                )
                .change_context_lazy(build)?;
            #[cfg(feature = "testing")]
            self.hold_rebound_entity(domain, entity, local_node_id)
                .await;
            // The placement's tasks join the execution at once, so whatever fails below leaves
            // them where a restore finds them.
            if let Some(mut execution) = self.inner.executions.get_mut(domain) {
                for (unit, tasks) in placement.tasks {
                    execution
                        .placement_tasks
                        .insert(NodeUnitRef::new(entity.clone(), unit), tasks);
                    journal.step(step).placement().record_installed(unit);
                }
            }

            if let Some(relay) = materialized_relay
                && !repartitioned_relay
            {
                relay_states_moved = true;
                let services = self
                    .inner
                    .executions
                    .get(domain)
                    .and_then(|execution| execution.relay_services.get(&relay).cloned());
                let mut materialized_states = placement.materialized_states;
                // The state task of a unit this node stops owning ends here; a unit it keeps
                // stopped its task before the placement. Each unit this node owns now starts a task
                // with the originator its new assignment generation issued.
                let mut stop_failure = None;
                for unit in previous_local_units.difference(&desired_local_units) {
                    let previous =
                        self.inner
                            .executions
                            .get_mut(domain)
                            .and_then(|mut execution| {
                                execution
                                    .relay_state_tasks
                                    .remove(&RelayUnitRef::new(relay.clone(), *unit))
                            });
                    if let Some(task) = previous {
                        let stopped = task.stop(self.graceful_task_stop()).await;
                        let withdrawn = if let Some(services) = services.as_ref()
                            && !desired_node.is_holding_unit(*unit)
                        {
                            services.remove_local_unit_runtime_consumer(AckMode::Detached, *unit);
                            true
                        } else {
                            false
                        };
                        journal
                            .step(step)
                            .placement()
                            .record_state_task_stopped(*unit, withdrawn);
                        if let Err(error) = stopped
                            && stop_failure.is_none()
                        {
                            stop_failure = Some(error);
                        }
                    }
                }
                if let Some(error) = stop_failure {
                    return Err(error
                        .change_context(ExecutionBuildError::StopRelayStateTask {
                            relay: relay.clone(),
                        })
                        .change_context(build()));
                }
                for unit in &desired_local_units {
                    let Some(services) = services.clone() else {
                        return Err(Report::new(ExecutionBuildError::MissingRelayBoundary {
                            relay,
                        })
                        .change_context(build()));
                    };
                    let Some(state) = materialized_states.remove(unit) else {
                        return Err(Report::new(ExecutionBuildError::MissingMaterializedState {
                            relay,
                        })
                        .change_context(build()));
                    };
                    let parametrizer = activation_plan
                        .relays
                        .get(&relay)
                        .verified("the domain plan covers every scheduled relay")
                        .parametrization
                        .parametrizer()
                        .cloned();
                    deferred.start_relay_state_later(super::entity_swap::DeferredRelayStateTask {
                        relay: relay.clone(),
                        unit: *unit,
                        services,
                        holding: desired_node.is_holding_unit(*unit),
                        state,
                        parametrizer,
                        transition: UnitPartitionTransition::of(desired_node, *unit),
                        step: super::entity_swap::DeferredRelayStateStep::Rebound(step),
                    });
                }
                if let Some(mut execution) = self.inner.executions.get_mut(domain) {
                    execution.materialized_stream_owner_nodes.insert(
                        relay,
                        RelayOwnerRoutes::new(desired_node.unit_execution_nodes()),
                    );
                }
            }

            if entity.kind == ModelKind::Relay && !repartitioned_relay {
                let relay = RelayName::from(&entity.identifier);
                for unit in desired_local_units.difference(&previous_local_units) {
                    let Some(services) = relay_services.clone() else {
                        return Err(Report::new(ExecutionBuildError::MissingRelayBoundary {
                            relay,
                        })
                        .change_context(build()));
                    };
                    // A unit holding only keys the previous count placed in it has no owner.
                    if !services.declares_unit(*unit) {
                        continue;
                    }
                    let parametrizer = activation_plan
                        .relays
                        .get(&relay)
                        .verified("the domain plan covers every scheduled relay")
                        .parametrization
                        .parametrizer()
                        .cloned();
                    let task = self
                        .spawn_relay_owner_task(domain, &relay, *unit, services, parametrizer)
                        .change_context_lazy(build)?;
                    if let Some(mut execution) = self.inner.executions.get_mut(domain) {
                        execution
                            .relay_owner_tasks
                            .insert(RelayUnitRef::new(relay.clone(), *unit), task);
                    }
                    journal.step(step).record_owner_started(*unit);
                }
            }
        }
        Ok(relay_states_moved)
    }

    pub(super) async fn swap_scheduled_nodes(
        &self,
        domain: &DomainName,
        revision: Arc<ExecutionRevision>,
        change: &EntitySwapExecution,
    ) -> error_stack::Result<(), RuntimeError> {
        let build = || RuntimeError::build_domain_execution(domain);
        let explicitly_replaced = change.entities.iter().cloned().collect::<BTreeSet<_>>();
        let reassignments = SortedSet::from_unsorted(
            change
                .reassignments
                .iter()
                .map(|unit| unit.node.clone())
                .collect(),
        )
        .into_vec();
        let resource_plans = &revision.resources;
        let endpoints = self.current_domain_endpoints(domain, &revision).await;
        let dispatcher = self.inner.remote_dispatcher.load_full();
        let local_node_id = dispatcher.as_deref().map(RemoteDispatcher::local_node_id);
        // A reassignment only replaces this cluster node's runtime when the node stopped or
        // started executing here. A node that keeps executing here, such as a server-side ingestor
        // that merely lost one of its other placements, is left running.
        let relocated = self.locally_relocated_nodes(domain, &revision, &reassignments);
        let entities = SortedSet::from_unsorted(
            change
                .entities
                .iter()
                .chain(relocated.iter())
                .cloned()
                .collect::<Vec<_>>(),
        )
        .into_vec();
        let entities = entities.as_slice();
        let mut retiring_ingestors =
            self.retiring_ingestor_inputs(domain, Some(&revision), local_node_id);
        for entity in entities {
            if entity.kind != ModelKind::WasmProcessor {
                continue;
            }
            let Some(wasm) = resource_plans.wasm.get(&entity.identifier) else {
                return Err(Report::new(ExecutionBuildError::MissingDesiredNode {
                    node: entity.clone(),
                })
                .change_context(build()));
            };
            let assigned_here = match local_node_id {
                Some(local) => wasm.assignment.is_assigned_to(local),
                None => wasm.assignment.executes_on(None),
            };
            if assigned_here {
                self.prepare_wasm_module(&wasm.module)
                    .await
                    .change_context_lazy(|| ExecutionBuildError::PrepareWasmModule {
                        processor: entity.identifier.clone(),
                    })
                    .change_context_lazy(build)?;
            }
        }
        // Fence the relays feeding every entity this activation replaces, and the relays feeding
        // every reassigned node, so producers pause instead of dispatching into an owner that is
        // about to stop.
        let gated = SortedSet::from_unsorted(
            entities
                .iter()
                .chain(reassignments.iter())
                .cloned()
                .collect::<Vec<_>>(),
        )
        .into_vec();
        let targets = if explicitly_replaced.is_empty() {
            EntityGateTargets::Units(change.reassignments.clone())
        } else {
            EntityGateTargets::Entities(gated)
        };
        let mut relays = BTreeSet::from_iter(self.entity_pause_relays(domain, &targets));
        relays.extend(change.gate_relays.iter().cloned());
        let forced_recovery = ForcedRecoveryRoutes::of(change, &revision, local_node_id);
        let batching_errors = self.parts_batching_errors_for_leaving_owners(
            domain,
            &revision,
            &relays,
            local_node_id,
        );

        let installed = self
            .inner
            .executions
            .get(domain)
            .map(|execution| execution.revision.clone());
        let mut journal = EntitySwapJournal::new(installed.clone());
        if let Some(installed) = installed.as_deref() {
            journal.leave_moved_partitions(self.partitions_owned_otherwise_than_in(installed));
        }
        // Every part the swap stops delivers what it holds before it ends, so the swap follows the
        // rows: it stops the sources before any hold, and then holds each relay and stops each
        // other part in the order rows reach them, so no stopping part delivers into a relay the
        // swap already holds.
        let stops = SwapStops {
            change,
            entities,
            explicitly_replaced: &explicitly_replaced,
            reassignments: &reassignments,
            relays: &relays,
            forced_recovery: &forced_recovery,
            batching_errors: &batching_errors,
            targets: &targets,
            local_node_id,
        };
        let mut holds = Vec::new();
        let mut fenced_routes = Vec::new();
        // A forced recovery went on without this node, so from here on nothing here may confirm a
        // row into state the change leaves behind, or send a result that the next owner sends.
        let told = self.tell_of_state_left_behind(domain, &revision, &change.state_left_behind);
        // Arm deferred swap handoffs before stopping sources or closing stage holds so any
        // delivery to a departed remote relay owner or a relay closed by this move's pre-commit
        // OwnershipHandoff gate hands off immediately without stalling the swap.
        let swap_handoffs = self.begin_swap_handoffs(domain, &revision, stops);
        self.withdraw_receivers_of_leaving_owners(domain, &revision, stops);
        let mut stopped =
            Box::pin(self.stop_swap_sources(domain, &revision, stops, &mut journal)).await;
        if stopped.is_ok() {
            stopped = Box::pin(self.hold_and_stop_upstream_first(
                domain,
                &revision,
                stops,
                &mut holds,
                &mut fenced_routes,
                &mut journal,
            ))
            .await;
        }
        if let Err(error) = stopped {
            return Err(Box::pin(self.fail_swap(
                domain,
                journal,
                told,
                swap_handoffs,
                fenced_routes,
                holds,
                error,
            ))
            .await);
        }
        self.force_flush_domain(domain);
        // The state the held relays keep changes hands from here on.
        holds.push(self.hold_state_reads(domain, stops));

        let replaced = Box::pin(self.replace_swapped_entities(
            domain,
            &revision,
            SwapTargets {
                change,
                entities,
                explicitly_replaced: &explicitly_replaced,
                reassignments: &reassignments,
                installed: installed.as_deref(),
                local_node_id,
            },
            &mut retiring_ingestors,
            &mut journal,
        ))
        .await;
        let SwapPublication {
            processor_plans,
            error_arms,
            materialized_routing_changed,
        } = match replaced {
            Ok(publication) => publication,
            Err(error) => {
                return Err(Box::pin(self.fail_swap(
                    domain,
                    journal,
                    told,
                    swap_handoffs,
                    fenced_routes,
                    holds,
                    error,
                ))
                .await);
            }
        };
        // Nothing of the swap can fail any more, so what this node holds for the units the revision
        // no longer names ends, and a unit whose identity the swap replaced is copied anew.
        self.withdraw_unscheduled_state_identities(&revision);
        Box::pin(self.restart_replaced_branch_copies(
            domain,
            entities,
            installed.as_deref(),
            &revision,
            local_node_id,
        ))
        .await;
        // The inputs the swap replaced give up what they kept at their brokers for the same reason,
        // before the revision publishes and its ingestors start.
        Box::pin(self.retire_swapped_ingestor_inputs(entities, &mut retiring_ingestors)).await;
        let mut routing_published = false;
        if let Some(mut execution) = self.inner.executions.get_mut(domain) {
            if let Some(local_node_id) = local_node_id {
                let remote_consumers =
                    Self::remote_runtime_consumers_for_revision(&revision, local_node_id);
                let unplaced_consumers =
                    Self::unplaced_runtime_consumers_for_revision(&revision, local_node_id);
                for (relay, services) in &execution.relay_services {
                    let relay_node = NodeRef::new(ModelKind::Relay, ModelName::from(relay));
                    let owners = match revision.nodes.get(&relay_node) {
                        Some(node) => RelayOwnerRoutes::new(node.unit_execution_nodes()),
                        None => RelayOwnerRoutes::default(),
                    };
                    RelayBoundaryServices::adopt_deferred_owner_deliveries(services);
                    services.replace_owner_routes(owners.at_revision(revision.runtime_revision));
                    services.replace_remote_runtime_consumers(
                        remote_consumers.get(relay).cloned().unwrap_or_default(),
                    );
                    services.replace_unplaced_runtime_consumers(
                        unplaced_consumers.get(relay).cloned().unwrap_or_default(),
                    );
                }
            } else {
                for services in execution.relay_services.values() {
                    RelayBoundaryServices::adopt_deferred_owner_deliveries(services);
                    services.notify_swap_published();
                }
            }
            execution
                .mqtt_ingestor_clients
                .retain(|name, prepared| prepared.agrees_with(name, &revision));
            execution.routing.relay_transitions =
                super::relay_repartition::relay_transitions(&revision);
            self.observe_partition_epochs(domain, &revision);
            execution.revision = revision;
            execution.endpoint_routes = endpoints.routes;
            execution.routing.signaling_protocols = endpoints.signaling_protocols;
            execution.routing.error_arms = error_arms;
            execution.routing.processor_plans = processor_plans;
            execution.routing.activate(self, domain);
            execution.routing.publish();
            routing_published = true;
        }
        if routing_published {
            self.announce_installed_revision(domain);
        }
        if routing_published && materialized_routing_changed {
            self.bump_relay_state_epoch(domain);
        }
        drop(told);
        // Routes are published; disarm swap handoffs before opening holds so drainers wake
        // onto the newly published owner (and wait on any coordinated planned-move release)
        // immediately as the gates release.
        drop(swap_handoffs);
        for hold in holds {
            hold.release();
        }
        Ok(())
    }

    /// Puts back what a failed swap changed, from `journal`, takes back what it `told` the parts
    /// that go on, reopens fresh routing generations for any units fenced during the failed pass,
    /// and disarms the swap's deferred handoff guards (leaving any deferred batches safely held
    /// until the next swap publishes replacement routes). Only then does it open every hold the
    /// swap engaged, so nothing reaches a part between its replacement and its restore. Returns
    /// the swap's failure, marked when the restore could not put everything back.
    #[allow(clippy::too_many_arguments)]
    async fn fail_swap(
        &self,
        domain: &DomainName,
        journal: EntitySwapJournal,
        told: ToldOfStateLeftBehind,
        swap_handoffs: Vec<SwapHandoffGuard>,
        fenced_routes: Vec<(RelayName, Vec<Unit>)>,
        holds: Vec<EntityGateHold>,
        error: Report<RuntimeError>,
    ) -> Report<RuntimeError> {
        let restored = Box::pin(self.restore_entity_swap(domain, journal)).await;
        // The restore started tasks of its own, under the revision the swap was to replace.
        self.announce_installed_revision(domain);
        if let Some(execution) = self.inner.executions.get(domain) {
            for (relay, units) in &fenced_routes {
                if let Some(services) = execution.relay_services.get(relay) {
                    services.reopen_fenced_routes(units);
                }
            }
        }
        drop(told);
        drop(swap_handoffs);
        for hold in holds {
            hold.release();
        }
        if restored {
            return error;
        }
        error.change_context(RuntimeError::IncompleteSwapRestore {
            domain: domain.clone(),
        })
    }

    pub(in crate::runtime) async fn install_parametrizer_partitions_for_swap(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
        local_node_id: Option<&ClusterNodeName>,
    ) -> error_stack::Result<(), RuntimeError> {
        let Some(local_node_id) = local_node_id else {
            return Ok(());
        };
        let build = || RuntimeError::build_domain_execution(domain);
        // A partition owner must read the state transferred by a committed handoff before
        // publishing its branch table. Otherwise its initial empty table can make followers
        // discard live branches while the transferred registry is still being activated.
        for node in revision
            .nodes
            .values()
            .filter(|node| node.kind() == ModelKind::Parametrizer)
        {
            self.activate_prepared_forced_ownership_recovery_state(
                revision,
                node,
                local_node_id,
                true,
            )
            .change_context_lazy(|| ExecutionBuildError::ActivateForcedRecoveryState {
                node: node.identity(),
            })
            .change_context_lazy(build)?;
            self.activate_prepared_ownership_handoff_state(revision, node, local_node_id, true)
                .change_context_lazy(|| ExecutionBuildError::ActivateHandoffState {
                    node: node.identity(),
                })
                .change_context_lazy(build)?;
        }
        self.install_parametrizer_partitions_staged(domain, revision, local_node_id)
            .await
            .change_context_lazy(build)
    }

    /// Replaces this node's runtime of everything `targets` swap, recording each step in
    /// `journal`, and binds what publishing `revision` needs. It publishes nothing, so a swap that
    /// fails here puts the previous execution back from the journal and leaves the routing the
    /// domain last published in place.
    async fn replace_swapped_entities(
        &self,
        domain: &DomainName,
        revision: &Arc<ExecutionRevision>,
        targets: SwapTargets<'_>,
        retiring_ingestors: &mut BTreeMap<IngestorName, RetiringIngestorInput>,
        journal: &mut EntitySwapJournal,
    ) -> error_stack::Result<SwapPublication, RuntimeError> {
        let build = || RuntimeError::build_domain_execution(domain);
        let SwapTargets {
            change,
            entities,
            explicitly_replaced,
            reassignments,
            installed,
            local_node_id,
        } = targets;
        let replaced_ingestor_layouts = Box::pin(self.stop_replaced_ingestor_layouts_for_swap(
            domain,
            revision,
            local_node_id,
            journal,
        ))
        .await?;
        // A smaller layout can keep every remaining unit on its previous assignment. Its
        // prepared state still needs to replace the placement before the readers start.
        let mut placement_changes = SortedSet::from_unsorted(reassignments.to_vec());
        placement_changes.extend(
            replaced_ingestor_layouts
                .into_iter()
                .map(|ingestor| NodeRef::new(ModelKind::Ingestor, &ingestor)),
        );

        // Materialized relay state uses a start-version-qualified schema fingerprint. Install the
        // desired fingerprints before constructing state so the post-swap stale-state purge does
        // not discard the newly attached state instance.
        journal.record_step(EntitySwapStep::ParametrizerPartitions(
            self.snapshot_parametrizer_partition_services(domain),
        ));
        journal.record_step(EntitySwapStep::StateIdentities);
        // The units the revision no longer names keep what this node holds for them until the swap
        // can't fail any more, so a restore finds it in place.
        self.publish_state_identities(revision);
        self.install_parametrizer_partitions_for_swap(domain, revision, local_node_id)
            .await?;
        let repartitioned =
            Box::pin(self.repartition_relays(domain, revision, local_node_id, journal)).await?;
        let registrations = InstalledRegistrations::new(installed, &repartitioned);
        let mut deferred = DeferredSwapWork::default();
        let mut materialized_routing_changed = Box::pin(self.rebind_reassigned_nodes(
            revision,
            &placement_changes,
            local_node_id,
            &repartitioned,
            journal,
            &mut deferred,
        ))
        .await?;

        let context = EntitySwapContext {
            domain,
            revision,
            registrations: &registrations,
            local_node_id,
        };
        for entity in entities {
            nervix_primitives::task::consume_budget().await;
            let replace_all = explicitly_replaced.contains(entity);
            match entity.kind {
                ModelKind::Relay => {
                    Box::pin(self.swap_relay_entity(context, entity, journal, &mut deferred))
                        .await?;
                    materialized_routing_changed = true;
                }
                ModelKind::Ingestor => {
                    Box::pin(self.swap_ingestor_entity(
                        context,
                        entity,
                        retiring_ingestors,
                        journal,
                    ))
                    .await?;
                }
                ModelKind::Emitter => {
                    Box::pin(self.swap_emitter_entity(context, entity, replace_all, journal))
                        .await?;
                }
                ModelKind::Reingestor => {
                    Box::pin(self.swap_reingestor_entity(
                        domain,
                        entity,
                        revision,
                        local_node_id,
                        journal,
                    ))
                    .await?;
                }
                ModelKind::Generator => {
                    Box::pin(self.swap_generator_entity(
                        domain,
                        entity,
                        revision,
                        replace_all,
                        local_node_id,
                        journal,
                    ))
                    .await?;
                }
                ModelKind::Parametrizer => {
                    // Its scheduled partition service was installed above. It has no
                    // processor task or operator-facing node runtime to replace.
                }
                _ => {
                    Box::pin(self.swap_processor_entity(
                        context,
                        entity,
                        ProcessorChange::of(change, entity, replace_all),
                        journal,
                        &mut deferred,
                    ))
                    .await?;
                }
            }
        }

        // Each update a restore can take back is recorded before any of them applies.
        for update in &change.dynamic_updates {
            match update {
                DynamicExecutionUpdate::RelayCapacity { relay, .. } => {
                    journal.record_step(EntitySwapStep::RelayCapacity {
                        relay: relay.clone(),
                    });
                }
                DynamicExecutionUpdate::EmitterFlush { emitter, .. } => {
                    journal.record_step(EntitySwapStep::EmitterFlush {
                        emitter: emitter.clone(),
                    });
                }
                DynamicExecutionUpdate::Processor
                | DynamicExecutionUpdate::WasmStateReset { .. }
                | DynamicExecutionUpdate::VhostTlsVersion
                | DynamicExecutionUpdate::ClientMountVersion { .. }
                | DynamicExecutionUpdate::PartitionTransitionRetired { .. } => {}
            }
        }
        self.apply_dynamic_model_updates(domain, revision, &change.dynamic_updates)
            .await?;
        let processor_plans = self
            .bind_installed_processor_plans(domain, revision)
            .await?;
        let error_arms = {
            let Some(execution) = self.inner.executions.get(domain) else {
                return Err(Report::new(ExecutionBuildError::ExecutionUnavailable {
                    step: ExecutionStep::MessageErrorBinding,
                })
                .change_context(build()));
            };
            Arc::new(
                BoundErrorArms::bind(
                    revision.message_errors.clone(),
                    MessageErrorRouteBindingContext {
                        immediate_minimum: self.data_plane_settings().immediate_flush_minimum(),
                        vm_settings: self.inner.vm_settings,
                        counters: &execution.routing.message_errors,
                        relay_services: &execution.relay_services,
                        materialized_stream_specs: &execution.materialized_stream_specs,
                        lookups: &execution.lookups,
                        udfs: &execution.udfs,
                    },
                )
                .change_context(ExecutionBuildError::BindMessageErrorRoutes)
                .change_context_lazy(build)?,
            )
        };
        // Clear obsolete forced-recovery holds before committing deferred work: any failure here
        // rolls back cleanly without having purged state, committed staged partition owners, or
        // started replacement processor and materialized relay tasks.
        self.resolve_installed_forced_recovery_holds(revision)
            .change_context_lazy(build)?;
        // Last: the state only the previous execution reads is deleted once nothing else can fail,
        // staged parametrizer partitions commit, and deferred processor and materialized relay
        // replacements start after them.
        self.complete_deferred_swap_work(domain, &registrations, deferred, journal)
            .await?;
        Ok(SwapPublication {
            processor_plans,
            error_arms,
            materialized_routing_changed,
        })
    }

    /// Stops the local units of every ingestor whose unit layout `desired` changes, recording
    /// each in `journal`, before any of its prepared state is installed. Returns those ingestors,
    /// whose placements need to be installed again.
    async fn stop_replaced_ingestor_layouts_for_swap(
        &self,
        domain: &DomainName,
        desired: &ExecutionRevision,
        local_node_id: Option<&ClusterNodeName>,
        journal: &mut EntitySwapJournal,
    ) -> error_stack::Result<Vec<IngestorName>, RuntimeError> {
        let layouts = self.replaced_ingestor_layouts(domain, Some(desired));
        for ingestor in &layouts {
            nervix_primitives::task::consume_budget().await;
            let step = journal.record(IngestorSwap::new(ingestor.clone()));
            for unit in self.running_ingestor_units(domain, ingestor) {
                nervix_primitives::task::consume_budget().await;
                self.keep_ingestor_listener(desired, ingestor, unit, local_node_id);
                let route_stop =
                    Self::ingestor_swap_route_stop(desired, ingestor, unit, local_node_id);
                self.stop_ingestor_unit(domain, ingestor, unit, route_stop)
                    .await?;
                journal.step(step).record_stopped(unit);
            }
            self.withdraw_ingestor_layout_metrics(domain, ingestor);
        }
        Ok(layouts)
    }

    /// Close only changing routing generations among `held` that the forced-recovery plan selects.
    /// Closing precedes the gate wait: otherwise a remote admission held by the former owner
    /// retains the very permit that installation needs. The normal publication below opens new
    /// generations.
    ///
    /// The routes of a unit whose owner leaves this node stay open: the swap ends that owner next,
    /// and the owner hands on what its buffer holds along them.
    pub(super) fn fence_forced_recovery_routes(
        &self,
        domain: &DomainName,
        desired: &ExecutionRevision,
        held: &[RelayName],
        forced_recovery: &ForcedRecoveryRoutes,
        local_node_id: &ClusterNodeName,
    ) -> Vec<(RelayName, Vec<Unit>)> {
        let mut fenced = Vec::new();
        if forced_recovery.relays.is_empty() {
            return fenced;
        }
        let Some(execution) = self.inner.executions.get(domain) else {
            return fenced;
        };
        for relay in held {
            if !forced_recovery.relays.contains(relay) {
                continue;
            }
            let Some(services) = execution.relay_services.get(relay) else {
                continue;
            };
            let node = NodeRef::new(ModelKind::Relay, ModelName::from(relay));
            let owners = match desired.nodes.get(&node) {
                Some(node) => RelayOwnerRoutes::new(node.unit_execution_nodes()),
                None => RelayOwnerRoutes::default(),
            };
            let destinations = match forced_recovery.remote_consumers.get(relay) {
                Some(destinations) => destinations.as_slice(),
                None => &[],
            };
            let leaving =
                Self::leaving_relay_owners(&execution, desired, relay, Some(local_node_id));
            let changed = services.fence_routing_change(&owners, destinations, &leaving);
            if !changed.is_empty() {
                fenced.push((relay.clone(), changed));
            }
        }
        fenced
    }

    pub(super) async fn apply_dynamic_schedule_update(
        &self,
        domain: &DomainName,
        revision: Arc<ExecutionRevision>,
        updates: &[DynamicExecutionUpdate],
    ) -> error_stack::Result<(), RuntimeError> {
        let build = || RuntimeError::build_domain_execution(domain);
        let processor_plans = self
            .bind_installed_processor_plans(domain, &revision)
            .await?;
        // A reset's new generation must be visible before its supervisor saves the generation's
        // first state. Publishing the identity first is safe because the selected inputs remain
        // fenced until the same schedule reaches Ready.
        self.install_state_identities(&revision);
        let endpoints = self.current_domain_endpoints(domain, &revision).await;
        self.apply_dynamic_model_updates(domain, &revision, updates)
            .await?;
        if let Some(mut execution) = self.inner.executions.get_mut(domain) {
            let error_arms = Arc::new(
                BoundErrorArms::bind(
                    revision.message_errors.clone(),
                    MessageErrorRouteBindingContext {
                        immediate_minimum: self.data_plane_settings().immediate_flush_minimum(),
                        vm_settings: self.inner.vm_settings,
                        counters: &execution.routing.message_errors,
                        relay_services: &execution.relay_services,
                        materialized_stream_specs: &execution.materialized_stream_specs,
                        lookups: &execution.lookups,
                        udfs: &execution.udfs,
                    },
                )
                .change_context(ExecutionBuildError::BindMessageErrorRoutes)
                .change_context_lazy(build)?,
            );
            execution
                .mqtt_ingestor_clients
                .retain(|name, prepared| prepared.agrees_with(name, &revision));
            execution.routing.relay_transitions =
                super::relay_repartition::relay_transitions(&revision);
            self.observe_partition_epochs(domain, &revision);
            execution.revision = revision;
            execution.endpoint_routes = endpoints.routes;
            execution.routing.signaling_protocols = endpoints.signaling_protocols;
            execution.routing.error_arms = error_arms;
            execution.routing.processor_plans = processor_plans;
            execution.routing.activate(self, domain);
            execution.routing.publish();
        } else {
            return Err(Report::new(ExecutionBuildError::ExecutionUnavailable {
                step: ExecutionStep::ProcessorPlanPublication,
            })
            .change_context(build()));
        }
        self.announce_installed_revision(domain);
        // A reset fences only its selected inputs, and a retired transition changes no route, so
        // neither flushes what the domain's routes buffer.
        if updates.iter().any(|update| {
            !matches!(
                update,
                DynamicExecutionUpdate::WasmStateReset { .. }
                    | DynamicExecutionUpdate::ClientMountVersion { .. }
                    | DynamicExecutionUpdate::PartitionTransitionRetired { .. }
            )
        }) {
            self.force_flush_domain(domain);
        }
        Ok(())
    }

    /// Applies `updates` in place, while the execution still has the revision before `desired`.
    pub(super) async fn apply_dynamic_model_updates(
        &self,
        domain: &DomainName,
        desired: &ExecutionRevision,
        updates: &[DynamicExecutionUpdate],
    ) -> error_stack::Result<(), RuntimeError> {
        let build = || RuntimeError::build_domain_execution(domain);
        for update in updates {
            nervix_primitives::task::consume_budget().await;
            match update {
                DynamicExecutionUpdate::RelayCapacity { relay, capacity } => {
                    self.set_relay_capacity(domain, relay, *capacity);
                }
                DynamicExecutionUpdate::Processor => {}
                DynamicExecutionUpdate::WasmStateReset { processor, reset } => {
                    let commands = self
                        .wasm_state_reset_commands(domain, processor, *reset.scope())
                        .change_context_lazy(build)?;
                    // Every reset failure names its processor, so the reset's report sits directly
                    // beneath the domain context.
                    for commands in commands {
                        nervix_primitives::task::consume_budget().await;
                        let commands = commands.change_context_lazy(build)?;
                        let (response, receiver) = oneshot::channel();
                        let sent = commands
                            .send(ProcessorNodeCommand::ApplyWasmStateReset {
                                reset: reset.clone(),
                                response,
                            })
                            .await;
                        if sent.is_err() {
                            return Err(Report::new(
                                WasmStateResetRuntimeError::CommandUnavailable {
                                    processor: processor.clone(),
                                },
                            )
                            .change_context(build()));
                        }
                        let Ok(reset_result) = receiver.await else {
                            return Err(Report::new(WasmStateResetRuntimeError::ResponseDropped {
                                processor: processor.clone(),
                            })
                            .change_context(build()));
                        };
                        reset_result.change_context_lazy(build)?;
                    }
                }
                // Endpoint routing reads only a VHOST's hostnames. The certificate belongs to the
                // HTTPS listener, which installs it from the same admitted state on every node.
                DynamicExecutionUpdate::VhostTlsVersion => {}
                DynamicExecutionUpdate::ClientMountVersion { client } => {
                    Box::pin(self.reload_emitters_for_client_mount(domain, desired, client))
                        .await?;
                }
                DynamicExecutionUpdate::PartitionTransitionRetired { node } => {
                    Box::pin(self.retire_partition_transition(domain, node, desired)).await;
                }
                DynamicExecutionUpdate::EmitterFlush { emitter, policy } => {
                    // Every local instance of the emitter runs its own cadence.
                    let entity = NodeRef {
                        kind: ModelKind::Emitter,
                        identifier: ModelName::from(emitter),
                    };
                    let mut instance_policies = Vec::new();
                    if let Some(execution) = self.inner.executions.get(domain) {
                        for (owner, task) in &execution.emitter_tasks {
                            if owner.node == entity {
                                instance_policies.push(task.flush_policy.clone());
                            }
                        }
                    }
                    for flush_policy in instance_policies {
                        nervix_primitives::task::consume_budget().await;
                        ScheduledEmitterTask::publish_flush_policy(&flush_policy, policy.clone())
                            .change_context_lazy(|| ExecutionBuildError::ReconfigureEmitterFlush {
                                emitter: emitter.clone(),
                            })
                            .change_context_lazy(build)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Reloads every locally running emitter unit in `domain` that connects through `client` with
    /// the freshly resolved start plan from `desired`, waiting for all affected units concurrently
    /// so in-flight writes finish under their original identity before the new mount takes effect.
    async fn reload_emitters_for_client_mount(
        &self,
        domain: &DomainName,
        desired: &ExecutionRevision,
        client: &ClientName,
    ) -> error_stack::Result<(), RuntimeError> {
        let build = || RuntimeError::build_domain_execution(domain);
        let mut targets = Vec::new();
        if let Some(execution) = self.inner.executions.get(domain) {
            for (owner, task) in &execution.emitter_tasks {
                let emitter_name = EmitterName::from(&owner.node.identifier);
                let Some(emitter_plan) = desired.emitters.emitter(&emitter_name) else {
                    continue;
                };
                if !emitter_plan.connector.references_client(client) {
                    continue;
                }
                let resolved = self
                    .resolve_emitter_start_plan(domain, emitter_plan, owner.unit)
                    .change_context_lazy(build)?;
                targets.push((
                    emitter_name,
                    task.commands.clone(),
                    task.client_stop.clone(),
                    resolved,
                ));
            }
        }
        let mut pending = futures_util::stream::FuturesUnordered::new();
        for (emitter, commands, client_stop, plan) in targets {
            pending.push(async move {
                let result =
                    ScheduledEmitterTask::reload_client(&commands, &client_stop, plan).await;
                (emitter, result)
            });
        }
        while let Some((emitter, result)) = futures_util::StreamExt::next(&mut pending).await {
            result
                .change_context_lazy(|| ExecutionBuildError::ReconfigureEmitterClient { emitter })
                .change_context_lazy(build)?;
        }
        Ok(())
    }

    /// Prepares the state each of the `selected_units` of a materialized relay starts from, or of
    /// every unit, one unit after another. A prepared unit keeps no memory it was opened in, so a
    /// relay starts however much its units need together, as long as each fits alone.
    ///
    /// Only a unit this node places is prepared. A node may still store the rows of a unit that moved
    /// away from it, and nothing here starts from them.
    pub(super) async fn prepare_relay_restores(
        &self,
        domain: &DomainName,
        node: &ExecutionNode,
        local_node_id: &ClusterNodeName,
        schema: &StdArc<arrow_schema::Schema>,
        selected_units: Option<&BTreeSet<Unit>>,
    ) -> error_stack::Result<(), ExecutionBuildError> {
        let relay = RelayName::from(&node.identifier);
        for unit in node.units.keys() {
            nervix_primitives::task::consume_budget().await;
            if selected_units.is_some_and(|selected| !selected.contains(unit))
                || !node.unit_is_placed_on(*unit, local_node_id)
            {
                continue;
            }
            let placement = self
                .owner_state_placement_for_unit(
                    domain,
                    RuntimeStateKind::MaterializedRelay,
                    ModelKind::Relay,
                    &relay,
                    *unit,
                    None,
                )
                .change_context_lazy(|| ExecutionBuildError::PlaceState {
                    node: node.identity(),
                })?;
            self.prepare_materialized_stream_restore(&placement, schema)
                .await
                .change_context_lazy(|| ExecutionBuildError::PrepareMaterializedRestore {
                    relay: relay.clone(),
                })?;
        }
        Ok(())
    }

    /// Places the materialized state of every unit of a materialized relay that this node owns or
    /// replicates: the unit's owner keeps the state's originator for its state task, and each of
    /// its replicas polls the owner for the state it keeps.
    fn build_materialized_relay_placement(
        &self,
        domain: &DomainName,
        shutdown_tx: &watch::Sender<bool>,
        node: &ExecutionNode,
        local_node_id: &ClusterNodeName,
        schema: &StdArc<arrow_schema::Schema>,
        selected_units: Option<&BTreeSet<Unit>>,
    ) -> error_stack::Result<ScheduledNodePlacement, ExecutionBuildError> {
        let mut placement = ScheduledNodePlacement::default();
        let relay = RelayName::from(&node.identifier);
        for (unit, scheduled) in &node.units {
            if selected_units.is_some_and(|selected| !selected.contains(unit)) {
                continue;
            }
            if !node.unit_is_placed_on(*unit, local_node_id) {
                continue;
            }
            let executes_locally = node.unit_executes_on(*unit, local_node_id);
            let replica_nodes = scheduled
                .replica_nodes()
                .into_iter()
                .cloned()
                .collect::<Vec<_>>();
            let state_placement = self
                .owner_state_placement_for_unit(
                    domain,
                    RuntimeStateKind::MaterializedRelay,
                    ModelKind::Relay,
                    &relay,
                    *unit,
                    None,
                )
                .change_context_lazy(|| ExecutionBuildError::PlaceState {
                    node: node.identity(),
                })?;
            let mut assignment = self.replicated_materialized_stream_state(
                state_placement,
                schema.clone(),
                node.unit_execution_node(*unit).cloned(),
                replica_nodes,
                Some(local_node_id),
            );
            if let Some(writer) =
                self.spawn_materialized_stream_snapshot_task(assignment.persistence.clone())
            {
                placement
                    .tasks
                    .entry(*unit)
                    .or_default()
                    .checkpoints
                    .push(writer);
            }
            if executes_locally {
                let Some(originator) = assignment.originator.take() else {
                    return Err(Report::new(
                        ExecutionBuildError::MaterializedStateAuthority { relay },
                    ));
                };
                placement.materialized_states.insert(*unit, originator);
            } else {
                let Some(installer) = assignment.installer.take() else {
                    return Err(Report::new(
                        ExecutionBuildError::MaterializedStateInstaller { relay },
                    ));
                };
                let tasks = placement.tasks.entry(*unit).or_default();
                if let Some(task) = self.spawn_materialized_stream_replica_poll_task(
                    shutdown_tx,
                    installer,
                    assignment.persistence,
                    tasks.copies.clone(),
                ) {
                    tasks.replication.push(task);
                }
            }
        }
        Ok(placement)
    }

    /// Builds every part of a scheduled node's runtime that follows only from its assignment: the
    /// replicated states this cluster node owns or replicates for it, and the background tasks
    /// that snapshot and poll them. An assignment change rebuilds exactly this for the moved node
    /// and leaves every other node alone.
    pub(super) fn build_scheduled_node_placement(
        &self,
        domain: &DomainName,
        shutdown_tx: &watch::Sender<bool>,
        node: &ExecutionNode,
        local_node_id: &ClusterNodeName,
        state: Option<PlacedNodeState>,
        selected_units: Option<&BTreeSet<Unit>>,
    ) -> error_stack::Result<ScheduledNodePlacement, ExecutionBuildError> {
        let mut placement = if let Some(PlacedNodeState::MaterializedRelay(schema)) = state.as_ref()
        {
            self.build_materialized_relay_placement(
                domain,
                shutdown_tx,
                node,
                local_node_id,
                schema,
                selected_units,
            )?
        } else {
            ScheduledNodePlacement::default()
        };

        for (unit, scheduled) in &node.units {
            if selected_units.is_some_and(|selected| !selected.contains(unit)) {
                continue;
            }
            if !scheduled.assigned_nodes.contains(local_node_id) {
                continue;
            }
            let executes_locally = node.unit_executes_on(*unit, local_node_id);
            if matches!(state, Some(PlacedNodeState::KafkaDomainOffsets)) {
                let replica_nodes = scheduled
                    .replica_nodes()
                    .into_iter()
                    .cloned()
                    .collect::<Vec<_>>();
                let required_acks = replica_nodes.len();
                let offsets_placement = self
                    .owner_state_placement_for_unit(
                        domain,
                        RuntimeStateKind::KafkaOffset,
                        node.kind(),
                        node.identifier.clone(),
                        *unit,
                        None,
                    )
                    .change_context_lazy(|| ExecutionBuildError::AssignState {
                        node: node.identity(),
                        state: RuntimeStateKind::KafkaOffset,
                    })?;
                let assignment = self
                    .replicated_kafka_offset_state(
                        offsets_placement,
                        scheduled.primary_node.clone(),
                        replica_nodes,
                        required_acks,
                        Some(local_node_id),
                    )
                    .change_context_lazy(|| ExecutionBuildError::AssignState {
                        node: node.identity(),
                        state: RuntimeStateKind::KafkaOffset,
                    })?;
                if let Some(writer) = self.spawn_kafka_offset_snapshot_task(assignment.persistence)
                {
                    placement
                        .tasks
                        .entry(*unit)
                        .or_default()
                        .checkpoints
                        .push(writer);
                }
                if executes_locally {
                    // A unit that runs here already took the originator from the binding itself,
                    // and one that starts later takes the binding in force then.
                    if assignment.originator.is_none() {
                        return Err(Report::new(ExecutionBuildError::KafkaOffsetAuthority {
                            ingestor: IngestorName::from(&node.identifier),
                        }));
                    }
                } else {
                    let installer = assignment.installer.ok_or_else(|| {
                        Report::new(ExecutionBuildError::KafkaOffsetInstaller {
                            ingestor: IngestorName::from(&node.identifier),
                        })
                    })?;
                    let tasks = placement.tasks.entry(*unit).or_default();
                    if let Some(task) = self.spawn_kafka_offset_replica_poll_task(
                        shutdown_tx,
                        installer,
                        tasks.copies.clone(),
                    ) {
                        tasks.replication.push(task);
                    }
                }
            }
            let aggregate_primary = node
                .unit_execution_node(*unit)
                .cloned()
                .or_else(|| executes_locally.then(|| local_node_id.clone()));
            if node.keeps(OwnershipStateComponent::BranchAggregated)
                && let Some(primary) = aggregate_primary
            {
                let aggregate_placement = self
                    .owner_state_placement_for_unit(
                        domain,
                        RuntimeStateKind::BranchAggregated,
                        node.kind(),
                        node.identifier.clone(),
                        *unit,
                        None,
                    )
                    .change_context_lazy(|| ExecutionBuildError::AssignState {
                        node: node.identity(),
                        state: RuntimeStateKind::BranchAggregated,
                    })?;
                let aggregate = self
                    .replicated_branch_aggregated_state(
                        aggregate_placement,
                        Some(primary.clone()),
                        executes_locally,
                    )
                    .change_context_lazy(|| ExecutionBuildError::AssignState {
                        node: node.identity(),
                        state: RuntimeStateKind::BranchAggregated,
                    })?;
                if executes_locally {
                    if let Some(writer) = self.spawn_branch_aggregated_snapshot_task(aggregate) {
                        placement
                            .tasks
                            .entry(*unit)
                            .or_default()
                            .checkpoints
                            .push(writer);
                    }
                } else {
                    let tasks = placement.tasks.entry(*unit).or_default();
                    if let Some(task) = self.spawn_branch_aggregated_replica_poll_task(
                        shutdown_tx,
                        aggregate,
                        tasks.copies.clone(),
                    ) {
                        tasks.replication.push(task);
                    }
                }
            }
            if !executes_locally {
                let tasks = placement.tasks.entry(*unit).or_default();
                if let Some(task) = self
                    .spawn_branch_state_replica_poll_task(
                        shutdown_tx,
                        domain,
                        node,
                        *unit,
                        local_node_id,
                        tasks.copies.clone(),
                    )
                    .change_context_lazy(|| ExecutionBuildError::StartStateReplica {
                        node: node.identity(),
                    })?
                {
                    tasks.branch_copies = Some(task);
                }
            } else if node.keeps(OwnershipStateComponent::BranchAggregated) {
                self.inner.metrics.register_global_node_unit(
                    domain,
                    node.kind(),
                    &node.identifier,
                    *unit,
                    Some(local_node_id),
                );
            } else if node.kind() == ModelKind::Relay && *unit == Unit::SINGLE {
                self.inner.metrics.register_global_node(
                    domain,
                    node.kind(),
                    &node.identifier,
                    Some(local_node_id),
                );
            }
        }

        Ok(placement)
    }

    pub(super) fn scheduled_unit_executes_locally(
        node: &ExecutionNode,
        unit: Unit,
        local: Option<&ClusterNodeName>,
    ) -> bool {
        match local {
            Some(local) => node.unit_executes_on(unit, local),
            None => node
                .units
                .get(&unit)
                .is_some_and(|unit| unit.primary_node.is_none() && unit.assigned_nodes.is_empty()),
        }
    }

    pub(super) fn scheduled_node_executes_locally(
        node: &ExecutionNode,
        local_node_id: Option<&ClusterNodeName>,
    ) -> bool {
        if let Some(local_node_id) = local_node_id {
            return node.executes_on(local_node_id);
        }
        node.units
            .values()
            .all(|unit| unit.primary_node.is_none() && unit.assigned_nodes.is_empty())
    }
}

#[cfg(test)]
#[path = "schedule_apply_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "schedule_apply_failure_tests.rs"]
mod failure_tests;

#[cfg(all(test, feature = "testing"))]
#[path = "schedule_apply_failed_attempt_tests.rs"]
mod failed_attempt_tests;
