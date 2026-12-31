//! Swapping the runtime of one relay, ingestor, reingestor, generator or processor while a
//! schedule's entity swap applies.
//!
//! Layer: data plane.
//! - **Owns.** Stopping the outgoing runtime of one swapped entity on this node, moving its relay
//!   consumer registrations to the incoming plan, and starting the entity's replacement where it
//!   runs. The swap calls the stops of generators and reingestors, and of the processors whose rows
//!   reach a relay it holds, in the order rows flow. It starts every replacement once it holds
//!   all its relays.
//! - **Depends on.** The installed domain execution, the desired execution revision and the task
//!   supervisors of each entity kind.
//! - **Must not know.** Placement decisions, connector drivers or the schedule's other entities.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "an entity swap of schedule publication replaces one entity's runtime once per \
                  published revision"
    )
)]

use error_stack::ResultExt as _;

use super::{
    entity_swap_restore::{
        EntitySwapJournal, EntitySwapStepIndex, GeneratorUnitSwap, IngestorSwap, PlacementSwap,
        ProcessorUnitSwap, ReboundNodeSwap, ReingestorSwap,
    },
    ingestor_start::RetiringIngestorInput,
    partition_claims::UnitPartitionTransition,
    relay_repartition::InstalledRegistrations,
    *,
};

/// What every per-kind replacement of one swap reads: the domain, the revision it applies, the
/// registrations installed before it and this node's identity.
#[derive(Clone, Copy)]
pub(super) struct EntitySwapContext<'s, 'r> {
    pub(super) domain: &'s DomainName,
    pub(super) revision: &'s Arc<ExecutionRevision>,
    pub(super) registrations: &'s InstalledRegistrations<'r>,
    pub(super) local_node_id: Option<&'s ClusterNodeName>,
}

/// The task that copied the branches of a unit to this node, taken from the unit's placement to be
/// replaced, with what its successor takes over from it.
struct ReplacedBranchCopies {
    task: JoinHandle<()>,
    /// Where every task that copies the unit tells a sync that it finished a round.
    copies: UnitCopies,
    shutdown: watch::Sender<bool>,
}

/// What a swap's change does to one processor it replaces or moves.
#[derive(Clone, Copy)]
pub(super) struct ProcessorChange {
    /// Whether the change replaces the processor, and with it every unit that runs here. Otherwise
    /// it moves units of it, and the units that keep their place run on.
    replaces: bool,
    /// Whether the change deletes the keys the deduplicator stored.
    purges_deduplicator: bool,
    /// Whether the change ends the state the processor's units keep, so that nothing goes on from
    /// it: a new key ends the order in which a reorderer admitted the rows it holds.
    ends_state: bool,
    /// Whether the change also resets the state of the WASM processor.
    resets_state: bool,
}

impl ProcessorChange {
    /// What `change` does to `processor`, which it replaces when `replaces`, and moves units of
    /// otherwise.
    ///
    /// The change aspects own which node-local state a change invalidates, so the swap applies that
    /// contract rather than re-deriving it per processor kind.
    pub(super) fn of(change: &EntitySwapExecution, processor: &NodeRef, replaces: bool) -> Self {
        let mut purges_deduplicator = false;
        let mut ends_state = false;
        for purge in change.state_purges.get(processor).into_iter().flatten() {
            match purge {
                nervix_models::StatePurge::DeduplicatorKeyspace => purges_deduplicator = true,
                // The rows a reorderer holds were admitted under the key this swap replaces, so
                // each branch of the previous task releases them in that key's order as it hands
                // over, before the replacement takes any input.
                nervix_models::StatePurge::ReordererBuffer => ends_state = true,
                // Each branch of the previous task cuts and reports the records that still wait in
                // it as it hands over, and leaves a saved copy without any, so the replacement
                // starts with none and there is nothing to purge.
                nervix_models::StatePurge::CorrelationBuffer => {}
                // Window, inferencer and WASM state is carried through the branch handoff rather
                // than persisted per keyspace, so their replacements start from the flushed
                // snapshot instead of a purge.
                nervix_models::StatePurge::WindowAccumulator
                | nervix_models::StatePurge::InferencerWarmState
                | nervix_models::StatePurge::WasmGuestState => {}
            }
        }
        let resets_state = processor.kind == ModelKind::WasmProcessor
            && change.dynamic_updates.iter().any(|update| {
                matches!(
                    update,
                    DynamicExecutionUpdate::WasmStateReset { processor: reset, .. }
                        if *reset == processor.identifier
                )
            });
        Self {
            replaces,
            purges_deduplicator,
            ends_state,
            resets_state,
        }
    }

    /// What becomes of `unit` of the processor, which this node runs as `installed` plans it and
    /// the swap to `revision` ends: who goes on from its state, if anybody does.
    pub(super) fn course_of(
        self,
        unit: &NodeUnitRef,
        installed: &ExecutionRevision,
        revision: &ExecutionRevision,
        local_node_id: Option<&ClusterNodeName>,
    ) -> UnitCourse {
        if self.ends_state || !revision.continues_unit_state(installed, unit) {
            return UnitCourse::Ends;
        }
        let goes_on_here = revision.nodes.get(&unit.node).is_some_and(|node| {
            Runtime::scheduled_unit_executes_locally(node, unit.unit, local_node_id)
        });
        if goes_on_here {
            UnitCourse::Replaced
        } else {
            UnitCourse::HandedOver
        }
    }
}

/// What a swap finishes only once nothing else of it can fail: deleting state that only the
/// previous execution reads, committing staged parametrizer partitions, then starting the
/// replacements of the processor units and materialized relay state tasks it stopped.
#[derive(Default)]
pub(super) struct DeferredSwapWork {
    purges: Vec<SwapStatePurge>,
    processor_units: Vec<ProcessorUnitAttach>,
    relay_state_tasks: Vec<DeferredRelayStateTask>,
}

/// Which journal step recorded a deferred materialized relay state task's placement swap.
pub(super) enum DeferredRelayStateStep {
    Rebound(EntitySwapStepIndex<ReboundNodeSwap>),
    RelayTransition(EntitySwapStepIndex<PlacementSwap>),
}

/// A materialized relay unit's replacement state task, deferred until the local swap can no longer
/// fail so it neither overwrites published holdings nor claims and forgets remote rows before
/// commit.
pub(super) struct DeferredRelayStateTask {
    pub(super) relay: RelayName,
    pub(super) unit: Unit,
    pub(super) services: Arc<RelayBoundaryServices>,
    pub(super) holding: bool,
    pub(super) state: MaterializedRelayStateOriginator,
    pub(super) parametrizer: Option<ParametrizerName>,
    pub(super) transition: Option<UnitPartitionTransition>,
    pub(super) step: DeferredRelayStateStep,
}

/// State a swap deletes because only the previous execution reads it.
enum SwapStatePurge {
    /// A deduplicator whose key changed: its keyspace holds the values of the previous key.
    Deduplicator(DeduplicatorName),
    /// A relay that is no longer materialized.
    MaterializedRelay(RelayName),
}

/// A processor unit to swap whose previous task, if it ran here, has handed its branches over, with
/// what starting its replacement takes.
pub(super) struct ProcessorUnitAttach {
    owner: NodeUnitRef,
    step: EntitySwapStepIndex<ProcessorUnitSwap>,
    had_old_task: bool,
    replacement: Option<ProcessorReplacementPlan>,
    old_spec: Arc<ParametrizedProcessorNodeSpec>,
}

/// The plans of one processor a swap replaces or moves.
struct SwappedProcessorPlans {
    /// What the revision the swap applies plans.
    desired: Arc<ParametrizedProcessorNodeSpec>,
    /// What the installed execution runs.
    installed: Arc<ParametrizedProcessorNodeSpec>,
}

/// The replacement a processor unit starts where it runs on this node.
struct ProcessorReplacementPlan {
    template: BranchTemplate,
    spec: Arc<ParametrizedProcessorNodeSpec>,
    /// Whether the unit holds only keys the previous partition count placed in it.
    holding: bool,
}

impl DeferredSwapWork {
    fn purge(&mut self, purge: SwapStatePurge) {
        self.purges.push(purge);
    }

    fn attach_later(&mut self, attach: ProcessorUnitAttach) {
        self.processor_units.push(attach);
    }

    pub(super) fn start_relay_state_later(&mut self, task: DeferredRelayStateTask) {
        self.relay_state_tasks.push(task);
    }
}

impl Runtime {
    /// A test holds or fails the swap here, where this node replaces `entity`: its previous
    /// runtime has stopped, handing over what it held, and its replacement has not started. A
    /// processor or emitter unit that ran here reaches this right after its stop. A generator or
    /// reingestor does so too, and again before its replacement starts, so a failure armed for it
    /// fails the swap at the first of the two it reaches and a pause holds the first one only.
    #[cfg(feature = "testing")]
    pub(super) async fn hold_or_fail_entity_swap(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        local_node_id: Option<&ClusterNodeName>,
    ) -> error_stack::Result<(), RuntimeError> {
        let Some(local_node_id) = local_node_id else {
            return Ok(());
        };
        self.inner
            .fault_injection
            .pause_entity_swap_while_replacing_if_armed(local_node_id, domain, entity)
            .await;
        if self
            .inner
            .fault_injection
            .entity_swap_fails_while_replacing(local_node_id, domain, entity)
        {
            return Err(Report::new(ExecutionBuildError::InjectedSwapFailure)
                .change_context(RuntimeError::build_domain_execution(domain)));
        }
        Ok(())
    }

    /// A test holds the swap here, where this node has stopped the units of the ingestor `entity`
    /// it stops. It cannot fail it: stopping an ingestor's units is all an ingestor's step does
    /// once its change has committed, and nothing after the commit fails a change.
    #[cfg(feature = "testing")]
    pub(super) async fn hold_ingestor_swap(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        local_node_id: Option<&ClusterNodeName>,
    ) {
        let Some(local_node_id) = local_node_id else {
            return;
        };
        self.inner
            .fault_injection
            .pause_entity_swap_while_replacing_if_armed(local_node_id, domain, entity)
            .await;
    }

    /// A test holds the swap here, where it has bound the placement of the reassigned `entity` to
    /// the roles the change gives this node and has done nothing else of the entity's step yet.
    #[cfg(feature = "testing")]
    pub(super) async fn hold_rebound_entity(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        local_node_id: &ClusterNodeName,
    ) {
        self.inner
            .fault_injection
            .pause_rebound_entity_if_armed(local_node_id, domain, entity)
            .await;
    }

    /// Finishes the deferred work of a swap once nothing else of it can fail. Every stored state
    /// is deleted before any state held in memory is dropped, staged parametrizer partitions are
    /// committed, and only then do deferred processor units and materialized relay state tasks
    /// start their replacements.
    pub(super) async fn complete_deferred_swap_work(
        &self,
        domain: &DomainName,
        registrations: &InstalledRegistrations<'_>,
        deferred: DeferredSwapWork,
        journal: &mut EntitySwapJournal,
    ) -> error_stack::Result<(), RuntimeError> {
        let build = || RuntimeError::build_domain_execution(domain);
        let DeferredSwapWork {
            purges,
            processor_units,
            relay_state_tasks,
        } = deferred;
        for purge in &purges {
            match purge {
                SwapStatePurge::Deduplicator(deduplicator) => self
                    .purge_stored_deduplicator_state(domain, deduplicator)
                    .change_context_lazy(build)?,
                SwapStatePurge::MaterializedRelay(relay) => self
                    .purge_stored_materialized_relay_state(domain, relay)
                    .change_context_lazy(build)?,
            }
        }
        for purge in &purges {
            match purge {
                SwapStatePurge::Deduplicator(deduplicator) => {
                    self.purge_deduplicator_state(domain, deduplicator);
                }
                SwapStatePurge::MaterializedRelay(relay) => {
                    self.purge_materialized_relay_state(domain, relay);
                }
            }
        }
        // Every fallible step of the swap has succeeded; activate staged parametrizer partitions
        // before starting deferred processor and materialized relay units that read them.
        self.commit_swapped_parametrizer_partitions(domain).await;
        for attach in processor_units {
            self.attach_processor_unit(domain, registrations, attach, journal)?;
        }
        for relay_state in relay_state_tasks {
            self.start_deferred_relay_state_task(domain, relay_state, journal);
        }
        Ok(())
    }

    /// Starts one deferred materialized relay state task after the swap passed its point of no
    /// return, registering its local consumer when the unit is not holding-only.
    fn start_deferred_relay_state_task(
        &self,
        domain: &DomainName,
        deferred: DeferredRelayStateTask,
        journal: &mut EntitySwapJournal,
    ) {
        let DeferredRelayStateTask {
            relay,
            unit,
            services,
            holding,
            state,
            parametrizer,
            transition,
            step,
        } = deferred;
        let (receiver, registered) = if holding {
            (services.dormant_unit_fan_in(AckMode::Detached, unit), None)
        } else {
            (
                services.add_local_unit_runtime_consumer(AckMode::Detached, unit),
                Some(services.clone()),
            )
        };
        let task = self.spawn_relay_state_task(
            domain,
            RelayStateTaskSpec {
                relay: relay.clone(),
                unit,
                partitioning: services.partitioning,
                state,
                parametrizer,
                receiver,
                transition,
                parked_capacity: services.owner_capacity(),
            },
        );
        if let Some(mut execution) = self.inner.executions.get_mut(domain) {
            execution
                .relay_state_tasks
                .insert(RelayUnitRef::new(relay, unit), task);
        }
        match step {
            DeferredRelayStateStep::Rebound(step) => {
                journal
                    .step(step)
                    .placement()
                    .record_state_task_started(unit, registered);
            }
            DeferredRelayStateStep::RelayTransition(step) => {
                journal
                    .step(step)
                    .record_state_task_started(unit, registered);
            }
        }
    }

    /// Replaces the task that copies the branches of a unit to this node, for every unit of
    /// `entities` whose identity `revision` replaced in place and whose copy this node keeps.
    ///
    /// A deduplicator's key, a reorderer's order and a stateful inferencer's model are part of the
    /// identity their state is kept under, and no other step of the swap reaches a node that only
    /// keeps the copy. A new key or order also gives the unit a new list of branches, which a task
    /// that follows the previous list never asks for. A new model leaves the list as it is.
    ///
    /// The new task reads the owner's whole catalog again and begins with the list this node has
    /// stored under the unit's identity. The one it may hold in memory comes from a task that the
    /// same swap started for a unit it also reassigned, and names copies the swap deleted since
    /// with the state of the previous key.
    pub(super) async fn restart_replaced_branch_copies(
        &self,
        domain: &DomainName,
        entities: &[NodeRef],
        installed: Option<&ExecutionRevision>,
        revision: &ExecutionRevision,
        local_node_id: Option<&ClusterNodeName>,
    ) {
        // A node without a name in a cluster runs the whole graph itself and copies nothing.
        let (Some(installed), Some(local_node_id)) = (installed, local_node_id) else {
            return;
        };
        for entity in entities {
            nervix_primitives::task::consume_budget().await;
            let (Some(previous), Some(node)) =
                (installed.nodes.get(entity), revision.nodes.get(entity))
            else {
                continue;
            };
            if previous.schema_fingerprint == node.schema_fingerprint
                && previous.inferencer_model == node.inferencer_model
            {
                continue;
            }
            for unit in node.units.keys() {
                nervix_primitives::task::consume_budget().await;
                let owner = NodeUnitRef::new(entity.clone(), *unit);
                let replaced = {
                    let Some(mut execution) = self.inner.executions.get_mut(domain) else {
                        return;
                    };
                    let shutdown = execution.shutdown.clone();
                    let Some(tasks) = execution.placement_tasks.get_mut(&owner) else {
                        continue;
                    };
                    let Some(task) = tasks.branch_copies.take() else {
                        continue;
                    };
                    ReplacedBranchCopies {
                        task,
                        copies: tasks.copies.clone(),
                        shutdown,
                    }
                };
                replaced.task.abort();
                replaced
                    .task
                    .join_after_shutdown("replica branch copies")
                    .await;
                // The unit's other tasks go on, and with them a sync that follows its copies.
                replaced.copies.forget_branches();
                let restarted = self
                    .restart_branch_state_replica_poll_task(
                        &replaced.shutdown,
                        domain,
                        node,
                        *unit,
                        local_node_id,
                        replaced.copies,
                    )
                    .assured(
                        "the swap published the unit's identity, and the task this replaces was \
                         placed in the unit's committed history",
                    );
                let Some(mut execution) = self.inner.executions.get_mut(domain) else {
                    if let Some(restarted) = restarted {
                        restarted.abort();
                    }
                    return;
                };
                execution
                    .placement_tasks
                    .entry(owner)
                    .or_default()
                    .branch_copies = restarted;
            }
        }
    }

    /// Replaces the relay `entity`'s materialized state runtime on this node: its state tasks and
    /// placement follow whether `revision` materializes the relay.
    pub(super) async fn swap_relay_entity(
        &self,
        context: EntitySwapContext<'_, '_>,
        entity: &NodeRef,
        journal: &mut EntitySwapJournal,
        deferred: &mut DeferredSwapWork,
    ) -> error_stack::Result<(), RuntimeError> {
        let EntitySwapContext {
            domain,
            revision,
            registrations,
            local_node_id,
        } = context;
        let build = || RuntimeError::build_domain_execution(domain);
        let activation_plan = &revision.activation;
        let relay = RelayName::from(&entity.identifier);
        let Some(desired_node) = revision.nodes.get(entity) else {
            return Err(Report::new(ExecutionBuildError::MissingDesiredNode {
                node: entity.clone(),
            })
            .change_context(build()));
        };
        let desired_materialized = desired_node.materialized_relay;
        let step = journal.record(PlacementSwap::new(entity.clone(), None));
        let (
            was_materialized,
            shutdown,
            schema,
            services,
            previous_state_task,
            previous_placement_tasks,
        ) = {
            let Some(mut execution) = self.inner.executions.get_mut(domain) else {
                return Err(Report::new(ExecutionBuildError::ExecutionUnavailable {
                    step: ExecutionStep::RelayTransition,
                })
                .change_context(build()));
            };
            let was_materialized = execution.materialized_stream_specs.contains_key(&relay);
            let Some(schema) = execution.relay_schemas.get(&relay).cloned() else {
                return Err(
                    Report::new(ExecutionBuildError::MissingRelaySchema { relay })
                        .change_context(build()),
                );
            };
            let Some(services) = execution.relay_services.get(&relay).cloned() else {
                return Err(
                    Report::new(ExecutionBuildError::MissingRelayBoundary { relay })
                        .change_context(build()),
                );
            };
            if desired_materialized {
                let spec = RuntimeMaterializedRelaySpec::new(
                    schema.arrow_schema(),
                    schema.vm_sensitivity(),
                    desired_node
                        .resolved_parametrization
                        .clone()
                        .assured("the schedule resolves every relay parametrization"),
                );
                let owners = RelayOwnerRoutes::new(desired_node.unit_execution_nodes());
                let publication =
                    self.materialized_relay_publication(domain, &relay, &spec, Some(&owners));
                execution
                    .materialized_stream_specs
                    .insert(relay.clone(), spec);
                execution
                    .materialized_stream_reads
                    .insert(relay.clone(), publication);
                execution
                    .materialized_stream_owner_nodes
                    .insert(RelayName::from(&entity.identifier), owners);
            } else {
                execution
                    .materialized_stream_specs
                    .remove(&RelayName::from(&entity.identifier));
                execution
                    .materialized_stream_owner_nodes
                    .remove(&RelayName::from(&entity.identifier));
                execution.materialized_stream_reads.remove(&relay);
            }
            let previous_state_tasks = execution.take_relay_state_tasks(&relay);
            (
                was_materialized,
                execution.shutdown.clone(),
                schema,
                services,
                previous_state_tasks,
                {
                    let keys = execution
                        .placement_tasks
                        .keys()
                        .filter(|owner| owner.node == *entity)
                        .cloned()
                        .collect::<Vec<_>>();
                    keys.into_iter()
                        .filter_map(|owner| execution.placement_tasks.remove(&owner))
                        .collect::<Vec<_>>()
                },
            )
        };

        // Every previous task ends, even after one fails as it stops: each is waited for until it
        // has ended, and a restore starts each of them again.
        let mut stop_failure = None;
        for task in previous_state_task {
            let unit = task.unit;
            let stopped = task.stop(self.graceful_task_stop()).await;
            let withdrawn = registrations.counts(&relay, entity, Some(unit));
            if withdrawn {
                services.remove_local_unit_runtime_consumer(AckMode::Detached, unit);
            }
            journal
                .step(step)
                .record_state_task_stopped(unit, withdrawn);
            if let Err(error) = stopped
                && stop_failure.is_none()
            {
                stop_failure = Some(error);
            }
        }
        if !previous_placement_tasks.is_empty() {
            journal.step(step).record_aborted();
        }
        for previous in previous_placement_tasks {
            nervix_primitives::task::consume_budget().await;
            previous.abort().await;
        }
        if let Some(error) = stop_failure {
            return Err(error
                .change_context(ExecutionBuildError::StopRelayStateTask {
                    relay: relay.clone(),
                })
                .change_context(build()));
        }
        #[cfg(feature = "testing")]
        self.hold_or_fail_entity_swap(domain, entity, local_node_id)
            .await?;

        if desired_materialized {
            let Some(local_node) = local_node_id else {
                return Err(Report::new(ExecutionBuildError::LocalNodeUnknown { relay })
                    .change_context(build()));
            };
            let mut placement = self
                .build_scheduled_node_placement(
                    domain,
                    &shutdown,
                    desired_node,
                    local_node,
                    Some(PlacedNodeState::MaterializedRelay(schema.arrow_schema())),
                    None,
                )
                .change_context_lazy(build)?;
            // Every local unit must have its state before any task starts, so a placement that
            // lacks one leaves no task of it running.
            let mut states = Vec::new();
            let mut complete = true;
            for unit in desired_node.units_executing_on(local_node) {
                match placement.materialized_states.remove(&unit) {
                    Some(state) => states.push((unit, state)),
                    None => {
                        complete = false;
                        break;
                    }
                }
            }
            if !complete {
                for (_, tasks) in placement.tasks {
                    nervix_primitives::task::consume_budget().await;
                    tasks.abort().await;
                }
                return Err(
                    Report::new(ExecutionBuildError::MissingMaterializedState { relay })
                        .change_context(build()),
                );
            }
            let parametrizer = activation_plan
                .relays
                .get(&relay)
                .verified("the domain plan covers every scheduled relay")
                .parametrization
                .parametrizer()
                .cloned();
            if let Some(mut execution) = self.inner.executions.get_mut(domain) {
                for (unit, tasks) in placement.tasks {
                    execution
                        .placement_tasks
                        .insert(NodeUnitRef::new(entity.clone(), unit), tasks);
                    journal.step(step).record_installed(unit);
                }
            }
            for (unit, state) in states {
                deferred.start_relay_state_later(DeferredRelayStateTask {
                    relay: relay.clone(),
                    unit,
                    services: services.clone(),
                    holding: desired_node.is_holding_unit(unit),
                    state,
                    parametrizer: parametrizer.clone(),
                    transition: UnitPartitionTransition::of(desired_node, unit),
                    step: DeferredRelayStateStep::RelayTransition(step),
                });
            }
        }
        if was_materialized && !desired_materialized {
            deferred.purge(SwapStatePurge::MaterializedRelay(relay));
        }
        Ok(())
    }

    /// Stops every local unit of the ingestor `entity` and prepares a replacement that requires
    /// the previous input's retirement, without touching what the previous input keeps at its
    /// broker: the swap retires that only once it can no longer be undone, so a failed swap
    /// starts the previous ingestor again on it. The swap starts no unit: an ingestor is a source,
    /// and the revision's activation starts the units `revision` plans for this node once every
    /// node has prepared it, so no unit runs on two nodes at once and a unit that moved here
    /// starts only once this node holds what it reads from, such as its Kafka DOMAIN offsets.
    pub(super) async fn swap_ingestor_entity(
        &self,
        context: EntitySwapContext<'_, '_>,
        entity: &NodeRef,
        retiring_ingestors: &mut BTreeMap<IngestorName, RetiringIngestorInput>,
        journal: &mut EntitySwapJournal,
    ) -> error_stack::Result<(), RuntimeError> {
        let domain = context.domain;
        let build = || RuntimeError::build_domain_execution(domain);
        if !context.revision.nodes.contains_key(entity) {
            return Err(Report::new(ExecutionBuildError::MissingDesiredNode {
                node: entity.clone(),
            })
            .change_context(build()));
        }
        let ingestor = IngestorName::from(&entity.identifier);
        let step = journal.record(IngestorSwap::new(ingestor.clone()));
        for unit in self.running_ingestor_units(domain, &ingestor) {
            nervix_primitives::task::consume_budget().await;
            self.keep_ingestor_listener(context.revision, &ingestor, unit, context.local_node_id);
            let route_stop = Self::ingestor_swap_route_stop(
                context.revision,
                &ingestor,
                unit,
                context.local_node_id,
            );
            self.stop_ingestor_unit(domain, &ingestor, unit, route_stop)
                .await
                .change_context_lazy(build)?;
            journal.step(step).record_stopped(unit);
        }
        if let Some(retirement) = retiring_ingestors.get(&ingestor) {
            Box::pin(self.prepare_ingestor_replacement(retirement)).await?;
        }
        #[cfg(feature = "testing")]
        self.hold_ingestor_swap(domain, entity, context.local_node_id)
            .await;
        Ok(())
    }

    /// Stops the reingestor `entity` where this node runs it, recording the stop in `journal` so a
    /// swap that fails afterwards starts it again. A reingestor `revision` does not plan, or the
    /// installed execution lacks, fails the swap before anything of it stops.
    ///
    /// Its tasks drain the input they already received and flush their output into its routes,
    /// and its routes finish their deliveries, with no limit of their own. The swap has already
    /// held the reingestor's input relays, so nothing new reaches it, and holds none of the relays
    /// it delivers into: it goes through its stops and holds upstream first.
    pub(super) async fn stop_swapped_reingestor(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        revision: &ExecutionRevision,
        local_node_id: Option<&ClusterNodeName>,
        journal: &mut EntitySwapJournal,
    ) -> error_stack::Result<(), RuntimeError> {
        let build = || RuntimeError::build_domain_execution(domain);
        let reingestor = ReingestorName::from(&entity.identifier);
        if revision.entrypoints.reingestor(&reingestor).is_none() {
            return Err(Report::new(ExecutionBuildError::MissingDesiredNode {
                node: entity.clone(),
            })
            .change_context(build()));
        }
        /// What the outgoing reingestor left behind, taken out while the execution is
        /// borrowed so the tasks below are awaited without holding that borrow.
        struct RetiredReingestor {
            tasks: Vec<ReingestorTask>,
            entrypoints: Vec<Arc<IngestorRouteRuntime>>,
        }

        let step = journal.record(ReingestorSwap::new(entity.clone()));
        let RetiredReingestor {
            tasks: old_tasks,
            entrypoints: old_entrypoints,
        } = {
            let Some(mut execution) = self.inner.executions.get_mut(domain) else {
                return Err(Report::new(ExecutionBuildError::ExecutionUnavailable {
                    step: ExecutionStep::ReingestorSwap,
                })
                .change_context(build()));
            };
            let Some(old_plan) = execution
                .revision
                .entrypoints
                .reingestor(&reingestor)
                .cloned()
            else {
                return Err(Report::new(ExecutionBuildError::MissingInstalledNode {
                    node: entity.clone(),
                })
                .change_context(build()));
            };
            let old_tasks = execution
                .reingestor_tasks
                .remove(entity)
                .unwrap_or_default();
            let old_entrypoints = execution
                .parametrized_entrypoints
                .remove(&entity.identifier)
                .unwrap_or_default();
            if !old_tasks.is_empty() || !old_entrypoints.is_empty() {
                journal.step(step).record_previous_stopped();
            }
            // The swap repartitions a relay only once it holds every one of its relays, so the
            // consumer each task registered still counts in the current services of its input
            // relay.
            if !old_tasks.is_empty() {
                for input in &old_plan.inputs {
                    if let Some(services) = execution.relay_services.get(&input.relay) {
                        services.remove_local_runtime_consumer(old_plan.mode);
                        journal.step(step).record_withdrawn(input.relay.clone());
                    }
                }
            }
            RetiredReingestor {
                tasks: old_tasks,
                entrypoints: old_entrypoints,
            }
        };
        let route_stop = Self::reingestor_swap_route_stop(revision, entity, local_node_id);
        // A route that waits for the owner of a branch's partition holds up the task that feeds it,
        // so each route learns of its stop first.
        for route in &old_entrypoints {
            route.begin_stop(route_stop);
        }
        // The tasks end first: what they flush goes to the routes, which finish it afterwards.
        for task in old_tasks {
            nervix_primitives::task::consume_budget().await;
            task.stop().await;
        }
        for runtime in old_entrypoints {
            nervix_primitives::task::consume_budget().await;
            runtime.stop(route_stop).await;
        }
        Ok(())
    }

    /// Starts the tasks and parametrized entrypoints `revision` plans for the reingestor `entity`,
    /// where this node runs it. The swap stopped the previous reingestor in its stop order.
    pub(super) async fn swap_reingestor_entity(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        revision: &Arc<ExecutionRevision>,
        local_node_id: Option<&ClusterNodeName>,
        journal: &mut EntitySwapJournal,
    ) -> error_stack::Result<(), RuntimeError> {
        let build = || RuntimeError::build_domain_execution(domain);
        let entrypoints = &revision.entrypoints;
        let reingestor = ReingestorName::from(&entity.identifier);
        let Some(desired_plan) = entrypoints.reingestor(&reingestor).cloned() else {
            return Err(Report::new(ExecutionBuildError::MissingDesiredNode {
                node: entity.clone(),
            })
            .change_context(build()));
        };
        let reingestor_swap_unavailable = || {
            Report::new(ExecutionBuildError::ExecutionUnavailable {
                step: ExecutionStep::ReingestorSwap,
            })
            .change_context(build())
        };
        let desired_node = revision
            .nodes
            .get(entity)
            .assured("the entrypoint plans were decided from this same schedule");
        let step = journal.record(ReingestorSwap::new(entity.clone()));
        #[cfg(feature = "testing")]
        self.hold_or_fail_entity_swap(domain, entity, local_node_id)
            .await?;

        if Self::scheduled_node_executes_locally(desired_node, local_node_id) {
            let (routing, shutdown) = {
                let Some(execution) = self.inner.executions.get(domain) else {
                    return Err(reingestor_swap_unavailable());
                };
                (execution.routing.staged(), execution.shutdown.clone())
            };
            let mut inputs = Vec::with_capacity(desired_plan.inputs.len());
            let mut registered = Vec::with_capacity(desired_plan.inputs.len());
            for input in &desired_plan.inputs {
                let Some(services) = routing.relay_services.get(&input.relay) else {
                    return Err(Report::new(ExecutionBuildError::MissingRelayBoundary {
                        relay: input.relay.clone(),
                    })
                    .change_context(build()));
                };
                registered.push(services.clone());
                inputs.push(PlannedReingestorInput {
                    plan: desired_plan.clone(),
                    input: input.clone(),
                    consumer: ReingestorInputConsumer::Deferred(services.clone()),
                });
            }
            let runtimes = self
                .start_reingestor_runtimes(
                    ExecutionBuildDeps::from_routing(domain, &routing, self.inner.vm_settings),
                    &shutdown,
                    RelayRuntimeHandles {
                        services: &routing.relay_services,
                    },
                    inputs,
                )
                .change_context(ExecutionBuildError::StartReingestors)
                .change_context_lazy(build)?;
            journal
                .step(step)
                .record_replacement(desired_plan.mode, registered);
            let Some(mut execution) = self.inner.executions.get_mut(domain) else {
                return Err(reingestor_swap_unavailable());
            };
            execution
                .parametrized_entrypoints
                .extend(runtimes.parametrized_entrypoints);
            execution.reingestor_tasks.extend(runtimes.tasks);
        }
        Ok(())
    }

    /// Stops the task of each unit of the generator `entity` the swap replaces, where it runs on
    /// this node, recording each stop in `journal` so a swap that fails afterwards starts the unit
    /// again.
    ///
    /// The swap stops the generators it replaces before it holds any relay, so each task finishes
    /// the occurrence in hand and flushes what its routes buffered into relays nobody holds, with
    /// no limit of its own.
    pub(super) async fn stop_swapped_generator_units(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        revision: &ExecutionRevision,
        replace_all: bool,
        local_node_id: Option<&ClusterNodeName>,
        journal: &mut EntitySwapJournal,
    ) -> error_stack::Result<(), RuntimeError> {
        let units =
            self.processor_units_to_swap(domain, entity, revision, replace_all, local_node_id);
        for unit in units {
            nervix_primitives::task::consume_budget().await;
            let owner = NodeUnitRef::new(entity.clone(), unit);
            let old_task = {
                let Some(mut execution) = self.inner.executions.get_mut(domain) else {
                    return Err(Report::new(ExecutionBuildError::ExecutionUnavailable {
                        step: ExecutionStep::GeneratorSwap,
                    })
                    .change_context(RuntimeError::build_domain_execution(domain)));
                };
                execution.generator_tasks.remove(&owner)
            };
            let Some(task) = old_task else {
                continue;
            };
            let step = journal.record(GeneratorUnitSwap::new(owner));
            journal.step(step).record_previous_stopped();
            task.stop().await;
            #[cfg(feature = "testing")]
            self.hold_or_fail_entity_swap(domain, entity, local_node_id)
                .await?;
        }
        Ok(())
    }

    /// Starts the task `revision` plans for each unit of the generator `entity` to swap, where
    /// the unit runs on this node. The swap stopped each previous task before it held any relay.
    pub(super) async fn swap_generator_entity(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        revision: &Arc<ExecutionRevision>,
        replace_all: bool,
        local_node_id: Option<&ClusterNodeName>,
        journal: &mut EntitySwapJournal,
    ) -> error_stack::Result<(), RuntimeError> {
        let build = || RuntimeError::build_domain_execution(domain);
        let resource_plans = &revision.resources;
        let name = GeneratorName::from(&entity.identifier);
        let Some(generator) = resource_plans.generators.get(&name) else {
            return Err(Report::new(ExecutionBuildError::MissingDesiredNode {
                node: entity.clone(),
            })
            .change_context(build()));
        };
        let generator_swap_unavailable = || {
            Report::new(ExecutionBuildError::ExecutionUnavailable {
                step: ExecutionStep::GeneratorSwap,
            })
            .change_context(build())
        };
        let units =
            self.processor_units_to_swap(domain, entity, revision, replace_all, local_node_id);
        let mut shared_spec: Option<GeneratorTaskSpec> = None;
        let mut units = units.into_iter().peekable();
        while let Some(unit) = units.next() {
            nervix_primitives::task::consume_budget().await;
            let owner = NodeUnitRef::new(entity.clone(), unit);
            let step = journal.record(GeneratorUnitSwap::new(owner.clone()));
            #[cfg(feature = "testing")]
            self.hold_or_fail_entity_swap(domain, entity, local_node_id)
                .await?;

            if generator.assignment.unit_executes_on(unit, local_node_id) {
                let (shutdown, spec) = {
                    let Some(execution) = self.inner.executions.get(domain) else {
                        return Err(generator_swap_unavailable());
                    };
                    if shared_spec.is_none() {
                        shared_spec = Some(
                            GeneratorTaskSpec::bind(
                                domain,
                                generator,
                                unit,
                                &execution.relay_services,
                                &execution.udfs,
                                self.inner.vm_settings,
                            )
                            .change_context_lazy(build)?,
                        );
                    }
                    // Programs are compiled once for this logical generator. Move the
                    // final specification, keeping the single-unit path free of clones.
                    let mut spec = if units.peek().is_some() {
                        shared_spec
                            .as_ref()
                            .verified("the specification was bound above")
                            .clone()
                    } else {
                        shared_spec
                            .take()
                            .verified("the specification was bound above")
                    };
                    spec.unit = unit;
                    (execution.shutdown.clone(), spec)
                };
                let task = self
                    .spawn_generator_task(domain, &shutdown, spec)
                    .change_context_lazy(build)?;
                let Some(mut execution) = self.inner.executions.get_mut(domain) else {
                    return Err(generator_swap_unavailable());
                };
                execution.generator_tasks.insert(owner, task);
                journal.step(step).record_replacement_started();
            }
        }
        Ok(())
    }

    /// The units of the processor or emitter `entity` to swap whose task runs on this node: those
    /// the swap stops.
    pub(super) fn running_units_to_swap(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        revision: &ExecutionRevision,
        replace_all: bool,
        local_node_id: Option<&ClusterNodeName>,
    ) -> Vec<Unit> {
        let units =
            self.processor_units_to_swap(domain, entity, revision, replace_all, local_node_id);
        let Some(execution) = self.inner.executions.get(domain) else {
            return Vec::new();
        };
        let mut running = Vec::with_capacity(units.len());
        for unit in units {
            let owner = NodeUnitRef::new(entity.clone(), unit);
            let runs_here = match entity.kind {
                ModelKind::Emitter => execution.emitter_tasks.contains_key(&owner),
                _ => execution.node_tasks.contains_key(&owner),
            };
            if runs_here {
                running.push(unit);
            }
        }
        running
    }

    /// Stops the task of each unit of the processor `entity` to swap where it runs on this node,
    /// recording the stop and the branches the task handed over in `journal`: the unit's
    /// replacement takes them from there, and a swap that fails afterwards starts the previous task
    /// again with them. A processor `revision` does not plan, or the installed execution lacks,
    /// fails the swap before anything of it stops.
    ///
    /// Every branch flushes what it holds into the processor's outputs as it hands over, with no
    /// limit of its own. The swap has already held the processor's input relays, so nothing new
    /// reaches it, and holds no relay its rows can reach. A processor whose rows reach one the swap
    /// is going to hold stops before that hold, once the swap has had it empty, and every other one
    /// where the swap replaces it. A unit that has already stopped stays as `journal` has it.
    ///
    /// The unit learns what becomes of it right before that, since its last flush sends only what
    /// nobody after it sends. A unit that is replaced here hears it for the first time then, so it
    /// sends what falls due for as long as it serves.
    pub(super) async fn stop_swapped_processor(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        revision: &ExecutionRevision,
        change: ProcessorChange,
        local_node_id: Option<&ClusterNodeName>,
        journal: &mut EntitySwapJournal,
    ) -> error_stack::Result<(), RuntimeError> {
        let build = || RuntimeError::build_domain_execution(domain);
        self.swapped_processor_plans(domain, entity, revision)?;
        for unit in
            self.running_units_to_swap(domain, entity, revision, change.replaces, local_node_id)
        {
            nervix_primitives::task::consume_budget().await;
            let owner = NodeUnitRef::new(entity.clone(), unit);
            let course;
            let previous_plan;
            let old_task = {
                let Some(mut execution) = self.inner.executions.get_mut(domain) else {
                    return Err(Report::new(ExecutionBuildError::ExecutionUnavailable {
                        step: ExecutionStep::ProcessorSwap,
                    })
                    .change_context(build()));
                };
                course = change.course_of(&owner, &execution.revision, revision, local_node_id);
                previous_plan = execution.routing.processor_plans.get(&owner).cloned();
                execution.node_tasks.remove(&owner)
            };
            let Some(old_task) = old_task else {
                continue;
            };
            let step = journal.record_stopped_processor(owner);
            journal.step(step).record_previous(previous_plan);
            old_task.put_on_course(course);
            let handoffs = old_task
                .handoff()
                .await
                .change_context_lazy(|| ExecutionBuildError::ProcessorHandoff {
                    node: entity.clone(),
                })
                .change_context_lazy(build)?;
            journal.step(step).record_handoffs(handoffs);
            #[cfg(feature = "testing")]
            self.hold_or_fail_entity_swap(domain, entity, local_node_id)
                .await?;
        }
        Ok(())
    }

    /// The plan `revision` has for the processor `entity` and the one the installed execution has.
    fn swapped_processor_plans(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        revision: &ExecutionRevision,
    ) -> error_stack::Result<SwappedProcessorPlans, RuntimeError> {
        let build = || RuntimeError::build_domain_execution(domain);
        let desired = match revision.nodes.get(entity) {
            Some(_) => revision
                .processors
                .processor(entity.kind, &entity.identifier)
                .cloned(),
            None => None,
        };
        let Some(desired) = desired else {
            return Err(Report::new(ExecutionBuildError::MissingDesiredNode {
                node: entity.clone(),
            })
            .change_context(build()));
        };
        let installed = {
            let Some(execution) = self.inner.executions.get(domain) else {
                return Err(Report::new(ExecutionBuildError::ExecutionUnavailable {
                    step: ExecutionStep::ProcessorSwap,
                })
                .change_context(build()));
            };
            execution
                .revision
                .processors
                .processor(entity.kind, &entity.identifier)
                .cloned()
        };
        let Some(installed) = installed else {
            return Err(Report::new(ExecutionBuildError::MissingInstalledNode {
                node: entity.clone(),
            })
            .change_context(build()));
        };
        Ok(SwappedProcessorPlans { desired, installed })
    }

    /// Plans the replacement of each unit of the processor `entity` to swap where `revision` runs
    /// it on this node, once every previous task of it here has stopped: before the swap held the
    /// relays its rows reach, or now where they reach none of those. `journal` keeps the branches
    /// each task handed over.
    ///
    /// The replacements start with the swap's last step. A replacement that runs can write into a
    /// relay the swap holds, for example once a timer of a branch it took over fires, and a swap
    /// that failed after that would wait for the replacement while the replacement waited for the
    /// swap's hold. Only a WASM processor whose state the same change resets starts here: its
    /// running units apply the reset, which is part of the swap.
    pub(super) async fn swap_processor_entity(
        &self,
        context: EntitySwapContext<'_, '_>,
        entity: &NodeRef,
        change: ProcessorChange,
        journal: &mut EntitySwapJournal,
        deferred: &mut DeferredSwapWork,
    ) -> error_stack::Result<(), RuntimeError> {
        let EntitySwapContext {
            domain,
            revision,
            registrations,
            local_node_id,
        } = context;
        let build = || RuntimeError::build_domain_execution(domain);
        self.stop_swapped_processor(domain, entity, revision, change, local_node_id, journal)
            .await?;
        let processor_swap_unavailable = || {
            Report::new(ExecutionBuildError::ExecutionUnavailable {
                step: ExecutionStep::ProcessorSwap,
            })
            .change_context(build())
        };
        let SwappedProcessorPlans {
            desired: desired_spec,
            installed: old_spec,
        } = self.swapped_processor_plans(domain, entity, revision)?;
        let desired_node = revision
            .nodes
            .get(entity)
            .verified("the plans above are those of a node the revision has");
        // A purge deletes state the previous task reads, so it waits until nothing else of the
        // swap can fail, and the replacements start only after it.
        if change.purges_deduplicator {
            deferred.purge(SwapStatePurge::Deduplicator(DeduplicatorName::from(
                &entity.identifier,
            )));
        }

        let units =
            self.processor_units_to_swap(domain, entity, revision, change.replaces, local_node_id);
        for unit in units {
            nervix_primitives::task::consume_budget().await;
            let owner = NodeUnitRef::new(entity.clone(), unit);
            let executes_locally =
                Self::scheduled_unit_executes_locally(desired_node, unit, local_node_id);
            let published_plan = if executes_locally {
                Some(
                    self.bind_installed_processor_plan(domain, &desired_spec, revision, unit)
                        .await?,
                )
            } else {
                None
            };
            // Every input of the replacement must have its relay boundary before the swap's last
            // step, so starting the replacement cannot fail then.
            if executes_locally {
                let mut missing_boundary = None;
                {
                    let Some(execution) = self.inner.executions.get(domain) else {
                        return Err(processor_swap_unavailable());
                    };
                    for relay in &desired_spec.spec.input_relays {
                        if !execution.relay_services.contains_key(relay) {
                            missing_boundary = Some(relay.clone());
                            break;
                        }
                    }
                }
                if let Some(relay) = missing_boundary {
                    return Err(
                        Report::new(ExecutionBuildError::MissingRelayBoundary { relay })
                            .change_context(build()),
                    );
                }
            }
            let stopped = journal.stopped_processor(&owner);
            let step = match stopped {
                Some(step) => step,
                None => journal.record(ProcessorUnitSwap::new(owner.clone())),
            };
            #[cfg(feature = "testing")]
            if stopped.is_none() && executes_locally {
                self.hold_or_fail_entity_swap(domain, entity, local_node_id)
                    .await?;
            }

            {
                let Some(mut execution) = self.inner.executions.get_mut(domain) else {
                    return Err(processor_swap_unavailable());
                };
                // Staged only: a failed swap discards it with the rest of the routing it staged.
                match published_plan.as_ref() {
                    Some(published_plan) => {
                        execution
                            .routing
                            .processor_plans
                            .insert(owner.clone(), published_plan.clone());
                    }
                    None => {
                        execution.routing.processor_plans.remove(&owner);
                    }
                }
            }
            let replacement = published_plan.map(|published_plan| ProcessorReplacementPlan {
                template: published_plan.template.as_ref().clone(),
                spec: desired_spec.clone(),
                // A unit holding only keys the previous count placed in it takes no input.
                holding: desired_node.is_holding_unit(unit),
            });
            let attach = ProcessorUnitAttach {
                owner,
                step,
                had_old_task: stopped.is_some(),
                replacement,
                old_spec: old_spec.clone(),
            };
            if change.resets_state {
                self.attach_processor_unit(domain, registrations, attach, journal)?;
            } else {
                deferred.attach_later(attach);
            }
        }
        Ok(())
    }

    /// Starts the replacement of a processor unit whose previous task handed its branches over:
    /// the unit's input registrations move to the replacement, which takes those branches.
    pub(super) fn attach_processor_unit(
        &self,
        domain: &DomainName,
        registrations: &InstalledRegistrations<'_>,
        attach: ProcessorUnitAttach,
        journal: &mut EntitySwapJournal,
    ) -> error_stack::Result<(), RuntimeError> {
        let build = || RuntimeError::build_domain_execution(domain);
        let ProcessorUnitAttach {
            owner,
            step,
            had_old_task,
            replacement,
            old_spec,
        } = attach;
        let course = self.starting_unit_course(domain, owner.node.kind);
        let Some(mut execution) = self.inner.executions.get_mut(domain) else {
            return Err(Report::new(ExecutionBuildError::ExecutionUnavailable {
                step: ExecutionStep::ProcessorSwap,
            })
            .change_context(build()));
        };
        let replacement = match replacement {
            Some(plan) => {
                let mut boundaries = Vec::with_capacity(plan.spec.spec.input_relays.len());
                for relay in &plan.spec.spec.input_relays {
                    let Some(services) = execution.relay_services.get(relay) else {
                        return Err(Report::new(ExecutionBuildError::MissingRelayBoundary {
                            relay: relay.clone(),
                        })
                        .change_context(build()));
                    };
                    boundaries.push((relay.clone(), services.clone()));
                }
                Some((plan, boundaries))
            }
            None => None,
        };
        let unit_swap = journal.step(step);
        if had_old_task {
            for relay in &old_spec.spec.input_relays {
                if let Some(services) = execution.relay_services.get(relay)
                    && registrations.counts(relay, &owner.node, Some(owner.unit))
                {
                    services.remove_local_unit_runtime_consumer(old_spec.spec.mode, owner.unit);
                    unit_swap.record_withdrawn(relay.clone());
                }
            }
        }
        let Some((plan, boundaries)) = replacement else {
            return Ok(());
        };
        let mode = plan.spec.spec.mode;
        let mut inputs = Vec::with_capacity(boundaries.len());
        let mut registered = Vec::with_capacity(boundaries.len());
        for (relay, services) in boundaries {
            let input = if plan.holding {
                services.dormant_unit_fan_in(mode, owner.unit)
            } else {
                let input = services.add_local_unit_runtime_consumer(mode, owner.unit);
                registered.push(services);
                input
            };
            inputs.push((relay, input));
        }
        let task = spawn_processor_node_runtime_with_handoffs(
            ProcessorRuntimeContext::on_course(self.clone(), domain.clone(), course),
            &execution.shutdown,
            plan.template,
            inputs,
            unit_swap.take_handoffs(),
            self.inner.branch_expiration_scan_interval,
        );
        execution.node_tasks.insert(owner, task);
        unit_swap.record_replacement(mode, registered);
        Ok(())
    }
}
