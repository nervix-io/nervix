//! Rebuilding running and passive domain executions from typed activation decisions.
//!
//! Layer: data plane.
//! - **Owns.** Binding a domain's relay surfaces, programs and tasks during rebuild and recovery.
//! - **Depends on.** Typed registry plans, runtime capabilities and installed resources.
//! - **Must not know.** Plexus parsing, transaction decisions or connector internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "domain activation and recovery install complete retained execution surfaces"
    )
)]

use error_stack::ResultExt as _;
use nervix_primitives::collections::dash_map::Entry;

use super::{
    emitter_supervision::EmitterInput, partition_claims::UnitPartitionTransition,
    relay_repartition::relay_transitions, runtime_lifecycle::ExecutionRoutes,
    signaling_protocols::DomainSignalingProtocols, state_change::StateChangeCounters, *,
};
use crate::{emitter_execution_plan::EmitterInputUnits, registry::PlannedEndpoint};

/// One locally placed emitter unit a rebuild starts, with the relay consumers it reads.
struct EmitterSpec {
    emitter: EmitterExecutionPlan,
    unit: Unit,
    inputs: Vec<EmitterInput>,
}

pub(super) struct ActivatedDomainSurfaces {
    pub(super) codecs: HashMap<CodecName, Arc<CompiledCodec>>,
    pub(super) signaling_protocols: DomainSignalingProtocols,
    pub(super) endpoint_routes: HashMap<EndpointName, EndpointRoute>,
}

/// What an execution that takes a revision in place declares for its endpoints from then on, beside
/// the signaling protocols that the domain's connections open with.
pub(super) struct CurrentDomainEndpoints {
    pub(super) routes: HashMap<EndpointName, EndpointRoute>,
    pub(super) signaling_protocols: DomainSignalingProtocols,
}

/// The endpoint routes a rebuild keeps published from the stop of the domain's execution on, for the
/// revision that installs its next execution to replace. A rebuild that ends without that
/// installation withdraws them as the stop would have, ending every lifetime still bound to them.
struct KeptDomainRoutes<'a> {
    runtime: &'a Runtime,
    domain: &'a DomainName,
    replaced: bool,
}

impl KeptDomainRoutes<'_> {
    /// The rebuild installs the domain's next execution, whose revision replaces `kept`.
    fn replace(kept: Option<Self>) {
        if let Some(mut kept) = kept {
            kept.replaced = true;
        }
    }
}

impl Drop for KeptDomainRoutes<'_> {
    fn drop(&mut self) {
        if !self.replaced {
            self.runtime
                .inner
                .endpoint_intake_routes
                .withdraw_domain(self.domain);
        }
    }
}

impl Runtime {
    #[cfg(test)]
    pub(in crate::runtime) async fn rebuild_domain_from_schedule(
        &self,
        local_node_id: &ClusterNodeName,
        domain: &DomainName,
        scheduled: Option<ScheduledDomain>,
        start_ingestors: bool,
    ) -> error_stack::Result<(), RuntimeError> {
        let revision = scheduled
            .as_ref()
            .map(ExecutionRevision::from_scheduled)
            .transpose()
            .change_context(RuntimeError::PlanScheduleRevision)?;
        self.rebuild_domain_from_revision(local_node_id, domain, revision, start_ingestors)
            .await
    }

    #[cfg(test)]
    pub(in crate::runtime) async fn build_passive_execution_from_schedule(
        &self,
        domain: &DomainName,
        scheduled: &ScheduledDomain,
    ) -> error_stack::Result<DomainExecution, RuntimeError> {
        let revision = ExecutionRevision::from_scheduled(scheduled)
            .change_context(RuntimeError::PlanScheduleRevision)?;
        self.install_state_identities(&revision);
        self.build_passive_execution_from_revision(domain, revision)
            .await
    }

    /// Bind pinned resources and compile the codec and endpoint surfaces selected by one pure
    /// domain decision. Both running and passive builds use this exact installation path.
    pub(super) async fn activate_domain_surfaces(
        &self,
        domain: &DomainName,
        plan: &DomainActivationPlan,
    ) -> error_stack::Result<ActivatedDomainSurfaces, RuntimeError> {
        let mut signaling_protocols = DomainSignalingProtocols::default();
        for protocol in plan.signaling_protocols.values() {
            let compiled = Box::pin(self.compile_signaling_protocol(domain, protocol)).await?;
            signaling_protocols.install(protocol.clone(), compiled);
        }

        let mut codecs = HashMap::new();
        for codec in plan.codecs.values() {
            let compiled = Box::pin(self.compile_domain_codec(domain, codec)).await?;
            codecs.insert(codec.name.clone(), compiled);
        }

        let mut endpoint_routes = HashMap::new();
        for endpoint in plan.endpoints.values() {
            let route = self
                .prepare_endpoint_route(domain, endpoint, &signaling_protocols)
                .assured("the domain plan resolved each endpoint signaling protocol");
            endpoint_routes.insert(endpoint.name.clone(), route);
        }

        Ok(ActivatedDomainSurfaces {
            codecs,
            signaling_protocols,
            endpoint_routes,
        })
    }

    /// What the endpoints of `revision` declare for the execution of `domain` that takes it in
    /// place. An endpoint declared or dropped by itself changes no node that runs, so no rebuild
    /// brings the execution's declarations up to date.
    ///
    /// The execution keeps each protocol it compiled from the same plan. One that only a newly
    /// declared endpoint names is compiled here. That never fails the revision, which is committed:
    /// an endpoint whose protocol this node cannot compile is reported and declares nothing until
    /// the ingestor that reads it is installed.
    pub(super) async fn current_domain_endpoints(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
    ) -> CurrentDomainEndpoints {
        let plan = &revision.activation;
        let mut signaling_protocols = DomainSignalingProtocols::default();
        for planned in plan.signaling_protocols.values() {
            if let Some(compiled) = self.installed_signaling_protocol(domain, planned) {
                signaling_protocols.install(planned.clone(), compiled);
            }
        }
        let mut routes = HashMap::new();
        for endpoint in plan.endpoints.values() {
            nervix_primitives::task::consume_budget().await;
            if let Some(name) = endpoint.kind.signaling_protocol()
                && signaling_protocols.installed(name).is_none()
                && let Some(planned) = plan.signaling_protocols.get(name)
            {
                match Box::pin(self.compile_signaling_protocol(domain, planned)).await {
                    Ok(compiled) => signaling_protocols.install(planned.clone(), compiled),
                    Err(error) => {
                        warn!(
                            domain = domain.as_str(),
                            endpoint = endpoint.name.as_str(),
                            signaling_protocol = name.as_str(),
                            error = %format_args!("{error:#}"),
                            "an endpoint is not published because its signaling protocol does not \
                             compile on this node"
                        );
                    }
                }
            }
            let route = self.prepare_endpoint_route(domain, endpoint, &signaling_protocols);
            if let Some(route) = route {
                routes.insert(endpoint.name.clone(), route);
            }
        }
        CurrentDomainEndpoints {
            routes,
            signaling_protocols,
        }
    }

    /// Resolves a declaration while keeping its installed registry across revisions of a running
    /// domain.
    fn prepare_endpoint_route(
        &self,
        domain: &DomainName,
        endpoint: &PlannedEndpoint,
        protocols: &DomainSignalingProtocols,
    ) -> Option<EndpointRoute> {
        let previous_registry = if let nervix_models::EndpointKind::Prometheus = endpoint.kind
            && let Some(execution) = self.inner.executions.get(domain)
            && !execution.passive_only
            && let Some(route) = execution.endpoint_routes.get(&endpoint.name)
        {
            route.kind.prometheus_registry().cloned()
        } else {
            None
        };
        EndpointRoute::declared(endpoint, protocols, previous_registry)
    }

    /// The fan-out of `relay`, kept across rebuilds so buffered batches and attached consumers
    /// survive them. Its session subscribers are closed when the relay's rows change definition.
    pub(in crate::runtime) async fn relay_boundary_fanout_with_capacity(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        capacity: NonZeroUsize,
        definition: RelaySubscriptionDefinition,
    ) -> RelayBoundaryFanout {
        let use_branch_collapse = definition.is_parametrized();
        let key = DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay.clone());
        let existing = self
            .inner
            .relay_boundary_fanouts
            .get(&key)
            .map(|fanout| fanout.clone());
        if let Some(fanout) = existing {
            if fanout.uses_branch_collapse() == use_branch_collapse {
                fanout.set_capacity(capacity);
                fanout.subscriptions().declare(definition);
                return fanout;
            }
            // Parametrization changed, which is a change of definition too: the replaced fan-out's
            // subscribers end before the replacement carries a batch.
            fanout.subscriptions().withdraw();
        }

        // One fan-out holds the rows of all the relay's partitions on this node.
        let held = self.unit_memory(&DomainNodeUnitRef::single(key.clone()));
        let fanout = if use_branch_collapse {
            RelayBoundaryFanout::branch_collapse(capacity, &held)
        } else {
            RelayBoundaryFanout::direct(capacity, &held)
        };
        fanout.subscriptions().declare(definition);
        self.inner
            .relay_boundary_fanouts
            .insert(key, fanout.clone());
        fanout
    }

    /// Closes the session subscribers of every relay of `domain` this node no longer declares.
    /// A relay that is declared again later is a new relay to them, so they are not kept waiting
    /// for it.
    pub(in crate::runtime) fn withdraw_undeclared_relay_subscriptions<F>(
        &self,
        domain: &DomainName,
        declared: F,
    ) where
        F: Fn(&RelayName) -> bool,
    {
        for fanout in self.inner.relay_boundary_fanouts.iter() {
            let key = fanout.key();
            if &key.domain != domain {
                continue;
            }
            let relay = RelayName::from(key.identifier());
            if declared(&relay) {
                continue;
            }
            fanout.value().subscriptions().withdraw();
        }
    }

    /// Starts the parametrized entrypoint runtime every route of one ingestor or reingestor feeds, and
    /// returns them with their senders keyed by the relay each route writes.
    pub(in crate::runtime) fn start_parametrized_entrypoint_runtimes(
        &self,
        domain: &DomainName,
        identifier: &ModelName,
        templates: HashMap<RelayName, IngestorRouteTemplate>,
    ) -> IngestorRouteRuntimes {
        let mut roots = templates.into_iter().collect::<Vec<_>>();
        roots.sort_by(|left, right| left.0.cmp(&right.0));
        let mut runtimes = Vec::with_capacity(roots.len());
        let mut senders = HashMap::with_capacity(roots.len());
        for (root_relay, template) in roots {
            let runtime = IngestorRouteRuntime::new(
                self.clone(),
                domain.clone(),
                IngestorName::from(identifier),
                template,
                self.inner.branch_expiration_scan_interval,
            );
            senders.insert(root_relay, runtime.sender());
            runtimes.push(runtime);
        }
        IngestorRouteRuntimes { runtimes, senders }
    }

    pub(super) fn set_relay_capacity(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        capacity: NonZeroUsize,
    ) {
        let key = DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay.clone());
        if let Some(fanout) = self.inner.relay_boundary_fanouts.get(&key) {
            fanout.set_capacity(capacity);
        }
        if let Some(execution) = self.inner.executions.get(domain)
            && let Some(services) = execution.relay_services.get(relay)
        {
            services.fanout.set_capacity(capacity);
        }
    }

    /// Installs a built execution. Requests find the endpoint routes it declares once the revision
    /// that built it publishes the routes of every domain.
    pub(super) fn install_domain_execution(
        &self,
        domain: &DomainName,
        mut execution: DomainExecution,
    ) {
        self.withdraw_undeclared_relay_subscriptions(domain, |relay| {
            execution.relay_services.contains_key(relay)
        });
        // A source that outlived the previous execution would admit into a graph that is gone.
        self.inner.endpoint_intake_routes.end_sources(domain);
        execution.routing.activate(self, domain);
        execution.routing.publish();
        self.observe_partition_epochs(domain, &execution.revision);
        self.inner
            .domain_routings
            .insert(domain.clone(), execution.routing.shared());
        self.inner.executions.insert(domain.clone(), execution);
        self.announce_installed_revision(domain);
    }

    /// Takes the execution of `domain` off this node, as [`Self::take_domain_execution`] does, and
    /// withdraws its routing.
    pub(in crate::runtime) fn withdraw_domain_execution(
        &self,
        domain: &DomainName,
        desired: Option<&ExecutionRevision>,
        local_node_id: Option<&ClusterNodeName>,
    ) -> Option<DomainExecution> {
        let mut execution = self.take_domain_execution(domain, desired, local_node_id)?;
        execution.routing.deactivate();
        Some(execution)
    }

    /// Takes the execution of `domain` off this node, for its tasks to end, and leaves its routing
    /// to the caller. `desired` is the revision this node builds next, if it builds one, and
    /// `local_node_id` names this node in it; an unplaced revision needs none.
    ///
    /// Every processor unit learns first what becomes of it, because its branches run one last flush
    /// as they end. The relays end beside them, so what falls due in a unit whose state goes on is
    /// left to whoever goes on from it, here or on the node the unit moves to. The hold of a planned
    /// move that took the unit away can end as soon as the execution is off the node, and nothing
    /// tells the unit anything afterwards.
    pub(super) fn take_domain_execution(
        &self,
        domain: &DomainName,
        desired: Option<&ExecutionRevision>,
        local_node_id: Option<&ClusterNodeName>,
    ) -> Option<DomainExecution> {
        let Entry::Occupied(installed) = self.inner.executions.entry(domain.clone()) else {
            return None;
        };
        for (unit, task) in &installed.get().node_tasks {
            let course = match desired {
                // The domain ends on this node, or the node stops. If anything runs the unit again, it
                // goes on from the state the unit leaves.
                None => UnitCourse::Rests,
                Some(desired) if !desired.continues_unit_state(&installed.get().revision, unit) => {
                    UnitCourse::Ends
                }
                Some(desired)
                    if desired.nodes.get(&unit.node).is_some_and(|node| {
                        Self::scheduled_unit_executes_locally(node, unit.unit, local_node_id)
                    }) =>
                {
                    UnitCourse::Rests
                }
                Some(_) => UnitCourse::HandedOver,
            };
            task.put_on_course(course);
        }
        Some(installed.remove())
    }

    pub(in crate::runtime) async fn rebuild_domain_from_revision(
        &self,
        local_node_id: &ClusterNodeName,
        domain: &DomainName,
        revision: Option<Arc<ExecutionRevision>>,
        start_ingestors: bool,
    ) -> error_stack::Result<(), RuntimeError> {
        let build = || RuntimeError::build_domain_execution(domain);
        // Domain teardown, compilation, restoration, and startup are separate rebuild phases.
        // Their futures stay indirect to bound this coordinator's debug poll frame.
        let retiring =
            self.retiring_ingestor_inputs(domain, revision.as_deref(), Some(local_node_id));
        if let Some(revision) = revision.as_deref()
            && self.inner.domains.get(domain).is_some_and(|state| {
                matches!(
                    state.status,
                    nervix_models::DomainStatus::Running | nervix_models::DomainStatus::Paused
                )
            })
        {
            for plan in revision.entrypoints.ingestors() {
                nervix_primitives::task::consume_budget().await;
                self.keep_ingestor_listener(
                    revision,
                    &plan.ingestor.name,
                    plan.ingestor.unit,
                    Some(local_node_id),
                );
            }
        }
        Box::pin(self.stop_replaced_ingestor_layouts(domain, revision.as_deref())).await?;
        let unit_stop = if revision.is_none() {
            IngestorUnitStop::Dropped
        } else {
            IngestorUnitStop::Retained
        };
        Box::pin(self.stop_domain_ingestors_for(
            domain,
            self.domain_route_stop(domain),
            self.graceful_task_stop(),
            unit_stop,
        ))
        .await;
        // What the replaced inputs leave at their brokers is retired here, best-effort: what an
        // MQTT instance owes its session the cluster committed with the change, and the instance
        // that starts next pays it wherever it runs. Nothing here fails the rebuild. The inputs retire at once, because the previous
        // execution stays installed meanwhile and the cluster ends the pause when this node takes
        // longer than it is waited for.
        Box::pin(self.retire_rebuilt_ingestor_inputs(revision.as_deref(), retiring)).await;

        let desired_start_version = match self.inner.domains.get(domain) {
            Some(state) => state.start_version,
            None => 0,
        };
        let mut kept_routes = None;
        if let Some(existing) =
            self.withdraw_domain_execution(domain, revision.as_deref(), Some(local_node_id))
        {
            let reset_keys = if let Some(desired) = &revision {
                existing
                    .revision
                    .processors
                    .changed_deduplicator_keys(&desired.processors)
                    .map(nervix_models::DeduplicatorName::from)
                    .collect::<Vec<_>>()
            } else {
                Vec::new()
            };
            // A test build can hold the teardown here, once the domain's execution is out of the
            // node and before its tasks end, as a teardown slow to end them would.
            #[cfg(feature = "testing")]
            self.inner
                .fault_injection
                .pause_domain_teardown_if_armed(local_node_id, domain)
                .await;
            // The routes of every domain change in one step once the whole revision is installed, so
            // the domain's stay published until then: an endpoint never answers as missing
            // meanwhile, and a hostname that passes to another domain is never published by neither.
            // Where the domain runs on, a stand-in an ingestor's quiesce left on a route keeps
            // taking requests into that quiesce.
            let routes = if revision.is_some() {
                ExecutionRoutes::KeepForReplacement
            } else {
                ExecutionRoutes::LeaveToRevision
            };
            Box::pin(self.stop_domain_execution_with_routes(
                domain,
                existing,
                self.emitter_finish_deadline(),
                routes,
            ))
            .await;
            if routes == ExecutionRoutes::KeepForReplacement {
                kept_routes = Some(KeptDomainRoutes {
                    runtime: self,
                    domain,
                    replaced: false,
                });
            }
            // The old processors have completed their final checkpoints. Remove those histories
            // before the revised graph can accept a row under the new key definition.
            for deduplicator in &reset_keys {
                self.purge_stored_deduplicator_state(domain, deduplicator)
                    .change_context_lazy(build)?;
            }
            for deduplicator in &reset_keys {
                self.purge_deduplicator_state(domain, deduplicator);
            }
        }
        self.clear_parametrizer_partitions(domain).await;
        self.retire_previous_parametrizer_partitions(Some(domain))
            .await;
        self.clear_carried_route_items_for_domain(
            domain,
            branch_runtime::UNNAMED_BRANCH_AT_ROUTE_STOP,
        );

        let Some(revision) = revision else {
            self.withdraw_undeclared_relay_subscriptions(domain, |_| false);
            self.clear_domain_ingestor_quiescence(domain).await;
            self.inner.compiled_domain_udfs.remove(domain);
            self.clear_state_identities(domain);
            return Ok(());
        };
        // A build attempt forgets the start failures its predecessor recorded before it can fail,
        // so an ingestor describes a start failure of its own only when this attempt records one.
        for plan in revision.entrypoints.ingestors() {
            self.clear_ingestor_transient_error(domain, &plan.ingestor.name, plan.ingestor.unit);
        }
        self.install_state_identities(&revision);
        let stopped = self
            .inner
            .domains
            .get(domain)
            .is_some_and(|state| matches!(state.status, nervix_models::DomainStatus::Stopped));
        for node in revision.nodes.values() {
            self.activate_prepared_forced_ownership_recovery_state(
                &revision,
                node,
                local_node_id,
                !stopped,
            )
            .change_context_lazy(|| ExecutionBuildError::ActivateForcedRecoveryState {
                node: node.identity(),
            })
            .change_context_lazy(build)?;
            self.activate_prepared_ownership_handoff_state(
                &revision,
                node,
                local_node_id,
                !stopped,
            )
            .change_context_lazy(|| ExecutionBuildError::ActivateHandoffState {
                node: node.identity(),
            })
            .change_context_lazy(build)?;
        }
        if stopped {
            self.clear_domain_ingestor_quiescence(domain).await;
            let execution =
                Box::pin(self.build_passive_execution_from_revision(domain, revision)).await?;
            KeptDomainRoutes::replace(kept_routes);
            self.install_domain_execution(domain, execution);
            return Ok(());
        }
        self.install_parametrizer_partitions(domain, &revision, local_node_id)
            .await
            .change_context_lazy(build)?;
        let domain_clock = self
            .bind_domain_clock(domain)
            .change_context(ExecutionBuildError::BindDomainClock)
            .change_context_lazy(build)?;
        let (shutdown_tx, _) = watch::channel(false);
        let mut relay_builders = HashMap::new();
        let mut relay_parametrizations = HashMap::new();
        let mut relay_schemas = HashMap::new();
        let mut materialized_stream_specs = HashMap::new();
        let mut materialized_stream_owner_nodes = HashMap::new();
        let mut lookup_specs = Vec::new();
        let mut relay_state_specs = Vec::new();
        let mut emitter_specs = Vec::new();
        let mut reingestor_inputs = Vec::new();
        let mut local_ingestors = Vec::new();
        let mut node_tasks = HashMap::new();
        let mut emitter_tasks = HashMap::new();
        let mut generator_tasks = HashMap::new();
        let remote_dispatcher = self.inner.remote_dispatcher.load_full();
        let activation_plan = &revision.activation;
        let resource_plans = &revision.resources;
        let entrypoints = &revision.entrypoints;
        let emitter_plans = &revision.emitters;
        for (processor, wasm) in &resource_plans.wasm {
            Box::pin(self.prepare_wasm_module(&wasm.module))
                .await
                .change_context_lazy(|| ExecutionBuildError::PrepareWasmModule {
                    processor: processor.clone(),
                })
                .change_context_lazy(build)?;
        }
        let udf_executor = Box::pin(self.compile_domain_udfs(domain, resource_plans.udfs.clone()))
            .await
            .change_context(ExecutionBuildError::CompileUdfs)
            .change_context_lazy(build)?;
        let all_parametrized_specs = &revision.processors;

        let ActivatedDomainSurfaces {
            codecs,
            signaling_protocols,
            endpoint_routes,
        } = Box::pin(self.activate_domain_surfaces(domain, activation_plan)).await?;

        for relay in activation_plan.relays.values() {
            let partitioning = RelayPartitioning::of(Some(&relay.parametrization));
            let fanout = Box::pin(self.relay_boundary_fanout_with_capacity(
                domain,
                &relay.name,
                relay.capacity,
                RelaySubscriptionDefinition::new(
                    relay.schema.clone(),
                    relay.parametrization.clone(),
                ),
            ))
            .await;
            relay_builders.insert(
                relay.name.clone(),
                RelayBoundaryBuilder {
                    fanout,
                    attached_runtime_consumer_count: 0,
                    detached_runtime_consumer_count: 0,
                    unit_runtime_consumer_counts: BTreeMap::new(),
                    partitioning,
                    remote_runtime_consumers: Vec::new(),
                },
            );
            relay_parametrizations.insert(relay.name.clone(), relay.parametrization.clone());
            relay_schemas.insert(relay.name.clone(), relay.schema.clone());
            if relay.materialized {
                materialized_stream_specs.insert(
                    relay.name.clone(),
                    RuntimeMaterializedRelaySpec::new(
                        relay.schema.arrow_schema(),
                        relay.schema.vm_sensitivity(),
                        relay.parametrization.clone(),
                    ),
                );
                materialized_stream_owner_nodes
                    .insert(relay.name.clone(), RelayOwnerRoutes::default());
            }
        }

        let mut placement_tasks = HashMap::<NodeUnitRef, PlacementTasks>::new();
        let mut materialized_states = HashMap::new();
        for node in revision.nodes.values() {
            nervix_primitives::task::consume_budget().await;
            let state = PlacedNodeState::of(node, &revision);
            if let Some(PlacedNodeState::MaterializedRelay(schema)) = state.as_ref() {
                Box::pin(self.prepare_relay_restores(domain, node, local_node_id, schema, None))
                    .await
                    .change_context_lazy(build)?;
            }
            let placement = self
                .build_scheduled_node_placement(
                    domain,
                    &shutdown_tx,
                    node,
                    local_node_id,
                    state,
                    None,
                )
                .change_context_lazy(build)?;
            for (unit, state) in placement.materialized_states {
                materialized_states.insert(
                    RelayUnitRef::new(RelayName::from(&node.identifier), unit),
                    state,
                );
            }
            if !placement.tasks.is_empty() {
                placement_tasks.extend(
                    placement
                        .tasks
                        .into_iter()
                        .map(|(unit, tasks)| (NodeUnitRef::new(node.identity(), unit), tasks)),
                );
            }
        }

        for node in revision.nodes.values() {
            if node.kind() == ModelKind::Relay {
                let relay_name = RelayName::from(&node.identifier);
                let planned = activation_plan
                    .relays
                    .get(&relay_name)
                    .verified("the domain plan covers every scheduled relay");
                if planned.materialized {
                    materialized_stream_owner_nodes.insert(
                        relay_name.clone(),
                        RelayOwnerRoutes::new(node.unit_execution_nodes()),
                    );
                    let relay = relay_builders
                        .get_mut(&relay_name)
                        .verified("the relay boundary was installed from this domain plan");
                    for unit in node.units_executing_on(local_node_id) {
                        let key = RelayUnitRef::new(relay_name.clone(), unit);
                        let Some(state) = materialized_states.remove(&key) else {
                            return Err(Report::new(
                                ExecutionBuildError::MissingMaterializedState {
                                    relay: relay_name.clone(),
                                },
                            )
                            .change_context(build()));
                        };
                        relay_state_specs.push(RelayStateTaskSpec {
                            relay: relay_name.clone(),
                            unit,
                            partitioning: relay.partitioning,
                            state,
                            parametrizer: planned.parametrization.parametrizer().cloned(),
                            receiver: if node.is_holding_unit(unit) {
                                relay.dormant_unit_fan_in(AckMode::Detached, unit)
                            } else {
                                relay.runtime_consumer_fan_in_for_unit(AckMode::Detached, unit)
                            },
                            transition: UnitPartitionTransition::of(node, unit),
                            parked_capacity: relay.owner_capacity(),
                        });
                    }
                }
            }
            if node.kind() == ModelKind::Emitter {
                let emitter = emitter_plans
                    .emitter(&EmitterName::from(&node.identifier))
                    .assured("every scheduled emitter has a plan from this schedule");
                for input in &emitter.inputs {
                    if !relay_builders.contains_key(&input.relay) {
                        return Err(Report::new(ExecutionBuildError::MissingInputRelay {
                            node: node.identity(),
                            relay: input.relay.clone(),
                        })
                        .change_context(build()));
                    }
                }
                for unit in node.units_executing_on(local_node_id) {
                    // An instance that serves no partition runs no task and holds no consumer.
                    if emitter.is_idle(unit) {
                        continue;
                    }
                    let mut inputs = Vec::new();
                    for input in &emitter.inputs {
                        let relay = relay_builders
                            .get_mut(&input.relay)
                            .verified("every input relay was checked above");
                        match emitter.input_units(unit, input) {
                            EmitterInputUnits::WholeRelay => inputs.push(EmitterInput {
                                relay: input.relay.clone(),
                                relay_unit: None,
                                fan_in: relay.runtime_consumer_fan_in_for_mode(emitter.mode),
                            }),
                            EmitterInputUnits::Units(relay_units) => {
                                for relay_unit in relay_units {
                                    inputs.push(EmitterInput {
                                        relay: input.relay.clone(),
                                        relay_unit: Some(relay_unit),
                                        fan_in: relay.runtime_consumer_fan_in_for_unit(
                                            emitter.mode,
                                            relay_unit,
                                        ),
                                    });
                                }
                            }
                        }
                    }
                    emitter_specs.push(EmitterSpec {
                        emitter: emitter.as_ref().clone(),
                        unit,
                        inputs,
                    });
                }
            }
        }
        for lookup in resource_plans.lookups.values() {
            let Some(codec) = codecs.get(&lookup.codec).cloned() else {
                return Err(Report::new(ExecutionBuildError::MissingLookupCodec {
                    lookup: lookup.name.clone(),
                    codec: lookup.codec.clone(),
                })
                .change_context(build()));
            };
            let runtime = Box::pin(self.load_lookup_runtime(lookup.clone(), codec))
                .await
                .change_context_lazy(|| ExecutionBuildError::LoadLookup {
                    lookup: lookup.name.clone(),
                })
                .change_context_lazy(build)?;
            lookup_specs.push((lookup.name.clone(), Arc::new(runtime)));
        }
        for plan in entrypoints.reingestors() {
            let identity = NodeRef::new(ModelKind::Reingestor, ModelName::from(&plan.name));
            let node = revision
                .nodes
                .get(&identity)
                .assured("the entrypoint plans were decided from this same schedule");
            if !node.executes_on(local_node_id) {
                continue;
            }
            for input in &plan.inputs {
                let relay = relay_builders.get_mut(&input.relay).verified(
                    "the entrypoint plan resolved every input relay against the activation plan \
                     these relay boundaries were built from",
                );
                reingestor_inputs.push(PlannedReingestorInput {
                    plan: plan.clone(),
                    input: input.clone(),
                    consumer: ReingestorInputConsumer::Registered(
                        relay.runtime_consumer_fan_in_for_mode(plan.mode),
                    ),
                });
            }
        }
        for plan in entrypoints.ingestors() {
            let identity = NodeRef::new(ModelKind::Ingestor, ModelName::from(&plan.ingestor.name));
            let node = revision
                .nodes
                .get(&identity)
                .assured("the entrypoint plans were decided from this same schedule");
            if node.unit_executes_on(plan.ingestor.unit, local_node_id) {
                local_ingestors.push(plan.clone());
            }
        }

        let mut processor_input_specs = Vec::new();
        for node_spec in &all_parametrized_specs.processors {
            let Some(node) = revision.nodes.get(&NodeRef::new(
                node_spec.spec.kind,
                node_spec.spec.processor.clone(),
            )) else {
                continue;
            };
            for unit in node.units_executing_on(local_node_id) {
                let mut inputs = Vec::new();
                for input_relay in &node_spec.spec.input_relays {
                    let Some(relay) = relay_builders.get_mut(input_relay) else {
                        return Err(Report::new(ExecutionBuildError::MissingInputRelay {
                            node: NodeRef::new(
                                node_spec.spec.kind,
                                node_spec.spec.processor.clone(),
                            ),
                            relay: input_relay.clone(),
                        })
                        .change_context(build()));
                    };
                    // A unit holding only keys the previous count placed in it takes no input.
                    let input = if node.is_holding_unit(unit) {
                        relay.dormant_unit_fan_in(node_spec.spec.mode, unit)
                    } else {
                        relay.runtime_consumer_fan_in_for_unit(node_spec.spec.mode, unit)
                    };
                    inputs.push((input_relay.clone(), input));
                }
                processor_input_specs.push((NodeUnitRef::new(node.identity.clone(), unit), inputs));
            }
        }

        // Remote delivery targets follow only from the published schedule, so the same derivation
        // seeds a freshly built domain and re-points the relays of an incrementally moved node.
        let remote_runtime_consumers =
            Self::remote_runtime_consumers_for_revision(&revision, local_node_id);
        let unplaced_runtime_consumers =
            Self::unplaced_runtime_consumers_for_revision(&revision, local_node_id);
        for (relay, builder) in relay_builders.iter_mut() {
            builder.remote_runtime_consumers = remote_runtime_consumers
                .get(relay)
                .cloned()
                .unwrap_or_default();
        }

        for relay in relay_builders.keys() {
            let Some(node) = revision
                .nodes
                .get(&NodeRef::new(ModelKind::Relay, ModelName::from(relay)))
            else {
                continue;
            };
            for unit in node.units_executing_on(local_node_id) {
                self.inner
                    .metrics
                    .register_global_stream(domain, relay, unit, Some(local_node_id));
            }
        }
        let relay_services = relay_builders
            .into_iter()
            .map(|(identifier, relay)| {
                (
                    identifier,
                    Arc::new(
                        RelayBoundaryServices::new(
                            relay.fanout,
                            relay.attached_runtime_consumer_count,
                            relay.detached_runtime_consumer_count,
                            relay.remote_runtime_consumers,
                            remote_dispatcher.clone(),
                            relay.partitioning,
                            self.domain_ack_root_tracker(domain),
                        )
                        .with_unit_runtime_consumer_counts(relay.unit_runtime_consumer_counts)
                        .with_domain_clock(domain_clock.clone()),
                    ),
                )
            })
            .collect::<HashMap<_, _>>();
        for (relay, services) in &relay_services {
            let routes = match revision
                .nodes
                .get(&NodeRef::new(ModelKind::Relay, ModelName::from(relay)))
            {
                Some(node) => RelayOwnerRoutes::new(node.unit_execution_nodes()),
                None => RelayOwnerRoutes::default(),
            };
            services.replace_owner_routes(routes.at_revision(revision.runtime_revision));
            services.replace_unplaced_runtime_consumers(
                unplaced_runtime_consumers
                    .get(relay)
                    .cloned()
                    .unwrap_or_default(),
            );
        }
        let mut relay_owner_tasks = BTreeMap::new();
        for node in revision.nodes.values() {
            if node.kind() != ModelKind::Relay {
                continue;
            }
            let relay = RelayName::from(&node.identifier);
            for unit in node.units_executing_on(local_node_id) {
                let services = relay_services.get(&relay).cloned().verified(
                    "these maps were built from the same scheduled relay nodes this loop walks",
                );
                // A unit holding only keys the previous count placed in it has no owner: no
                // producer places a key in it.
                if !services.declares_unit(unit) {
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
                    .spawn_relay_owner_task(domain, &relay, unit, services, parametrizer)
                    .change_context_lazy(build)?;
                relay_owner_tasks.insert(RelayUnitRef::new(relay.clone(), unit), task);
            }
        }

        let lookup_runtimes = lookup_specs.iter().cloned().collect::<HashMap<_, _>>();
        let previous_processor_plans = HashMap::default();
        let processor_plans = bind_published_processor_plans(
            &all_parametrized_specs.processors,
            ProcessorPlanBindingContext {
                runtime: self,
                domain,
                local_node_id: Some(local_node_id),
                relay_schemas: &relay_schemas,
                relay_services: &relay_services,
                relay_parametrizations: &relay_parametrizations,
                materialized_stream_specs: &materialized_stream_specs,
                lookups: &lookup_runtimes,
                udfs: Some(&udf_executor),
                nodes: &revision.nodes,
                unit: None,
                previous: &previous_processor_plans,
            },
        )
        .await
        .change_context(ExecutionBuildError::BindProcessorPlans)
        .change_context_lazy(build)?;
        let message_errors = MessageErrorCounters::resolve(&self.inner.metrics, domain, &revision);
        let state_changes = StateChangeCounters::resolve(&self.inner.metrics, domain, &revision);
        let error_arms = Arc::new(
            BoundErrorArms::bind(
                revision.message_errors.clone(),
                MessageErrorRouteBindingContext {
                    immediate_minimum: self.data_plane_settings().immediate_flush_minimum(),
                    vm_settings: self.inner.vm_settings,
                    counters: &message_errors,
                    relay_services: &relay_services,
                    materialized_stream_specs: &materialized_stream_specs,
                    lookups: &lookup_runtimes,
                    udfs: &udf_executor,
                },
            )
            .change_context(ExecutionBuildError::BindMessageErrorRoutes)
            .change_context_lazy(build)?,
        );

        for (entity, inputs) in processor_input_specs {
            let template = processor_plans
                .get(&entity)
                .verified("the published plan binder returns every local processor")
                .template
                .as_ref()
                .clone();
            let course = self.starting_unit_course(domain, entity.node.kind);
            node_tasks.insert(
                entity,
                spawn_processor_node_runtime(
                    ProcessorRuntimeContext::on_course(self.clone(), domain.clone(), course),
                    &shutdown_tx,
                    template,
                    inputs,
                    self.inner.branch_expiration_scan_interval,
                ),
            );
        }

        let execution_build_deps = ExecutionBuildDeps {
            vm_settings: self.inner.vm_settings,
            domain,
            relay_schemas: &relay_schemas,
            relay_parametrizations: &relay_parametrizations,
            materialized_relay_specs: &materialized_stream_specs,
            lookups: &lookup_runtimes,
            udfs: Some(&udf_executor),
        };

        for generator in resource_plans.generators.values() {
            let mut units = generator
                .assignment
                .units_executing_on(Some(local_node_id))
                .peekable();
            let Some(first) = units.peek().copied() else {
                continue;
            };
            let mut prepared = Some(
                GeneratorTaskSpec::bind(
                    domain,
                    generator,
                    first,
                    &relay_services,
                    &udf_executor,
                    self.inner.vm_settings,
                )
                .change_context_lazy(build)?,
            );
            while let Some(unit) = units.next() {
                let mut spec = if units.peek().is_some() {
                    prepared
                        .as_ref()
                        .verified("the prepared programs are moved only into the final unit")
                        .clone()
                } else {
                    prepared
                        .take()
                        .verified("the final unit consumes the prepared programs once")
                };
                spec.unit = unit;
                let entity =
                    NodeUnitRef::new(NodeRef::new(ModelKind::Generator, &generator.name), unit);
                generator_tasks.insert(
                    entity,
                    self.spawn_generator_task(domain, &shutdown_tx, spec)
                        .change_context_lazy(build)?,
                );
            }
        }

        let mut relay_state_tasks = BTreeMap::new();
        for spec in relay_state_specs {
            let key = RelayUnitRef::new(spec.relay.clone(), spec.unit);
            let task = self.spawn_relay_state_task(domain, spec);
            relay_state_tasks.insert(key, task);
        }

        for EmitterSpec {
            emitter,
            unit,
            inputs,
        } in emitter_specs
        {
            let entity = NodeRef {
                kind: ModelKind::Emitter,
                identifier: ModelName::from(&emitter.name),
            };
            let deps = self
                .emitter_task_deps(execution_build_deps, &emitter)
                .change_context_lazy(build)?;
            let task = self
                .spawn_emitter_task(
                    EmitterTaskBuildDeps {
                        domain,
                        shutdown_tx: &shutdown_tx,
                        codecs: &codecs,
                        endpoint_routes: &endpoint_routes,
                        deps,
                    },
                    emitter,
                    unit,
                    inputs,
                )
                .change_context_lazy(build)?;
            emitter_tasks.insert(NodeUnitRef::new(entity, unit), task);
        }

        let ReingestorRuntimes {
            parametrized_entrypoints,
            tasks: reingestor_tasks,
        } = self
            .start_reingestor_runtimes(
                execution_build_deps,
                &shutdown_tx,
                RelayRuntimeHandles {
                    services: &relay_services,
                },
                reingestor_inputs,
            )
            .change_context(ExecutionBuildError::StartReingestors)
            .change_context_lazy(build)?;

        KeptDomainRoutes::replace(kept_routes);
        self.install_domain_execution(
            domain,
            DomainExecution {
                mqtt_ingestor_clients: HashMap::default(),
                revision: revision.clone(),
                start_version: desired_start_version,
                domain_clock,
                shutdown: shutdown_tx,
                routing: self.stage_domain_routing(
                    domain,
                    DomainRoutingSnapshot {
                        passive_only: false,
                        error_arms,
                        message_errors,
                        state_changes,
                        relay_schemas,
                        relay_services,
                        lookups: lookup_runtimes,
                        udfs: udf_executor,
                        relay_parametrizations,
                        materialized_stream_reads: self.materialized_relay_publications(
                            domain,
                            &materialized_stream_specs,
                            &materialized_stream_owner_nodes,
                        ),
                        relay_state_epoch: self.relay_state_epoch(domain),
                        materialized_stream_specs,
                        materialized_stream_owner_nodes,
                        relay_transitions: relay_transitions(&revision),
                        codecs,
                        signaling_protocols,
                        processor_plans,
                    },
                ),
                parametrized_entrypoints,
                endpoint_routes,
                node_tasks,
                units_run_on_since: None,
                units_rest_since: self
                    .domain_clock_lifecycle(domain)
                    .ok()
                    .and_then(|clock| clock.stop_units_rest()),
                emitter_tasks,
                generator_tasks,
                reingestor_tasks,
                placement_tasks,
                relay_state_tasks,
                relay_owner_tasks,
                tasks: Vec::new(),
            },
        );

        if self
            .inner
            .domains
            .get(domain)
            .is_some_and(|state| !matches!(state.status, nervix_models::DomainStatus::Running))
            || !start_ingestors
        {
            return Ok(());
        }

        for plan in local_ingestors {
            let ingestor_name = &plan.ingestor.name;
            if let Err(report) = Box::pin(self.start_ingestor(&plan)).await {
                self.record_ingestor_transient_error(
                    domain,
                    ingestor_name,
                    plan.ingestor.unit,
                    format!("{report:#}"),
                );
                Box::pin(self.abort_domain_execution_start(domain)).await;
                return Err(report.change_context(build()));
            }
        }

        Ok(())
    }

    pub(in crate::runtime) async fn build_passive_execution_from_revision(
        &self,
        domain: &DomainName,
        revision: Arc<ExecutionRevision>,
    ) -> error_stack::Result<DomainExecution, RuntimeError> {
        let build = || RuntimeError::build_domain_execution(domain);
        let domain_clock = self
            .bind_passive_domain_clock(domain)
            .change_context(ExecutionBuildError::BindDomainClock)
            .change_context_lazy(build)?;
        let mut lookups = HashMap::new();
        let activation_plan = &revision.activation;
        let resource_plans = &revision.resources;
        let udf_executor = self
            .compile_domain_udfs(domain, resource_plans.udfs.clone())
            .await
            .change_context(ExecutionBuildError::CompileUdfs)
            .change_context_lazy(build)?;
        let ActivatedDomainSurfaces {
            codecs,
            signaling_protocols,
            endpoint_routes,
        } = Box::pin(self.activate_domain_surfaces(domain, activation_plan)).await?;
        let mut relay_builders = HashMap::new();
        let mut relay_parametrizations = HashMap::new();
        let mut relay_schemas = HashMap::new();
        let mut materialized_stream_specs = HashMap::new();
        let mut materialized_stream_owner_nodes = HashMap::new();

        for relay in activation_plan.relays.values() {
            let fanout = self
                .relay_boundary_fanout_with_capacity(
                    domain,
                    &relay.name,
                    relay.capacity,
                    RelaySubscriptionDefinition::new(
                        relay.schema.clone(),
                        relay.parametrization.clone(),
                    ),
                )
                .await;
            let partitioning = RelayPartitioning::of(Some(&relay.parametrization));
            relay_builders.insert(
                relay.name.clone(),
                RelayBoundaryBuilder {
                    fanout,
                    attached_runtime_consumer_count: 0,
                    detached_runtime_consumer_count: 0,
                    unit_runtime_consumer_counts: BTreeMap::new(),
                    partitioning,
                    remote_runtime_consumers: Vec::new(),
                },
            );
            relay_parametrizations.insert(relay.name.clone(), relay.parametrization.clone());
            relay_schemas.insert(relay.name.clone(), relay.schema.clone());
            if relay.materialized {
                materialized_stream_specs.insert(
                    relay.name.clone(),
                    RuntimeMaterializedRelaySpec::new(
                        relay.schema.arrow_schema(),
                        relay.schema.vm_sensitivity(),
                        relay.parametrization.clone(),
                    ),
                );
                let node = revision
                    .nodes
                    .get(&NodeRef::new(
                        ModelKind::Relay,
                        ModelName::from(&relay.name),
                    ))
                    .assured("the domain plan contains exactly the scheduled relays");
                materialized_stream_owner_nodes.insert(
                    relay.name.clone(),
                    RelayOwnerRoutes::new(node.unit_execution_nodes()),
                );
            }
        }

        for lookup in resource_plans.lookups.values() {
            let Some(codec) = codecs.get(&lookup.codec).cloned() else {
                return Err(Report::new(ExecutionBuildError::MissingLookupCodec {
                    lookup: lookup.name.clone(),
                    codec: lookup.codec.clone(),
                })
                .change_context(build()));
            };
            let runtime = self
                .load_lookup_runtime(lookup.clone(), codec)
                .await
                .change_context_lazy(|| ExecutionBuildError::LoadLookup {
                    lookup: lookup.name.clone(),
                })
                .change_context_lazy(build)?;
            lookups.insert(lookup.name.clone(), Arc::new(runtime));
        }

        let (shutdown, _) = watch::channel(false);
        let relay_services = relay_builders
            .into_iter()
            .map(|(identifier, relay)| {
                (
                    identifier,
                    Arc::new(RelayBoundaryServices::new(
                        relay.fanout,
                        relay.attached_runtime_consumer_count,
                        relay.detached_runtime_consumer_count,
                        relay.remote_runtime_consumers,
                        None,
                        relay.partitioning,
                        self.domain_ack_root_tracker(domain),
                    )),
                )
            })
            .collect::<HashMap<_, _>>();
        let message_errors = MessageErrorCounters::resolve(&self.inner.metrics, domain, &revision);
        let state_changes = StateChangeCounters::resolve(&self.inner.metrics, domain, &revision);
        let error_arms = Arc::new(
            BoundErrorArms::bind(
                revision.message_errors.clone(),
                MessageErrorRouteBindingContext {
                    immediate_minimum: self.data_plane_settings().immediate_flush_minimum(),
                    vm_settings: self.inner.vm_settings,
                    counters: &message_errors,
                    relay_services: &relay_services,
                    materialized_stream_specs: &materialized_stream_specs,
                    lookups: &lookups,
                    udfs: &udf_executor,
                },
            )
            .change_context(ExecutionBuildError::BindMessageErrorRoutes)
            .change_context_lazy(build)?,
        );
        let start_version = match self.inner.domains.get(domain) {
            Some(state) => state.start_version,
            None => 0,
        };
        let transitions = relay_transitions(&revision);
        Ok(DomainExecution {
            mqtt_ingestor_clients: HashMap::default(),
            revision,
            start_version,
            domain_clock,
            shutdown,
            routing: self.stage_domain_routing(
                domain,
                DomainRoutingSnapshot {
                    passive_only: true,
                    error_arms,
                    message_errors,
                    state_changes,
                    relay_schemas,
                    relay_services,
                    lookups,
                    udfs: udf_executor,
                    relay_parametrizations,
                    materialized_stream_reads: self.materialized_relay_publications(
                        domain,
                        &materialized_stream_specs,
                        &materialized_stream_owner_nodes,
                    ),
                    relay_state_epoch: self.relay_state_epoch(domain),
                    materialized_stream_specs,
                    materialized_stream_owner_nodes,
                    relay_transitions: transitions,
                    codecs,
                    signaling_protocols,
                    processor_plans: HashMap::default(),
                },
            ),
            parametrized_entrypoints: HashMap::default(),
            endpoint_routes,
            node_tasks: HashMap::default(),
            units_run_on_since: None,
            units_rest_since: None,
            emitter_tasks: HashMap::default(),
            generator_tasks: HashMap::default(),
            reingestor_tasks: HashMap::default(),
            placement_tasks: HashMap::default(),
            relay_state_tasks: BTreeMap::default(),
            relay_owner_tasks: BTreeMap::default(),
            tasks: Vec::new(),
        })
    }
}
