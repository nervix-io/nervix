//! Ingestor runtime materialization.
//!
//! Layer: data plane.
//! - **Owns.** Choosing which planned ingestors this node starts, stopping a running ingestor,
//!   and binding the dependencies every ingestor start reads.
//! - **Depends on.** Installed ingestor plans, installed domain capabilities and the source start
//!   path.
//! - **Must not know.** Plexus parsing, registry validation, placement selection, or which connector
//!   a source runs on.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "ingestor task installation resolves retained branch, clock and acknowledgement \
                  owners"
    )
)]

use error_stack::ResultExt as _;

use super::{entity_gate::TaskStopOutcome, *};

pub(super) enum ScheduledIngestorStart {
    Plan(Arc<IngestorStartPlan>),
    Complete,
}

/// Which of the ingestors this node executes a start looks at.
#[derive(Clone, Copy)]
pub(super) enum IngestorStartScope<'a> {
    /// Those of every domain.
    Node,
    /// Those of one domain.
    Domain(&'a DomainName),
    /// These alone, of whichever domains they are.
    Ingestors(&'a BTreeSet<DomainNodeRef>),
}

impl IngestorStartScope<'_> {
    /// Whether the scope can hold an ingestor of `domain`.
    fn reaches(self, domain: &DomainName) -> bool {
        match self {
            Self::Node => true,
            Self::Domain(requested) => requested == domain,
            Self::Ingestors(ingestors) => {
                ingestors.iter().any(|ingestor| &ingestor.domain == domain)
            }
        }
    }

    fn holds(self, ingestor: &IngestorSpec) -> bool {
        match self {
            Self::Node => true,
            Self::Domain(requested) => requested == &ingestor.domain,
            Self::Ingestors(ingestors) => ingestors.contains(&DomainNodeRef::node_in(
                ingestor.domain.clone(),
                ModelKind::Ingestor,
                &ingestor.name,
            )),
        }
    }
}

/// One running ingestor: the tasks its source runs in and the branch runtimes its routes feed.
pub(super) struct IngestorRuntime {
    pub(super) shutdown: StdArc<watch::Sender<bool>>,
    /// Ends at once what the source still has in hand, such as a row that waits for a data-path
    /// permit. Only the enforced stop of the domain gives it: every other stop, the node's terminal
    /// teardown included, lets the source finish that work.
    pub(super) cut: CancellationToken,
    pub(super) parametrized: Vec<Arc<IngestorRouteRuntime>>,
    pub(super) tasks: Vec<JoinHandle<()>>,
    /// The exact bound intake whose active handoffs finish before the unit's routes stop.
    pub(super) endpoint_intake: Option<EndpointBinding<EndpointIngestBinding>>,
    /// The originator the unit commits its domain offsets through, which a rebind of the offsets
    /// replaces while the unit runs; absent for a unit that keeps none.
    pub(super) domain_offsets: Option<StdArc<UnitOffsetOriginator>>,
}

/// A locally owned input that the committed revision replaces or removes. Both sides are typed
/// execution plans; no running driver or mutable registry guard survives into retirement.
pub(super) struct RetiringIngestorInput {
    pub(super) previous: Arc<IngestorStartPlan>,
    pub(super) replacement: Option<Arc<IngestorStartPlan>>,
    pub(super) units: Vec<Unit>,
}

/// Why this node stops an ingestor unit's running copy, as far as its domain-offset replica waits
/// are concerned.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::runtime) enum IngestorUnitStop {
    /// A planned stop, move, alteration, or node shutdown: live replicas still confirm for a unit
    /// this node owns unless an enforced stop ended its domain.
    Retained,
    /// The ingestor or its domain was dropped, so nobody reads on from its position.
    Dropped,
}

impl Runtime {
    /// How an entity swap stops one local ingestor unit: if `desired` keeps the unit running on
    /// this node, carry waiting batches across the in-place replacement; otherwise finish normally.
    pub(super) fn ingestor_swap_route_stop(
        desired: &ExecutionRevision,
        ingestor: &IngestorName,
        unit: Unit,
        local_node_id: Option<&ClusterNodeName>,
    ) -> RouteStop {
        let Some(plan) = desired.entrypoints.ingestor(ingestor, unit) else {
            return RouteStop::Finish;
        };
        let key = plan.ingestor.runtime_key();
        if !plan.suspended
            && !desired.released_ingestors.contains(&key.entity)
            && desired.nodes.get(&key.entity.node).is_some_and(|node| {
                Self::scheduled_unit_executes_locally(node, unit, local_node_id)
            })
        {
            RouteStop::ReplaceInPlace
        } else {
            RouteStop::Finish
        }
    }

    /// How an entity swap stops a local reingestor: if `desired` keeps it running on this node,
    /// carry waiting batches across the in-place replacement; otherwise finish normally.
    pub(super) fn reingestor_swap_route_stop(
        desired: &ExecutionRevision,
        entity: &NodeRef,
        local_node_id: Option<&ClusterNodeName>,
    ) -> RouteStop {
        if desired
            .nodes
            .get(entity)
            .is_some_and(|node| Self::scheduled_node_executes_locally(node, local_node_id))
        {
            RouteStop::ReplaceInPlace
        } else {
            RouteStop::Finish
        }
    }

    /// Keeps the original subscription when the next graph copy uses the same input here.
    /// A changed source is left to the normal stop and start of its two connectors.
    pub(super) fn keep_ingestor_listener(
        &self,
        desired: &ExecutionRevision,
        ingestor: &IngestorName,
        unit: Unit,
        local_node_id: Option<&ClusterNodeName>,
    ) {
        let Some(plan) = desired.entrypoints.ingestor(ingestor, unit) else {
            return;
        };
        let key = plan.ingestor.runtime_key();
        let IngestorInputPlan::Transport(transport) = &plan.input else {
            return;
        };
        if plan.suspended
            || !transport.source.retains_listener_during_replacement()
            || desired.released_ingestors.contains(&key.entity)
            || !desired.nodes.get(&key.entity.node).is_some_and(|node| {
                Self::scheduled_unit_executes_locally(node, unit, local_node_id)
            })
        {
            return;
        }
        let domain = &plan.ingestor.domain;
        let reusable = self.inner.executions.get(domain).is_some_and(|execution| {
            execution.revision.entrypoints.ingestor(ingestor, unit).is_some_and(|before| {
                // The original copy still owns its allowance and the error routes for a rejected
                // payload. A stand-in that only takes input into the pause buffer cannot apply it.
                before.ingestor.rate_limit.is_empty()
                    && matches!(
                        &before.input,
                        IngestorInputPlan::Transport(input)
                            if input.source.listener_replacement_compatibility(&transport.source)
                                != ingestors::ListenerReplacementCompatibility::Incompatible
                    )
            })
        });
        if reusable
            && let Some(control) = self.ingestor_quiesce_control(domain, ingestor, unit)
            && let Some(mode) = control.listener_replacement_mode()
        {
            control.listener_replacement.request(mode);
        }
    }

    /// Finish every source of a replaced layout before installing any of its prepared state.
    /// Native checkpoints retain the complete history; current owners republish disjoint series.
    /// Returns the ingestors whose placements need to be installed again.
    pub(super) async fn stop_replaced_ingestor_layouts(
        &self,
        domain: &DomainName,
        desired: Option<&ExecutionRevision>,
    ) -> error_stack::Result<Vec<IngestorName>, RuntimeError> {
        let layouts = self.replaced_ingestor_layouts(domain, desired);
        for ingestor in &layouts {
            nervix_primitives::task::consume_budget().await;
            self.stop_ingestor(domain, ingestor).await?;
            self.withdraw_ingestor_layout_metrics(domain, ingestor);
        }
        Ok(layouts)
    }

    /// The ingestors whose unit layout `desired` changes from the one `domain`'s execution has
    /// installed.
    pub(super) fn replaced_ingestor_layouts(
        &self,
        domain: &DomainName,
        desired: Option<&ExecutionRevision>,
    ) -> Vec<IngestorName> {
        match (self.inner.executions.get(domain), desired) {
            (Some(existing), Some(desired)) => existing
                .revision
                .nodes
                .iter()
                .filter_map(|(identity, before)| {
                    let after = desired.nodes.get(identity)?;
                    (identity.kind == ModelKind::Ingestor
                        && before.units.keys().ne(after.units.keys()))
                    .then(|| IngestorName::from(&identity.identifier))
                })
                .collect::<Vec<_>>(),
            _ => Vec::new(),
        }
    }

    /// Withdraws the metric series of every unit of `ingestor`, whose layout a revision replaces,
    /// but for those of the quiesces its units still have here: each goes on into the next layout,
    /// or ends with the unit it belongs to.
    pub(super) fn withdraw_ingestor_layout_metrics(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
    ) {
        let entity = DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor.clone());
        let mut quiesces = BTreeMap::new();
        for entry in self.inner.ingestor_quiescence.iter() {
            if entry.key().entity == entity {
                quiesces.insert(entry.key().unit, entry.value().entity());
            }
        }
        let dispatcher = self.inner.remote_dispatcher.load_full();
        self.inner.metrics.remove_ingestor_metrics(
            domain,
            ingestor,
            dispatcher.as_deref().map(RemoteDispatcher::local_node_id),
            &quiesces,
        );
    }

    pub(super) fn withdraw_ingestor_unit_metrics(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        unit: Unit,
    ) {
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: domain.clone(),
            state: RuntimeState::BranchAggregated,
            kind: ModelKind::Ingestor,
            identifier: ModelName::from(ingestor),
            unit,
            branch_key: None,
        };
        let state = self
            .inner
            .replicated_branch_aggregated_states
            .get(&placement)
            .map(|state| state.value().clone());
        let units = match state {
            Some(state) => state.metric_units(),
            None => BTreeSet::from([unit]),
        };
        let dispatcher = self.inner.remote_dispatcher.load_full();
        for unit in units {
            let quiesce = self
                .ingestor_quiesce_control(domain, ingestor, unit)
                .map(|control| control.entity());
            self.inner.metrics.remove_ingestor_unit(
                domain,
                ingestor,
                unit,
                dispatcher.as_deref().map(RemoteDispatcher::local_node_id),
                quiesce,
            );
        }
    }

    /// Snapshots obsolete local inputs before the installed execution is withdrawn. A stopped
    /// domain retains its plans, so retirement also works when no ingestor task is running.
    pub(super) fn retiring_ingestor_inputs(
        &self,
        domain: &DomainName,
        desired: Option<&ExecutionRevision>,
        #[cfg_attr(
            nervix_lint,
            nervix::identity(
                node,
                reason = "identifies the node applying this execution revision"
            )
        )]
        local_node_id: Option<&ClusterNodeName>,
    ) -> BTreeMap<IngestorName, RetiringIngestorInput> {
        let Some(execution) = self.inner.executions.get(domain) else {
            return BTreeMap::new();
        };
        let mut retiring = BTreeMap::<IngestorName, RetiringIngestorInput>::new();
        for node in execution
            .revision
            .nodes
            .values()
            .filter(|node| node.kind() == ModelKind::Ingestor)
        {
            let units = node
                .units
                .keys()
                .copied()
                .filter(|unit| Self::scheduled_unit_executes_locally(node, *unit, local_node_id))
                .collect::<Vec<_>>();
            let Some(unit) = units.first() else {
                continue;
            };
            let name = IngestorName::from(&node.identifier);
            // Retirement compares the common external input declaration once, after stopping the
            // explicitly listed local units. These representative plans are never executed here.
            let previous = execution
                .revision
                .entrypoints
                .ingestor(&name, *unit)
                .assured("each execution unit has its planned input");
            let replacement = desired
                .and_then(|revision| {
                    revision.nodes.get(&node.identity()).and_then(|node| {
                        node.units
                            .keys()
                            .next()
                            .and_then(|unit| revision.entrypoints.ingestor(&name, *unit))
                    })
                })
                .cloned();
            if previous.requires_entity_retirement(replacement.as_deref()) {
                retiring.insert(
                    name,
                    RetiringIngestorInput {
                        previous: previous.clone(),
                        replacement,
                        units,
                    },
                );
            }
        }
        retiring
    }

    /// Ends the quiesce and the seats of each unit of `domain`'s ingestors whose copy here has
    /// stopped and that gets no next one from the installed revision.
    ///
    /// The revision can lack the ingestor: a statement dropped it while a failed rebuild had left
    /// the domain no execution to drop it from, so what it kept ends here as it does with a drop.
    /// It can hold an ingestor that a statement dropped and that ran on only for a hostname, until
    /// the rebuild ended its copy. The revision can also run the unit on other nodes only, or give
    /// the ingestor instances without it. What the unit kept would then wait here for nothing: it
    /// is discarded and reported, and the sender of a request an endpoint kept is refused and turns
    /// to a node that runs the ingestor.
    pub(super) async fn retire_unassigned_ingestors(
        &self,
        domain: &DomainName,
        local_node_id: &ClusterNodeName,
    ) {
        let revision = match self.inner.executions.get(domain) {
            Some(execution) => execution.revision.clone(),
            None => return,
        };
        let dispatcher = self.inner.remote_dispatcher.load_full();
        for unit in self.quiescent_ingestor_units(domain) {
            if self.inner.ingestors.contains_key(&unit) {
                continue;
            }
            let end = match revision.nodes.get(&unit.entity.node) {
                None => IngestorQuiesceEnd::InputRetired,
                Some(_) if revision.released_ingestors.contains(&unit.entity) => {
                    IngestorQuiesceEnd::InputRetired
                }
                Some(node)
                    if Self::scheduled_unit_executes_locally(
                        node,
                        unit.unit,
                        Some(local_node_id),
                    ) =>
                {
                    continue;
                }
                Some(_) => IngestorQuiesceEnd::Stopped,
            };
            let ingestor = IngestorName::from(unit.entity.identifier());
            let Some(control) = self.ingestor_quiesce_control(domain, &ingestor, unit.unit) else {
                continue;
            };
            self.remove_ingestor_quiescence(domain, &ingestor, unit.unit, end)
                .await;
            self.inner.metrics.remove_ingestor_quiesce(
                domain,
                &ingestor,
                unit.unit,
                dispatcher.as_deref().map(RemoteDispatcher::local_node_id),
                control.entity(),
            );
        }
    }

    pub(super) async fn start_missing_domain_ingestors(
        &self,
        domain: &DomainName,
    ) -> error_stack::Result<(), IngestorStartError> {
        loop {
            nervix_primitives::task::consume_budget().await;
            match self.next_scheduled_ingestor_start_plan(IngestorStartScope::Domain(domain)) {
                ScheduledIngestorStart::Plan(plan) => self.start_ingestor(&plan).await?,
                ScheduledIngestorStart::Complete => break,
            }
        }
        Ok(())
    }

    pub(crate) async fn start_running_domain_ingestors(
        &self,
    ) -> error_stack::Result<(), IngestorStartError> {
        let _application = self.inner.schedule_application.lock().await;
        loop {
            nervix_primitives::task::consume_budget().await;
            match self.next_scheduled_ingestor_start_plan(IngestorStartScope::Node) {
                ScheduledIngestorStart::Plan(plan) => self.start_ingestor(&plan).await?,
                ScheduledIngestorStart::Complete => break,
            }
        }
        // Every ingestor this node should run is running now, so the endpoint of a client ingestor
        // that is not running here ends its producers for good.
        let dispatcher = self.inner.remote_dispatcher.load();
        if let Some(dispatcher) = dispatcher.as_deref() {
            self.reconcile_client_ingestor_endpoints(dispatcher.local_node_id())
                .await;
        }
        Ok(())
    }

    /// The plan of the next ingestor of `scope` this node executes but does not run, from the plans
    /// its running domains installed with their schedules.
    pub(super) fn next_scheduled_ingestor_start_plan(
        &self,
        scope: IngestorStartScope<'_>,
    ) -> ScheduledIngestorStart {
        let dispatcher = self.inner.remote_dispatcher.load();
        let local_node_id = dispatcher.as_deref().map(RemoteDispatcher::local_node_id);
        let mut domains = self
            .inner
            .executions
            .iter()
            .map(|entry| entry.key().clone())
            .filter(|domain| scope.reaches(domain))
            .collect::<Vec<_>>();
        domains.sort_by(|left, right| left.as_str().cmp(right.as_str()));

        for domain in domains {
            if self
                .inner
                .domains
                .get(&domain)
                .is_some_and(|state| !matches!(state.status, nervix_models::DomainStatus::Running))
            {
                continue;
            }
            let Some(execution) = self.inner.executions.get(&domain) else {
                continue;
            };
            if execution.passive_only {
                continue;
            }
            let mut local_plans = Vec::new();
            for plan in execution.revision.entrypoints.ingestors() {
                if !scope.holds(&plan.ingestor) {
                    continue;
                }
                // An ingestor the committed revision dropped only runs on until it ends.
                let unit = plan.ingestor.runtime_key();
                if execution.revision.released_ingestors.contains(&unit.entity) {
                    continue;
                }
                let identity =
                    NodeRef::new(ModelKind::Ingestor, ModelName::from(&plan.ingestor.name));
                let node = execution.revision.nodes.get(&identity).assured(
                    "every domain execution is installed and updated with the entrypoint plans \
                     decided from its planned revision",
                );
                if Self::scheduled_unit_executes_locally(node, plan.ingestor.unit, local_node_id) {
                    local_plans.push(plan.clone());
                }
            }
            drop(execution);

            for plan in local_plans {
                if !self
                    .inner
                    .ingestors
                    .contains_key(&plan.ingestor.runtime_key())
                {
                    return ScheduledIngestorStart::Plan(plan);
                }
            }
        }

        ScheduledIngestorStart::Complete
    }

    /// Stops all locally running units of a logical ingestor for a model or domain operation, a
    /// planned operation that waits for each unit's parametrized tasks to finish what they hold.
    pub(in crate::runtime) async fn stop_ingestor(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
    ) -> error_stack::Result<(), RuntimeError> {
        for unit in self.running_ingestor_units(domain, ingestor) {
            self.stop_ingestor_unit(domain, ingestor, unit, RouteStop::Finish)
                .await?;
        }
        Ok(())
    }

    /// The units of `ingestor` that run on this node.
    pub(in crate::runtime) fn running_ingestor_units(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
    ) -> Vec<Unit> {
        let entity = DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor.clone());
        self.inner
            .ingestors
            .iter()
            .filter(|entry| entry.key().entity == entity)
            .map(|entry| entry.key().unit)
            .collect::<Vec<_>>()
    }

    /// Stops one locally running unit of `ingestor`: its sources end, and its parametrized routes end
    /// as `route_stop` asks, with no limit of their own.
    pub(in crate::runtime) async fn stop_ingestor_unit(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        unit: Unit,
        route_stop: RouteStop,
    ) -> error_stack::Result<(), RuntimeError> {
        self.stop_ingestor_unit_waiting(
            domain,
            ingestor,
            unit,
            route_stop,
            self.graceful_task_stop(),
            IngestorUnitStop::Retained,
        )
        .await
    }

    /// Stops one locally running unit of a dropped `ingestor`, ending any wait of its domain
    /// offsets for state replicas so the drop completes even if a replica already withdrew its
    /// copy.
    pub(in crate::runtime) async fn stop_dropped_ingestor_unit(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        unit: Unit,
        route_stop: RouteStop,
    ) -> error_stack::Result<(), RuntimeError> {
        self.stop_ingestor_unit_waiting(
            domain,
            ingestor,
            unit,
            route_stop,
            self.graceful_task_stop(),
            IngestorUnitStop::Dropped,
        )
        .await
    }

    /// Stops one locally running unit of `ingestor` as [`Self::stop_ingestor_unit`] does, waiting
    /// for its sources as `source_wait` asks: gracefully, within the limit of the node's
    /// termination for its terminal teardown.
    pub(in crate::runtime) async fn stop_ingestor_unit_waiting(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
        unit: Unit,
        route_stop: RouteStop,
        source_wait: TaskStopWait,
        unit_stop: IngestorUnitStop,
    ) -> error_stack::Result<(), RuntimeError> {
        let key = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor.clone()),
            unit,
        );
        let Some((_, runtime)) = self.inner.ingestors.remove(&key) else {
            return Err(Report::new(RuntimeError::IngestorNotRunning {
                domain: domain.clone(),
                ingestor: ingestor.clone(),
                unit,
            }));
        };
        // A batch the unit has in hand can wait for this node's next route, or behind one that does.
        let _waiting = self.wait_for_unit_end(&key);

        // The unit is no longer running, so no later rebind hands it another originator.
        let IngestorRuntime {
            shutdown,
            cut,
            parametrized,
            tasks,
            endpoint_intake,
            domain_offsets,
        } = runtime;
        if route_stop == RouteStop::Now
            && let Some(intake) = &endpoint_intake
        {
            intake.interrupt();
        }
        if shutdown.send(true).is_err() {
            warn!(
                domain = domain.as_str(),
                ingestor = ingestor.as_str(),
                "ingestor shutdown signal had no receiver"
            );
        }
        let enforced = self
            .stop_teardown(domain)
            .is_some_and(|teardown| teardown.enforced)
            || self.stop_was_enforced(domain);
        // Once the ingestor or its domain was dropped, the schedule took the unit from this node,
        // or an enforced stop ended its domain, no replica confirmation may hold the stop back.
        // The stop comes first here too: the source gives up the unconfirmed position, finds the
        // stop and reads nothing again.
        if let Some(offsets) = &domain_offsets {
            let wait_end = if unit_stop == IngestorUnitStop::Dropped {
                Some(OffsetReplicaWaitEnd::Dropped)
            } else if self.run_lost_unit(&key) {
                Some(OffsetReplicaWaitEnd::Superseded)
            } else if enforced {
                Some(OffsetReplicaWaitEnd::StopEnforced)
            } else {
                None
            };
            if let Some(reason) = wait_end {
                offsets.end_waits_for_replicas(reason);
            }
        }
        // The cut follows the stop and the offset wait ending, so a source whose work it ends
        // finds the stop behind it.
        if enforced {
            cut.cancel();
        }
        // A route that waits for the owner of a branch's partition, or for its relay to take the
        // batch in its hand, takes no input, and a source with input for it does not end. So each
        // route learns how it ends before the sources are waited for.
        for route in &parametrized {
            route.begin_stop(route_stop);
        }
        // Every source's tasks end by closing it, so an endpoint source has unbound its routes by
        // the time they have been awaited. They are waited for with no limit of their own, also
        // when an enforced stop cut what the source had in hand and ends the unit's routes at once:
        // a source closes its client, which its own declared deadlines bound, and confirms there
        // what its routes already settled, such as an offset commit. Ending it before that would
        // repeat records nothing cut. Only the limit of the node's termination ends one sooner.
        for task in tasks {
            nervix_primitives::task::consume_budget().await;
            Self::await_shutdown_task(task, source_wait, domain, Some(ingestor), "ingestor").await;
        }
        // The intake holds the routes' senders, so either end of it releases them here, before the
        // routes stop.
        if let Some(intake) = endpoint_intake
            && route_stop != RouteStop::Now
        {
            // A request can still be using the intake the source just unpublished. Keep
            // its routes alive until that handoff ends, under the operation's existing limit.
            let drained = source_wait
                .wait(intake.wait_for_handoffs(), |waited| {
                    warn!(
                        domain = domain.as_str(),
                        ingestor = ingestor.as_str(),
                        waited = %humantime::format_duration(waited),
                        "ingestor is still handing off endpoint requests"
                    );
                })
                .await;
            if !matches!(drained, TaskStopOutcome::Finished(())) {
                intake.interrupt();
            }
        }
        for parametrized in parametrized {
            parametrized.stop(route_stop).await;
        }

        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: domain.clone(),
            state: RuntimeState::BranchAggregated,
            kind: ModelKind::Ingestor,
            identifier: ModelName::from(ingestor),
            unit,
            branch_key: None,
        };
        if let Some(state) = self
            .inner
            .replicated_branch_aggregated_states
            .get(&placement)
        {
            // The checkpoint writer's final write can run after intake teardown. Retain these
            // exact final bytes before withdrawing the ended unit's live metric series.
            state
                .latest_snapshot(&self.inner.metrics)
                .change_context_lazy(|| RuntimeError::build_domain_execution(domain))?;
        }
        let retains_listener = self
            .ingestor_quiesce_control(domain, ingestor, unit)
            .is_some_and(|control| control.listener_replacement.retains_listener());
        if !retains_listener {
            self.inner.ingestor_statuses.remove(&key);
        }
        self.clear_ingestor_readiness(domain, ingestor, unit);
        // A client ingestor's producers outlive this execution until the endpoint learns whether a
        // restart keeps their contract.
        if unit == Unit::SINGLE {
            self.uninstall_client_execution(domain, ingestor);
        }
        if self
            .inner
            .in_flight_by_ingestor
            .get(&key)
            .is_some_and(|tracker| tracker.outstanding() == 0)
        {
            self.inner.in_flight_by_ingestor.remove(&key);
        }
        Ok(())
    }

    /// Binds what every execution of `ingestor` dispatches through: its compiled node filter and
    /// routes over its input schema, and the parametrized entrypoints its routes feed. The input
    /// schema is what a transport's codec decodes its payloads into, as the staged routing
    /// revision installed that codec, or the schema a client ingestor's batches carry.
    pub(in crate::runtime) async fn ingestor_dependencies(
        &self,
        ingestor: &IngestorSpec,
        input: &IngestorInputPlan,
    ) -> error_stack::Result<BoundIngestor, IngestorStartError> {
        let domain = &ingestor.domain;
        /// What the ingestor binds from its domain's execution, read under one lookup.
        struct BindingExecution {
            routing: StdArc<DomainRoutingSnapshot>,
            publication: SharedDomainRouting,
            generation: u64,
        }
        let BindingExecution {
            routing,
            publication,
            generation,
        } = match self.inner.executions.get(domain) {
            Some(execution) => BindingExecution {
                routing: execution.routing.staged(),
                publication: execution.routing.shared(),
                generation: execution.start_version,
            },
            None => {
                return Err(Report::new(
                    IngestorStartError::DomainExecutionUnavailable {
                        domain: domain.clone(),
                        ingestor: ingestor.name.clone(),
                    },
                ));
            }
        };
        let input = match input {
            IngestorInputPlan::Transport(transport) => {
                let Some(codec) = routing.codecs.get(&transport.codec).cloned() else {
                    return Err(Report::new(IngestorStartError::CodecNotInstantiated {
                        domain: domain.clone(),
                        codec: transport.codec.clone(),
                    }));
                };
                BoundIngestorInput::Transport {
                    codec,
                    source: transport.source.clone(),
                }
            }
            IngestorInputPlan::Client(plan) => BoundIngestorInput::Client {
                plan: plan.clone(),
                generation,
            },
        };
        let input_schema = input.schema();
        let programs = ExecutionBuildDeps::from_routing(domain, &routing, self.inner.vm_settings)
            .bind_ingestor(ingestor, &input_schema)
            .change_context_lazy(|| IngestorStartError::Bind {
                domain: domain.clone(),
            })?;
        let relays = RelayRuntimeHandles {
            services: &routing.relay_services,
        };
        let parametrized_templates = relays
            .route_templates(
                ModelKind::Ingestor,
                &ModelName::from(&ingestor.name),
                ingestor.unit,
                &ingestor.routes,
                self.data_plane_settings().immediate_flush_minimum(),
            )
            .change_context_lazy(|| IngestorStartError::Bind {
                domain: domain.clone(),
            })?;
        let dispatcher = self.inner.remote_dispatcher.load();
        let physical_node_id = dispatcher.as_deref().map(RemoteDispatcher::local_node_id);
        let metrics = self.inner.metrics.resolve_unit_node_message_metrics(
            domain,
            ModelKind::Ingestor,
            &ModelName::from(&ingestor.name),
            ingestor.unit,
            physical_node_id,
            "received",
        );
        Ok(BoundIngestor {
            input,
            dependencies: IngestorDependencies {
                routing: publication,
                handles: self
                    .ingest_task_handles(domain, &ingestor.name, ingestor.unit)
                    .change_context_lazy(|| IngestorStartError::Bind {
                        domain: domain.clone(),
                    })?,
                output_routes: programs.routes,
                filter_where: programs.filter_where,
                rate_limit: programs.rate_limit,
                parametrized_templates,
                metrics,
            },
        })
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::{collections::BTreeMap, num::NonZeroU64};

    use nervix_models::{
        ClientConfigEntry, ClientName, ClusterNodeName, ClusterSchedule, CodecName,
        CodecWireFormat, CreateClientMqtt, CreateCodec, CreateIngestor, CreateJsonWireSchema,
        CreateRelay, CreateSchema, DomainConfig, DomainPace, DomainState, DomainStatus,
        IngestorEntity, IngestorName, JsonType, MqttIngestMode, MqttIngestor, MqttQos, MqttSession,
        MqttTopicIngestor, ParseAsType, ProcessorOutputs, RelayName, RelayParametrization,
        RouteParametrization, ScheduledDomain, SchemaField, SchemaName, WireSchemaField,
        WireSchemaName,
    };
    use nonzero_ext::nonzero;
    use tracing::instrument::WithSubscriber as _;

    use super::*;
    use crate::captured_logs::CapturedLogs;

    /// A node that runs the MQTT ingestor of one domain. Its instances share one client ID, which
    /// each of them reports as a conflict instead of dialing, so they run without a broker.
    struct MqttIngestorNode {
        runtime: Runtime,
        domain: DomainName,
        ingestor: IngestorName,
    }

    impl MqttIngestorNode {
        async fn new() -> Self {
            let runtime = runtime_with_dns().await;
            let domain = domain("default");
            runtime.sync_domains(&BTreeMap::from([(
                domain.clone(),
                DomainState {
                    labels: nervix_models::EntityLabels::default(),
                    id: domain.clone(),
                    config: DomainConfig {
                        pace: DomainPace::Unpaced,
                    },
                    status: DomainStatus::Running,
                    start_version: 0,
                    last_start: nervix_models::DomainStartPoint::Resume,
                    clock: None,
                    stop: None,
                },
            )]));
            Self {
                runtime,
                domain,
                ingestor: named("mqtt_notifications"),
            }
        }

        /// The domain with `instances` instances of its ingestor, which declares `quiesce`, all
        /// placed on this node.
        fn scheduled(
            &self,
            instances: NonZeroU64,
            quiesce: nervix_models::IngestQuiesceMode,
        ) -> ScheduledDomain {
            let schema = named::<SchemaName>("notification");
            let wire_schema = named::<WireSchemaName>("notification_wire");
            let codec = named::<CodecName>("notification_json");
            let relay = named::<RelayName>("notifications");
            let client = named::<ClientName>("mqtt_main");
            ScheduledDomain::new(
                self.domain.clone(),
                vec![
                    scheduled_model(nervix_models::Model::Schema(CreateSchema {
                        labels: Default::default(),
                        name: schema.clone(),
                        fields: vec![SchemaField {
                            name: named("user_id"),
                            ty: ParseAsType::I64,
                            optional: false,
                            sensitive: false,
                        }],
                    })),
                    scheduled_model(nervix_models::Model::WireJsonSchema(CreateJsonWireSchema {
                        labels: Default::default(),
                        name: wire_schema.clone(),
                        strictness: Default::default(),
                        fields: vec![WireSchemaField {
                            name: named("user_id"),
                            ty: JsonType::Integer,
                            optional: false,
                        }],
                    })),
                    scheduled_model(nervix_models::Model::Codec(CreateCodec {
                        labels: Default::default(),
                        name: codec.clone(),
                        wire_format: CodecWireFormat::Json {
                            wire_schema: wire_schema.clone(),
                        },
                        schema: schema.clone(),
                        encoding_rules: Vec::new(),
                    })),
                    scheduled_model(nervix_models::Model::Relay(CreateRelay {
                        labels: Default::default(),
                        memory_request: None,
                        name: relay.clone(),
                        schema: schema.clone(),
                        buffer: nonzero!(2usize),
                        parametrization: RelayParametrization::unparametrized(),
                        materialized_state: None,
                    })),
                    scheduled_model(nervix_models::Model::ClientMqtt(CreateClientMqtt {
                        labels: Default::default(),
                        name: client.clone(),
                        mount: None,
                        config: vec![
                            ClientConfigEntry {
                                key: "addr".to_string(),
                                value: "mqtt://127.0.0.1:1883".to_string(),
                            },
                            ClientConfigEntry {
                                key: "client_id".to_string(),
                                value: "fixed-client".to_string(),
                            },
                        ]
                        .into(),
                    })),
                    scheduled_model(nervix_models::Model::Ingestor(CreateIngestor {
                        labels: Default::default(),
                        memory_request: None,
                        name: self.ingestor.clone(),
                        output_routes: with_inherit_all(ProcessorOutputs::single(relay.clone()))
                            .with_flush_policy(FlushPolicy::Each {
                                interval: "100ms".to_string(),
                                max_batch_size: "1MiB".to_string(),
                            })
                            .with_parametrization(RouteParametrization::Unparametrized),
                        input: nervix_models::IngestorInput::Transport(
                            nervix_models::TransportIngestorInput {
                                source: IngestorEntity::Mqtt(MqttIngestor::Topic(
                                    MqttTopicIngestor {
                                        client,
                                        topic: nervix_models::MqttTopicFilter::parse(
                                            "notifications",
                                        )
                                        .expect("valid topic filter"),
                                        instances: nervix_models::IngestorInstances::Count(
                                            instances,
                                        ),
                                        session: MqttSession::Clean,
                                        qos: MqttQos::Qos0,
                                        mode: MqttIngestMode::NoAck,
                                        rate_limits: nervix_models::RateLimits::NONE,
                                        quiesce,
                                    },
                                )),
                                codec: codec.clone(),
                            },
                        ),
                        timestamp_source: None,
                        error_arms: nervix_models::ErrorArms::NONE,
                        filter_where: None,
                    })),
                ],
                Vec::new(),
            )
        }

        /// Applies `scheduled` as the schedule this node learns next.
        async fn apply(&self, scheduled: ScheduledDomain) {
            let applied = self
                .runtime
                .apply_cluster_schedule(
                    &ClusterNodeName::parse("node-1").expect("valid name"),
                    &ClusterSchedule::from_iter([scheduled]),
                )
                .await;
            applied.expect("the node applies the fixture's schedule");
        }

        /// Pauses each of `units`, as a change of the ingestor does before it stops their copies,
        /// and has each keep a payload that arrives then.
        fn keep_a_payload_in_each(&self, units: impl IntoIterator<Item = Unit>) {
            for unit in units {
                let quiesce = self
                    .runtime
                    .engage_ingestor_quiesce(
                        &self.domain,
                        &self.ingestor,
                        unit,
                        IngestorQuiesceCause::EntityHold,
                    )
                    .expect("a running unit has a quiesce");
                let intake = quiesce.intake(
                    BufferedIngestPayload::new(
                        br#"{"user_id":7}"#,
                        BufferedIngestMetadata::without_headers(),
                        Timestamp::from_unix_nanos(1),
                    ),
                    false,
                );
                assert!(matches!(intake, IngestorQuiesceIntake::Buffered));
            }
        }

        /// How many payloads each unit that has a quiesce here keeps.
        fn kept(&self) -> BTreeMap<Unit, usize> {
            let mut kept = BTreeMap::new();
            for unit in self.runtime.quiescent_ingestor_units(&self.domain) {
                let quiesce = self
                    .runtime
                    .ingestor_quiesce_control(&self.domain, &self.ingestor, unit.unit)
                    .expect("nothing ends a quiesce while the test reads it");
                kept.insert(unit.unit, quiesce.counters().buffered_records);
            }
            kept
        }

        /// The value of each series of `family` this node publishes, by its instance.
        fn series(&self, family: &str) -> BTreeMap<String, String> {
            let mut series = BTreeMap::new();
            for line in self.runtime.inner.metrics.prometheus_text().lines() {
                let Some(sample) = line.strip_prefix(family) else {
                    continue;
                };
                let (labels, value) = sample
                    .rsplit_once(' ')
                    .expect("a sample ends with its value");
                let (_, instance) = labels
                    .split_once("instance=\"")
                    .expect("an ingestor's series names its instance");
                let (instance, _) = instance
                    .split_once('"')
                    .expect("a label's value ends with a quote");
                series.insert(instance.to_string(), value.to_string());
            }
            series
        }
    }

    /// What a pause buffer keeps, for a pause that a test engages itself.
    fn buffering() -> nervix_models::IngestQuiesceMode {
        nervix_models::IngestQuiesceMode::Buffer {
            max_size: "1MiB".to_string(),
            overflow: nervix_models::IngestQuiesceOverflow::DropOldest,
        }
    }

    fn instance(index: u64) -> Unit {
        Unit::try_instance(index).assured("the fixture index fits the execution-unit range")
    }

    /// Fewer instances leave a unit without a next copy. What that unit kept ends with it, and the
    /// node says how much it was. The other units go on, so each keeps its payload for its next
    /// copy, and its pause buffer stays in the node's metrics.
    #[nervix_primitives::test]
    async fn an_instance_that_a_change_removes_ends_what_it_kept_and_the_node_reports_it() {
        let node = MqttIngestorNode::new().await;
        node.apply(node.scheduled(nonzero!(3u64), buffering()))
            .await;
        node.keep_a_payload_in_each([instance(0), instance(1), instance(2)]);

        let logs = CapturedLogs::default();
        node.apply(node.scheduled(nonzero!(2u64), buffering()))
            .with_subscriber(logs.subscriber())
            .await;

        assert_eq!(
            node.kept(),
            BTreeMap::from([(instance(0), 1), (instance(1), 1)])
        );
        let one_each = BTreeMap::from([
            ("0".to_string(), "1".to_string()),
            ("1".to_string(), "1".to_string()),
        ]);
        assert_eq!(
            node.series("nervix_ingestor_quiesce_buffered_records{"),
            one_each
        );
        assert_reports_one_discarded_payload(&logs.contents(), instance(2));
    }

    /// A unit that runs on another node from now on has its next copy there. What it kept here ends
    /// with it, and this node says how much it was. The unit that stays keeps its payload.
    #[nervix_primitives::test]
    async fn an_instance_that_another_node_takes_over_ends_what_it_kept_and_the_node_reports_it() {
        let node = MqttIngestorNode::new().await;
        // A node stops the units a schedule places elsewhere once a cluster gave it its own name.
        attach_loopback_cluster(
            &node.runtime,
            &ClusterNodeName::parse("node-1").expect("valid name"),
        )
        .await;
        node.apply(node.scheduled(nonzero!(2u64), buffering()))
            .await;
        node.keep_a_payload_in_each([instance(0), instance(1)]);

        let elsewhere = ClusterNodeName::parse("node-2").expect("valid name");
        let mut moved = node.scheduled(nonzero!(2u64), buffering());
        let unit = NodeUnitRef::new(
            NodeRef::new(ModelKind::Ingestor, ModelName::from(&node.ingestor)),
            instance(1),
        );
        let placed = moved
            .placement
            .unit_mut(&unit)
            .expect("the schedule places every instance");
        placed.primary_node = Some(elsewhere.clone());
        placed.assigned_nodes = vec![elsewhere];
        let logs = CapturedLogs::default();
        node.apply(moved).with_subscriber(logs.subscriber()).await;

        assert_eq!(node.kept(), BTreeMap::from([(instance(0), 1)]));
        let one = BTreeMap::from([("0".to_string(), "1".to_string())]);
        assert_eq!(
            node.series("nervix_ingestor_quiesce_buffered_records{"),
            one
        );
        assert_reports_one_discarded_payload(&logs.contents(), instance(1));
    }

    /// Asserts that `logs` report once that a node discarded a payload, the one `unit` kept.
    fn assert_reports_one_discarded_payload(logs: &str, unit: Unit) {
        let reports = logs
            .lines()
            .filter(|line| line.contains("discarded the payloads its pause buffer retained"))
            .collect::<Vec<_>>();
        assert_eq!(reports.len(), 1, "one unit ended: {logs}");
        let report = reports[0];
        assert!(
            report.contains("ingestor=\"mqtt_notifications\""),
            "{report}"
        );
        assert!(report.contains(&format!("unit={unit:?}")), "{report}");
        assert!(report.contains("payloads=1"), "{report}");
    }

    #[nervix_primitives::test]
    async fn scheduled_mqtt_client_id_conflicts_are_visible_on_describe() {
        let MqttIngestorNode {
            runtime,
            domain,
            ingestor,
        } = {
            let node = MqttIngestorNode::new().await;
            node.apply(node.scheduled(nonzero!(2u64), nervix_models::IngestQuiesceMode::Drop))
                .await;
            node
        };

        // Each instance reports the conflict when its source loop first tries to resume, so the
        // status is read until it shows it, within a bound generous enough for a loaded machine.
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let describe = runtime
                .describe_local_ingestor(
                    &domain,
                    &ingestor,
                    Unit::FIRST_INSTANCE,
                    nervix_models::IngestorEntityKind::Mqtt(
                        nervix_models::MqttIngestorEntity::Topic,
                    ),
                )
                .expect("describe should succeed for scheduled ingestor");
            assert!(describe.running);
            let reported = describe.connection_error.as_deref().is_some_and(|error| {
                error.contains("MQTT client_id 'fixed-client' is shared by 2 instances")
            });
            if reported {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "describe should expose mqtt client_id conflict, got {:?}",
                describe.connection_error
            );
            sleep(Duration::from_millis(20)).await;
        }
    }

    #[nervix_primitives::test]
    async fn stopping_an_intake_unit_that_is_not_running_names_it() {
        let runtime = Runtime::default();

        let error = runtime
            .stop_ingestor_unit(
                &domain("default"),
                &named::<IngestorName>("mqtt_notifications"),
                Unit::try_instance(2).assured("the fixture index fits the execution-unit range"),
                RouteStop::Finish,
            )
            .await
            .expect_err("no ingestor runs before one starts");

        assert_eq!(
            format!("{error:#}"),
            "ingestor 'mqtt_notifications' in domain 'default' instance 2 is not running"
        );
    }
}
