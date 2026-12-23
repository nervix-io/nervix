//! The holds an entity swap engages and the stops it makes before and between them, upstream first.
//!
//! Layer: data plane.
//! - **Owns.** Stopping, before a swap holds any relay, the generator and ingestor units upstream
//!   of the relays it holds. Going through the swap's decided order: holding every relay the swap
//!   holds, ending each relay owner that leaves this node once its relay is held, and stopping each
//!   reingestor, processor and emitter the swap replaces once its input relays are held.
//! - **Depends on.** The swap's decided stop order, the unit stops of each kind, the local entity
//!   gates, the relay owner tasks and the swap journal that restores what a failed swap stopped.
//! - **Must not know.** How a part finishes the work it holds, placement decisions, or what the
//!   swap replaces under its holds.
//!
//! A swap holds the input relays of every part it replaces until it ends, and a part that stops
//! delivers what it holds before it ends, with no limit of its own. A part that delivered into a
//! relay the swap already holds would wait for the swap while the swap waited for it, so the swap
//! follows the rows. Before any hold it stops the generators it replaces and the ingestor units
//! whose rows reach a relay it holds. Then it goes downstream: it holds each relay before anything
//! that reads the relay stops, and stops each part it replaces that reads relays before it holds a
//! relay that part writes into. A relay owner that ends with the swap ends as soon as its relay is
//! held: it hands on what its buffer holds while every reader of the relay still runs and no relay
//! further down is held. A domain's graph has no loops, so a stop never waits for a hold the same
//! swap engaged.
//!
//! Relays that come one after another with nothing ending between them are held together, so a node
//! on which nothing ends holds every relay at once. Every node goes through the same order, and
//! what an end waits for on another node lies further down that order than anything held here, so no
//! two nodes wait for each other's holds.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "an entity swap of schedule publication holds each relay and stops each replaced \
                  part once per published revision"
    )
)]

use error_stack::ResultExt as _;

use super::{
    entity_gate::EntityGateHold,
    entity_swap::ProcessorChange,
    entity_swap_restore::{EntitySwapJournal, EntitySwapStep, IngestorSwap, RelayOwnerStops},
    *,
};

/// What the holds and stops of a swap read: the parts it replaces, the relays it holds and the
/// order it goes through both in.
#[derive(Clone, Copy)]
pub(super) struct SwapStops<'a> {
    /// The change the swap applies, with the order it stops parts and holds relays in.
    pub(super) change: &'a EntitySwapExecution,
    /// Every node the swap replaces on this cluster node, in node order.
    pub(super) entities: &'a [NodeRef],
    /// The nodes among them the change replaces, so with every unit they run.
    pub(super) explicitly_replaced: &'a BTreeSet<NodeRef>,
    /// The reassigned nodes, in node order.
    pub(super) reassignments: &'a [NodeRef],
    /// Every relay the swap holds.
    pub(super) relays: &'a BTreeSet<RelayName>,
    /// The relays among them whose preceding routes the swap ends as it holds them.
    pub(super) forced_recovery: &'a ForcedRecoveryRoutes,
    /// What the swap holds back, which every hold it engages fences the same way.
    pub(super) targets: &'a EntityGateTargets,
    pub(super) local_node_id: Option<&'a ClusterNodeName>,
}

/// The relays whose preceding routes a swap ends as it holds them, because a forced recovery takes
/// them or their consumers over, with where the swap's revision routes them.
pub(super) struct ForcedRecoveryRoutes {
    pub(super) relays: BTreeSet<RelayName>,
    /// The consumers on other nodes the revision gives each relay this node owns, computed once for
    /// all the holds of the swap. Empty where no relay is recovered.
    pub(super) remote_consumers: HashMap<RelayName, Vec<RemoteRuntimeConsumer>>,
}

impl ForcedRecoveryRoutes {
    pub(super) fn of(
        change: &EntitySwapExecution,
        revision: &ExecutionRevision,
        local_node_id: Option<&ClusterNodeName>,
    ) -> Self {
        let relays = BTreeSet::from_iter(change.forced_recovery_relays.iter().cloned());
        let remote_consumers = match local_node_id {
            Some(local_node_id) if !relays.is_empty() => {
                Runtime::remote_runtime_consumers_for_revision(revision, local_node_id)
            }
            _ => HashMap::default(),
        };
        Self {
            relays,
            remote_consumers,
        }
    }
}

impl SwapStops<'_> {
    /// Every hold of the swap, and every stop of a part that reads relays, in the order the swap
    /// makes them: those the decided order names, upstream first, then the relays it leaves out and
    /// after them the parts. The order decided with the change names every part of it the domain
    /// runs, so a part it leaves out is one the installed execution lacks, which its stop reports.
    fn steps(self) -> Vec<SwapStopStep> {
        let mut steps = Vec::new();
        let mut held = BTreeSet::new();
        let mut stopped = BTreeSet::new();
        for step in self.change.stop_order.steps() {
            let taken = match step {
                SwapStopStep::Hold(relay) => self.relays.contains(relay) && held.insert(relay),
                SwapStopStep::Stop(part) => {
                    self.entities.binary_search(part).is_ok() && stopped.insert(part)
                }
            };
            if taken {
                steps.push(step.clone());
            }
        }
        for relay in self.relays {
            if !held.contains(relay) {
                steps.push(SwapStopStep::Hold(relay.clone()));
            }
        }
        for part in self.entities {
            if SwapStopOrder::orders(part.kind) && !stopped.contains(part) {
                steps.push(SwapStopStep::Stop(part.clone()));
            }
        }
        steps
    }

    /// What the change does to `processor`, one of the nodes the swap replaces.
    fn processor_change(&self, processor: &NodeRef) -> ProcessorChange {
        ProcessorChange::of(
            self.change,
            processor,
            self.explicitly_replaced.contains(processor),
        )
    }
}

impl Runtime {
    /// Stops, before the swap holds any relay, the generator units it replaces and the ingestor
    /// units it stops whose rows reach a relay it holds. Each finishes what it holds into relays
    /// nobody holds yet, with no limit of its own, and every stop is recorded in `journal` so a
    /// swap that fails afterwards starts the unit again.
    pub(super) async fn stop_swap_sources(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
        stops: SwapStops<'_>,
        journal: &mut EntitySwapJournal,
    ) -> error_stack::Result<(), RuntimeError> {
        for entity in stops.entities {
            nervix_primitives::task::consume_budget().await;
            if entity.kind != ModelKind::Generator {
                continue;
            }
            self.stop_swapped_generator_units(
                domain,
                entity,
                revision,
                stops.explicitly_replaced.contains(entity),
                stops.local_node_id,
                journal,
            )
            .await?;
        }
        let mut identities = StagedIdentities::default();
        for ingestor in self.ingestors_stopping_before_holds(domain, revision, stops) {
            nervix_primitives::task::consume_budget().await;
            if ingestor.takes_desired_identity {
                identities.install(
                    self,
                    revision,
                    &NodeRef::new(ModelKind::Ingestor, ModelName::from(&ingestor.name)),
                    journal,
                );
            }
            let step = journal.record(IngestorSwap::new(ingestor.name.clone()));
            for unit in ingestor.units {
                nervix_primitives::task::consume_budget().await;
                self.stop_ingestor_unit(domain, &ingestor.name, unit, RouteStop::Finish)
                    .await
                    .change_context_lazy(|| RuntimeError::build_domain_execution(domain))?;
                journal.step(step).record_stopped(unit);
                journal.record_stopped_before_holds(DomainNodeUnitRef::new(
                    DomainNodeRef::node_in(
                        domain.clone(),
                        ModelKind::Ingestor,
                        ingestor.name.clone(),
                    ),
                    unit,
                ));
            }
        }
        Ok(())
    }

    /// The running ingestor units the swap stops whose rows reach a relay it holds: every unit
    /// of an ingestor it replaces or whose layout `revision` changes, and every unit of a
    /// reassigned ingestor that `revision` no longer runs here.
    fn ingestors_stopping_before_holds(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
        stops: SwapStops<'_>,
    ) -> Vec<IngestorUnitStops> {
        /// Why the swap stops an ingestor's units on this node. A later variant wins over an earlier
        /// one for the same ingestor.
        #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
        enum IngestorStop {
            /// The ingestor was reassigned: the units `revision` no longer runs here stop.
            Leaving,
            /// The swap replaces the ingestor: every unit stops.
            Replaced,
            /// `revision` changes the ingestor's layout: every unit stops, under the identities
            /// installed before the swap, since a unit the new layout removes has none after it.
            Layout,
        }

        let mut candidates = BTreeMap::<IngestorName, IngestorStop>::new();
        let mut propose = |name: IngestorName, stop: IngestorStop| {
            let current = candidates.entry(name).or_insert(stop);
            *current = (*current).max(stop);
        };
        for entity in stops.reassignments {
            if entity.kind == ModelKind::Ingestor {
                propose(
                    IngestorName::from(&entity.identifier),
                    IngestorStop::Leaving,
                );
            }
        }
        for entity in stops.entities {
            if entity.kind == ModelKind::Ingestor {
                propose(
                    IngestorName::from(&entity.identifier),
                    IngestorStop::Replaced,
                );
            }
        }
        for ingestor in self.replaced_ingestor_layouts(domain, Some(revision)) {
            propose(ingestor, IngestorStop::Layout);
        }
        let mut stopping = Vec::new();
        for (name, stop) in candidates {
            if !stops.change.stop_order.stops_before_holds(&name) {
                continue;
            }
            let desired = revision
                .nodes
                .get(&NodeRef::new(ModelKind::Ingestor, ModelName::from(&name)));
            let mut units = Vec::new();
            for unit in self.running_ingestor_units(domain, &name) {
                let stops_here = match (stop, desired) {
                    (IngestorStop::Replaced | IngestorStop::Layout, _)
                    | (IngestorStop::Leaving, None) => true,
                    (IngestorStop::Leaving, Some(node)) => {
                        !Self::scheduled_unit_executes_locally(node, unit, stops.local_node_id)
                    }
                };
                if stops_here {
                    units.push(unit);
                }
            }
            if !units.is_empty() {
                stopping.push(IngestorUnitStops {
                    name,
                    units,
                    takes_desired_identity: stop != IngestorStop::Layout,
                });
            }
        }
        stopping
    }

    /// Holds every relay the swap holds, and stops each relay owner that leaves this node and each
    /// reingestor, processor and emitter the swap replaces between those holds, upstream first.
    ///
    /// Whatever ends delivers what it still holds first. When its turn comes, the swap holds the
    /// relays it takes its rows from, so nothing new reaches it, and none it delivers into. Every
    /// stop is recorded in `journal`, and every hold joins `holds`, where it stays engaged until the
    /// swap ends, also when a later hold cannot be fenced or a later stop fails.
    ///
    /// Every such part the swap replaces goes through its stop, also where none of it runs here, so
    /// a swap of a part the installed execution lacks fails, naming it, before anything starts in
    /// its place.
    pub(super) async fn hold_and_stop_upstream_first(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
        stops: SwapStops<'_>,
        holds: &mut Vec<EntityGateHold>,
        journal: &mut EntitySwapJournal,
    ) -> error_stack::Result<(), RuntimeError> {
        let mut identities = StagedIdentities::default();
        // The relays whose turn has come since the last hold. Until something here ends, nothing
        // needs them held, so they wait to be held together.
        let mut due = Vec::new();
        for step in stops.steps() {
            nervix_primitives::task::consume_budget().await;
            match step {
                SwapStopStep::Hold(relay) => {
                    let leaving = match self.inner.executions.get(domain) {
                        Some(execution) => Self::leaving_relay_owners(
                            &execution,
                            revision,
                            &relay,
                            stops.local_node_id,
                        ),
                        None => BTreeSet::new(),
                    };
                    due.push(relay.clone());
                    if leaving.is_empty() {
                        continue;
                    }
                    let relays = std::mem::take(&mut due);
                    self.hold_swapped_relays(domain, revision, stops, &relays, holds)
                        .await?;
                    self.end_leaving_relay_owners(domain, &relay, leaving, journal)
                        .await?;
                }
                SwapStopStep::Stop(part) => {
                    let ends_here = self.part_ends_here(domain, revision, stops, &part);
                    if ends_here {
                        let relays = std::mem::take(&mut due);
                        self.hold_swapped_relays(domain, revision, stops, &relays, holds)
                            .await?;
                        identities.install(self, revision, &part, journal);
                    }
                    match part.kind {
                        ModelKind::Reingestor => {
                            self.stop_swapped_reingestor(domain, &part, revision, journal)
                                .await?;
                            // Where the reingestor does not run here, the swap reaches its fault
                            // once it starts the replacement.
                            #[cfg(feature = "testing")]
                            if ends_here {
                                self.hold_or_fail_entity_swap(domain, &part, stops.local_node_id)
                                    .await?;
                            }
                        }
                        ModelKind::Emitter => {
                            self.stop_swapped_emitter(
                                domain,
                                &part,
                                revision,
                                stops.explicitly_replaced.contains(&part),
                                stops.local_node_id,
                                journal,
                            )
                            .await?;
                        }
                        _ => {
                            self.stop_swapped_processor(
                                domain,
                                &part,
                                revision,
                                stops.processor_change(&part),
                                stops.local_node_id,
                                journal,
                            )
                            .await?;
                        }
                    }
                }
            }
        }
        self.hold_swapped_relays(domain, revision, stops, &due, holds)
            .await
    }

    /// Holds `relays` for the swap and waits for what already entered them, for as long as one
    /// entity gate may take.
    ///
    /// The swap changes the routes an owner's fan-out reads, so it holds that hand-on back too. The
    /// fan-out waits for the swap rather than being refused: nothing the swap waits for waits for
    /// that fan-out. A producer enters a relay only once the owner's buffer has room for its batch,
    /// so the fence never waits for one that waits for the owner.
    async fn hold_swapped_relays(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
        stops: SwapStops<'_>,
        relays: &[RelayName],
        holds: &mut Vec<EntityGateHold>,
    ) -> error_stack::Result<(), RuntimeError> {
        if relays.is_empty() {
            return Ok(());
        }
        let mut hold = self.engage_entity_unit_gates(
            domain,
            relays,
            stops.targets,
            EntityGateLease {
                deadline: Instant::now() + self.entity_gate_deadline(),
                reason: "local scheduled node swap",
            },
            RelayDispatchGateHold::ProducersAndHandOn,
        );
        if let Some(local_node_id) = stops.local_node_id {
            self.fence_forced_recovery_routes(
                domain,
                revision,
                relays,
                stops.forced_recovery,
                local_node_id,
            );
        }
        let fenced = hold.wait_quiescent().await;
        holds.push(hold);
        if !fenced {
            return Err(Report::new(ExecutionBuildError::GateFenceTimeout)
                .change_context(RuntimeError::build_domain_execution(domain)));
        }
        Ok(())
    }

    /// The units of `relay` whose owner `execution` runs here and `revision` ends: every one when
    /// `revision` divides the relay into other units, which get owners of their own, and otherwise
    /// each unit `revision` places on another node than `local_node_id`.
    pub(super) fn leaving_relay_owners(
        execution: &DomainExecution,
        revision: &ExecutionRevision,
        relay: &RelayName,
        local_node_id: Option<&ClusterNodeName>,
    ) -> BTreeSet<Unit> {
        let mut leaving = BTreeSet::new();
        let (Some(services), Some(desired)) = (
            execution.relay_services.get(relay),
            revision.activation.relays.get(relay),
        ) else {
            return leaving;
        };
        let repartitioned =
            services.partitioning != RelayPartitioning::of(Some(&desired.parametrization));
        let placed = revision
            .nodes
            .get(&NodeRef::new(ModelKind::Relay, ModelName::from(relay)));
        for unit in execution.relay_owner_units(relay) {
            let leaves = match (local_node_id, placed) {
                _ if repartitioned => true,
                (Some(local), Some(placed)) => !placed.unit_executes_on(unit, local),
                (None, _) | (_, None) => false,
            };
            if leaves {
                leaving.insert(unit);
            }
        }
        leaving
    }

    /// Ends the owner of each unit of `relay` that `leaving` names, whose relay the swap holds.
    /// Each first hands on what its buffer still holds, along the routes the relay has: every
    /// reader of the relay still runs, and the swap holds no relay further down.
    async fn end_leaving_relay_owners(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        leaving: BTreeSet<Unit>,
        journal: &mut EntitySwapJournal,
    ) -> error_stack::Result<(), RuntimeError> {
        let step = journal.record(RelayOwnerStops::new(relay.clone()));
        // Every leaving unit's owner ends, even after one fails as it drains: each is waited for
        // until it has ended, and a restore starts each again.
        let mut drain_failure = None;
        for unit in leaving {
            nervix_primitives::task::consume_budget().await;
            let owner = self
                .inner
                .executions
                .get_mut(domain)
                .and_then(|mut execution| {
                    execution
                        .relay_owner_tasks
                        .remove(&RelayUnitRef::new(relay.clone(), unit))
                });
            let Some(owner) = owner else {
                continue;
            };
            let stopped = owner.stop(self.graceful_task_stop()).await;
            journal.step(step).record_stopped(unit);
            if let Err(error) = stopped
                && drain_failure.is_none()
            {
                drain_failure = Some(error);
            }
        }
        match drain_failure {
            Some(error) => Err(error
                .change_context(ExecutionBuildError::DrainRelay {
                    relay: relay.clone(),
                })
                .change_context(RuntimeError::build_domain_execution(domain))),
            None => Ok(()),
        }
    }

    /// Whether the swap stops anything of the reingestor, processor or emitter `part` on this node.
    fn part_ends_here(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
        stops: SwapStops<'_>,
        part: &NodeRef,
    ) -> bool {
        if part.kind == ModelKind::Reingestor {
            return self.reingestor_runs_here(domain, part);
        }
        let running = self.running_units_to_swap(
            domain,
            part,
            revision,
            stops.explicitly_replaced.contains(part),
            stops.local_node_id,
        );
        !running.is_empty()
    }

    /// Whether this node runs any task or parametrized entrypoint of the reingestor `entity`.
    fn reingestor_runs_here(&self, domain: &DomainName, entity: &NodeRef) -> bool {
        let Some(execution) = self.inner.executions.get(domain) else {
            return false;
        };
        execution.reingestor_tasks.contains_key(entity)
            || execution
                .parametrized_entrypoints
                .contains_key(&entity.identifier)
    }
}

/// The running units of one ingestor the swap stops before it holds any relay.
struct IngestorUnitStops {
    name: IngestorName,
    units: Vec<Unit>,
    /// Whether the units stop under the identities `revision` gives them, as they would once the
    /// swap installs every identity: those of an ingestor the swap replaces or moves.
    takes_desired_identity: bool,
}

/// The state identities one stage of a swap installed early, for the parts it stops before the
/// swap installs every identity.
///
/// A part writes its last state as it stops, and its replacement reads that state under the
/// identity the swap installs. So a part the swap replaces or moves stops under that identity even
/// when it stops before the swap installs every other one. The first identity a stage installs is
/// recorded in the journal, so a swap that fails afterwards installs the previous identities again.
#[derive(Default)]
struct StagedIdentities {
    journaled: bool,
}

impl StagedIdentities {
    fn install(
        &mut self,
        runtime: &Runtime,
        revision: &ExecutionRevision,
        node: &NodeRef,
        journal: &mut EntitySwapJournal,
    ) {
        if !self.journaled {
            journal.record_step(EntitySwapStep::StateIdentities);
            self.journaled = true;
        }
        runtime.install_state_identities_of(revision, node);
    }
}

#[cfg(test)]
#[path = "swap_stops_tests.rs"]
mod tests;
