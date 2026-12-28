//! The holds an entity swap engages and the stops it makes before and between them, upstream first.
//!
//! Layer: data plane.
//! - **Owns.** Stopping, before a swap holds any relay, the generator and ingestor units upstream
//!   of the relays it holds. Going through the stages of the swap's decided order: holding the
//!   relays of a stage together, having each owner of one of them that leaves this node hand on
//!   what it holds and ending it, holding back what owners on other nodes route to the readers here
//!   that the swap replaces, and stopping the reingestors, processors and emitters of the stage.
//!   Telling the owners that a forced recovery takes from this node, before all of that, that they
//!   leave. From when on the swap holds back reads of the state those relays keep, and which routes
//!   a pass that fails gives up.
//! - **Depends on.** The swap's decided stop order, the unit stops of each kind, the local entity
//!   gates, the relay owner tasks, the flush of a node's error arms and the swap journal that
//!   restores what a failed swap stopped.
//! - **Must not know.** How a part finishes the work it holds, placement decisions, or what the
//!   swap replaces under its holds.
//!
//! A swap holds the input relays of every part it replaces until it ends, and a part that stops
//! delivers what it holds before it ends, with no limit of its own. A part that delivered into a
//! relay the swap already holds would wait for the swap while the swap waited for it, so the swap
//! follows the rows. Before any hold it stops the generators it replaces and the ingestor units
//! whose rows reach a relay it holds. Then it goes downstream, stage by stage. It holds the relays
//! of a stage and waits until nothing is on its way into or out of them. An owner of one of them
//! that ends with the swap then hands on what its buffer holds, while every reader of the relay
//! here still runs and no relay further down is held, and ends. After that the processors of the
//! stage empty while they still serve, and the parts of the stage stop. A domain's graph has no
//! loops, so the rows of a stage only ever wait for relays the same swap has yet to hold.
//!
//! Only a part whose rows can reach a relay the swap holds stops here. Every other one stops where
//! the swap replaces it, later and in any order: its rows wait for nothing the swap holds.
//!
//! A part may need the state a held relay keeps to finish a row, and a read of it finds nothing
//! while the swap holds such reads back. So the holds of the stages leave reads alone. The swap
//! holds them back once every stage is done, while that state changes hands, and until it ends. The
//! state of a relay unit that a forced recovery takes over from another node is held back from the
//! first stage on: that node is thought to be gone, so a read of what it kept would only fail.
//!
//! An owner on another node goes on routing batches here until that node applies the change too. A
//! part that stops and starts again here takes none of them in between, so from before it stops the
//! swap keeps those batches waiting, and whoever reads the relay once the swap has ended takes
//! them.
//!
//! Every node goes through the same stages and holds each of them apart, also where nothing ends on
//! it, and does the same things in the same order within a stage. A batch a node hands on can wait
//! on another node too, but only for something that comes later in that order there: for a relay of
//! a later stage, or for the readers of the same relay, once the owners there have handed on all
//! they held. So where every node applies the same change, no two of them wait for each other with
//! what they hand on.
//!
//! One kind of delivery is not in that order. A producer whose relay has its owner on another node
//! keeps the relay's gate here from closing for as long as that owner takes to admit the batch,
//! and the owner may wait for its own node's hold of that relay, or for room behind it. So two
//! nodes that swap at once can still keep each other's hold from closing until its time is up. Then
//! the swap fails and is tried again, and nothing is lost.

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
    entity_swap_restore::{EntitySwapJournal, EntitySwapStep, IngestorSwap},
    relay_owner_order::{RelayOwnerHandOnOutcome, RelayOwnerOrder},
    *,
};

mod emptying;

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
    /// The parts whose error arms batch records here for a relay whose owner leaves this node with
    /// the swap.
    pub(super) batching_errors: &'a BTreeSet<NodeRef>,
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
    /// The stages of the decided order, with what the swap holds and replaces of each. A last stage
    /// holds the relays the order leaves out and stops the reingestors it leaves out.
    ///
    /// The order decided with the change names every relay the swap holds and every reingestor it
    /// replaces that the domain runs, so a reingestor it leaves out is one the installed execution
    /// lacks, which its stop reports. A processor or emitter it leaves out delivers into no relay
    /// the swap holds, and ends where the swap replaces it.
    fn stages(self) -> Vec<SwapStopStage> {
        let mut stages = Vec::new();
        let mut held = BTreeSet::new();
        let mut stopped = BTreeSet::new();
        for decided in self.change.stop_order.stages() {
            let mut stage = SwapStopStage::default();
            for relay in &decided.holds {
                if self.relays.contains(relay) {
                    held.insert(relay);
                    stage.holds.push(relay.clone());
                }
            }
            for part in &decided.stops {
                if self.entities.binary_search(part).is_ok() {
                    stopped.insert(part);
                    stage.stops.push(part.clone());
                }
            }
            stages.push(stage);
        }
        let mut last = SwapStopStage::default();
        for relay in self.relays {
            if !held.contains(relay) {
                last.holds.push(relay.clone());
            }
        }
        for part in self.entities {
            if part.kind == ModelKind::Reingestor && !stopped.contains(part) {
                last.stops.push(part.clone());
            }
        }
        stages.push(last);
        stages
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
    /// Arms deferred swap handoffs before the swap stops any source or engages any stage hold:
    /// - Lost-owner handoff on every relay unit a forced recovery takes away from a remote owner,
    ///   so producers flushing their last rows hand off immediately instead of stalling on a dead
    ///   peer.
    /// - Planned-move handoff on every relay unit held closed by a matching pre-commit
    ///   `OwnershipHandoff` gate that a stopping part on this node (or a staying node downstream
    ///   of one) can write into, so a stopping reorderer, correlator, or error arm whose held row
    ///   falls due hands it off immediately instead of deadlocking on the move's own gate or
    ///   contacting a former relay owner that already moved.
    pub(super) fn begin_swap_handoffs(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
        stops: SwapStops<'_>,
    ) -> Vec<SwapHandoffGuard> {
        let mut guards = self.begin_lost_owner_handoffs(domain, revision, stops);
        guards.extend(self.begin_planned_move_handoffs(domain, revision, stops));
        guards
    }

    fn begin_lost_owner_handoffs(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
        stops: SwapStops<'_>,
    ) -> Vec<SwapHandoffGuard> {
        let Some(local_node_id) = stops.local_node_id else {
            return Vec::new();
        };
        if stops.forced_recovery.relays.is_empty() {
            return Vec::new();
        }
        let Some(execution) = self.inner.executions.get(domain) else {
            return Vec::new();
        };
        let mut guards = Vec::new();
        for relay in &stops.forced_recovery.relays {
            let Some(services) = execution.relay_services.get(relay) else {
                continue;
            };
            let leaving =
                Self::leaving_relay_owners(&execution, revision, relay, Some(local_node_id));
            let repartitioned = revision
                .activation
                .relays
                .get(relay)
                .is_some_and(|desired| services.is_repartitioned_by(&desired.parametrization));
            let moved_remote = if repartitioned {
                let mut moved = Vec::new();
                for unit in services.partitioning.units() {
                    if leaving.contains(&unit) {
                        continue;
                    }
                    if let Some(current_owner) = services.owner_of(unit)
                        && current_owner.node != *local_node_id
                    {
                        moved.push((unit, current_owner.node));
                    }
                }
                moved
            } else {
                let node = NodeRef::new(ModelKind::Relay, ModelName::from(relay));
                let desired_owners = match revision.nodes.get(&node) {
                    Some(node) => RelayOwnerRoutes::new(node.unit_execution_nodes()),
                    None => RelayOwnerRoutes::default(),
                };
                services.moved_remote_owners(&desired_owners, &leaving, local_node_id)
            };
            if !moved_remote.is_empty() {
                guards.push(RelayBoundaryServices::begin_lost_owner_handoff(
                    services,
                    &moved_remote,
                ));
            }
        }
        guards
    }

    fn begin_planned_move_handoffs(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
        stops: SwapStops<'_>,
    ) -> Vec<SwapHandoffGuard> {
        let held = self.planned_move_held_relay_units(domain, &stops.change.reassignments);
        if held.is_empty() {
            return Vec::new();
        }
        let Some(execution) = self.inner.executions.get(domain) else {
            return Vec::new();
        };
        // A relay in stage 0 of the decided stop order has no stopping processor, emitter,
        // reingestor, or downstream staying node writing into it; only sources stopped before
        // holds can write there. Leaving stage-0 relays unarmed when no source stops on this node
        // keeps non-stopping upstream sources paused at the planned move's gate.
        let has_stopping_sources = stops
            .entities
            .iter()
            .any(|entity| entity.kind == ModelKind::Generator)
            || !self
                .ingestors_stopping_before_holds(domain, revision, stops)
                .is_empty();
        let mut skip_stage_zero = BTreeSet::new();
        if !has_stopping_sources && let Some(stage) = stops.change.stop_order.stages().first() {
            skip_stage_zero.extend(stage.holds.iter());
        }
        let mut guards = Vec::new();
        for (relay, (units, hold_releases)) in held {
            if skip_stage_zero.contains(&relay) {
                continue;
            }
            let Some(services) = execution.relay_services.get(&relay) else {
                continue;
            };
            let units = units.into_iter().collect::<Vec<_>>();
            guards.push(RelayBoundaryServices::begin_planned_move_handoff(
                services,
                &units,
                hold_releases,
            ));
        }
        guards
    }

    /// Tells the owners of relays that a forced recovery takes from this node that they leave it,
    /// before the swap stops or holds anything.
    ///
    /// Such an owner still hands on the last rows of the parts the swap stops, along the routes the
    /// relay has, and no owner here delivers to the relay's readers after it. So its deliveries
    /// have to know it from the first of those rows on. One that finds its reader's node gone then
    /// waits for that node for as long as it may come back, and one whose reader's node stays
    /// silent is given up. A planned move takes no relay by force, and its owners are told nothing.
    pub(super) fn withdraw_receivers_of_leaving_owners(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
        stops: SwapStops<'_>,
    ) {
        if stops.forced_recovery.relays.is_empty() {
            return;
        }
        let Some(execution) = self.inner.executions.get(domain) else {
            return;
        };
        for relay in stops.relays.intersection(&stops.forced_recovery.relays) {
            let Some(services) = execution.relay_services.get(relay) else {
                continue;
            };
            let leaving =
                Self::leaving_relay_owners(&execution, revision, relay, stops.local_node_id);
            services.withdraw_receivers_of(&leaving);
        }
    }

    /// Stops, before the swap holds any relay, the generator units it replaces and the ingestor
    /// units it stops whose rows reach a relay it holds. Each finishes what it holds into relays
    /// nobody holds yet, with no limit of its own, and so do its error arms for a relay whose owner
    /// leaves this node. Every stop is recorded in `journal` so a swap that fails afterwards starts
    /// the unit again.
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
            self.hand_on_batched_errors(domain, stops, entity).await?;
        }
        let mut identities = StagedIdentities::default();
        for ingestor in self.ingestors_stopping_before_holds(domain, revision, stops) {
            nervix_primitives::task::consume_budget().await;
            let entity = NodeRef::new(ModelKind::Ingestor, ModelName::from(&ingestor.name));
            if ingestor.takes_desired_identity {
                identities.install(self, revision, &entity, journal);
            }
            let step = journal.record(IngestorSwap::new(ingestor.name.clone()));
            for unit in ingestor.units {
                nervix_primitives::task::consume_budget().await;
                self.keep_ingestor_listener(revision, &ingestor.name, unit, stops.local_node_id);
                let route_stop = Self::ingestor_swap_route_stop(
                    revision,
                    &ingestor.name,
                    unit,
                    stops.local_node_id,
                );
                self.stop_ingestor_unit(domain, &ingestor.name, unit, route_stop)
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
            self.hand_on_batched_errors(domain, stops, &entity).await?;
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

    /// Holds every relay the swap holds, and ends each relay owner that leaves this node and each
    /// part the swap's order stops between those holds, stage by stage and upstream first.
    ///
    /// Whatever ends delivers what it still holds first. When its turn comes, the swap holds the
    /// relays it takes its rows from, so nothing new reaches it, and none it delivers into. Before
    /// a part stops that starts again here, the swap also keeps the batches waiting that owners on
    /// other nodes route to it. Every stop is recorded in `journal`, and every hold joins `holds`,
    /// where it stays engaged until the swap ends, also when a later hold cannot be fenced or a
    /// later stop fails.
    ///
    /// A forced recovery takes relays from an owner that is gone. Before this pass begins, the
    /// swap arms lost-owner handoff on those relays so deliveries destined for the departed owner
    /// are handed over to the relay's services on this node immediately instead of waiting for the
    /// departed owner or stalling the swap. Every unit whose preceding routing generation is fenced
    /// as a stage closes its hold is appended to `fenced_routes` so a rollback reopens fresh
    /// generations before releasing holds.
    pub(super) async fn hold_and_stop_upstream_first(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
        stops: SwapStops<'_>,
        holds: &mut Vec<EntityGateHold>,
        fenced_routes: &mut Vec<(RelayName, Vec<Unit>)>,
        journal: &mut EntitySwapJournal,
    ) -> error_stack::Result<(), RuntimeError> {
        Box::pin(self.go_through_stages(domain, revision, stops, holds, fenced_routes, journal))
            .await
    }

    /// The holds and stops of [`Self::hold_and_stop_upstream_first`], up to the first that fails.
    async fn go_through_stages(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
        stops: SwapStops<'_>,
        holds: &mut Vec<EntityGateHold>,
        fenced_routes: &mut Vec<(RelayName, Vec<Unit>)>,
        journal: &mut EntitySwapJournal,
    ) -> error_stack::Result<(), RuntimeError> {
        self.hold_state_reads_of_lost_owners(domain, stops, holds);
        let mut identities = StagedIdentities::default();
        let changing_readers = self.relays_changing_readers(domain, revision, stops);
        let stages = stops.stages();
        let mut ahead = stages.as_slice();
        while let Some((stage, further_down)) = ahead.split_first() {
            nervix_primitives::task::consume_budget().await;
            ahead = further_down;
            self.hold_swapped_relays(domain, revision, stops, &stage.holds, holds, fenced_routes)
                .await?;
            self.end_leaving_relay_owners(domain, revision, stops, &stage.holds, journal)
                .await?;
            self.hold_routed_batches(domain, &changing_readers, &stage.holds, holds)
                .await?;
            // Kept until the parts below have ended: a unit that is still there when this goes away
            // learns that it stays.
            let _leaving = self
                .empty_processors(domain, revision, stops, stage, further_down)
                .await?;
            for part in &stage.stops {
                nervix_primitives::task::consume_budget().await;
                self.stop_part_between_holds(
                    domain,
                    revision,
                    stops,
                    part,
                    &mut identities,
                    journal,
                )
                .await?;
            }
        }
        Ok(())
    }

    /// Holds back reads of the state of each relay unit that a forced recovery takes over from
    /// another node, until the swap ends. That node is thought to be gone, so a read of what it
    /// kept would only fail, while one that is held back waits where its reader declared that it
    /// waits.
    fn hold_state_reads_of_lost_owners(
        &self,
        domain: &DomainName,
        stops: SwapStops<'_>,
        holds: &mut Vec<EntityGateHold>,
    ) {
        let mut lost = Vec::new();
        let mut relays = BTreeSet::new();
        if let Some(execution) = self.inner.executions.get(domain) {
            for member in &stops.change.reassignments {
                if member.node.kind != ModelKind::Relay {
                    continue;
                }
                let relay = RelayName::from(&member.node.identifier);
                if !stops.forced_recovery.relays.contains(&relay) {
                    continue;
                }
                let owned = RelayUnitRef::new(relay.clone(), member.unit);
                if !execution.relay_owner_tasks.contains_key(&owned) {
                    lost.push(member.clone());
                    relays.insert(relay);
                }
            }
        }
        if lost.is_empty() {
            return;
        }
        let targets = EntityGateTargets::Units(lost);
        holds.push(self.engage_state_reads_hold(domain, &relays, &targets));
    }

    /// Holds back reads of the state every relay of the swap keeps, from when the swap begins to
    /// change that state until it ends. Every part that stopped between two holds has finished its
    /// rows by then.
    pub(super) fn hold_state_reads(
        &self,
        domain: &DomainName,
        stops: SwapStops<'_>,
    ) -> EntityGateHold {
        self.engage_state_reads_hold(domain, stops.relays, stops.targets)
    }

    fn engage_state_reads_hold(
        &self,
        domain: &DomainName,
        relays: &BTreeSet<RelayName>,
        targets: &EntityGateTargets,
    ) -> EntityGateHold {
        let relays = relays.iter().cloned().collect::<Vec<_>>();
        self.engage_entity_unit_gates(
            domain,
            &relays,
            targets,
            self.swap_hold_lease(),
            RelayDispatchGateHold::StateReads,
        )
    }

    /// Stops what the swap replaces or moves of the reingestor, processor or emitter `part` on this
    /// node, under the state identity `revision` gives it.
    ///
    /// The part goes through its stop also where none of it runs here, so a swap of a part the
    /// installed execution lacks fails, naming it, before anything starts in its place.
    async fn stop_part_between_holds(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
        stops: SwapStops<'_>,
        part: &NodeRef,
        identities: &mut StagedIdentities,
        journal: &mut EntitySwapJournal,
    ) -> error_stack::Result<(), RuntimeError> {
        let ends_here = self.part_ends_here(domain, revision, stops, part);
        if ends_here {
            identities.install(self, revision, part, journal);
        }
        match part.kind {
            ModelKind::Reingestor => {
                self.stop_swapped_reingestor(domain, part, revision, stops.local_node_id, journal)
                    .await?;
                // Where the reingestor does not run here, the swap reaches its fault once it starts
                // the replacement.
                #[cfg(feature = "testing")]
                if ends_here {
                    self.hold_or_fail_entity_swap(domain, part, stops.local_node_id)
                        .await?;
                }
            }
            ModelKind::Emitter => {
                self.stop_swapped_emitter(
                    domain,
                    part,
                    revision,
                    stops.explicitly_replaced.contains(part),
                    stops.local_node_id,
                    journal,
                )
                .await?;
            }
            _ => {
                self.stop_swapped_processor(
                    domain,
                    part,
                    revision,
                    stops.processor_change(part),
                    stops.local_node_id,
                    journal,
                )
                .await?;
            }
        }
        if ends_here {
            self.hand_on_batched_errors(domain, stops, part).await?;
        }
        Ok(())
    }

    /// Has the error arms of `part`, which has just stopped here, hand on what they batched, where
    /// some of it is for a relay whose owner leaves this node with the swap. Once that owner has
    /// ended, no one here could take it any more. For every other relay it waits with the arms, as
    /// their flush allows, and goes on once the swap has ended.
    ///
    /// The swap holds none of the relays the arms write into yet, so their readers take the records
    /// as they come. The arms may take as long as an entity gate. Where that is not enough, the
    /// swap fails and is tried again; the arms keep what they still have and go on handing it on.
    async fn hand_on_batched_errors(
        &self,
        domain: &DomainName,
        stops: SwapStops<'_>,
        part: &NodeRef,
    ) -> error_stack::Result<(), RuntimeError> {
        if !stops.batching_errors.contains(part) {
            return Ok(());
        }
        let flushes = self
            .inner
            .force_flush_by_domain
            .get(domain)
            .map(|flushes| flushes.value().clone());
        let Some(flushes) = flushes else {
            return Ok(());
        };
        let arms = self.node_quiesce_counters(domain, part.clone());
        let deadline = Instant::now() + self.entity_gate_deadline();
        let handed_on = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout_at(deadline, flushes.flush_units(std::slice::from_ref(&arms)))
        )
        .await;
        match handed_on {
            Ok(()) => Ok(()),
            Err(_) => Err(Report::new(ExecutionBuildError::MessageErrorHandOnStalled {
                node: part.clone(),
            })
            .change_context(RuntimeError::build_domain_execution(domain))),
        }
    }

    /// The parts whose error arms batch records here for one of `relays` whose owner leaves this
    /// node as `revision` takes effect.
    pub(super) fn parts_batching_errors_for_leaving_owners(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
        relays: &BTreeSet<RelayName>,
        local_node_id: Option<&ClusterNodeName>,
    ) -> BTreeSet<NodeRef> {
        let mut left = BTreeSet::new();
        if let Some(execution) = self.inner.executions.get(domain) {
            for relay in relays {
                let leaving =
                    Self::leaving_relay_owners(&execution, revision, relay, local_node_id);
                if !leaving.is_empty() {
                    left.insert(relay.clone());
                }
            }
        }
        if left.is_empty() {
            return BTreeSet::new();
        }
        self.nodes_batching_errors_for(domain, &left)
    }

    /// The relays whose readers here the swap replaces: those a part reads that stops on this node
    /// and starts again here.
    ///
    /// A part that only comes to this node or only leaves it is not among them. A batch that waited
    /// for a part that comes would reach it here although the part's former place had taken it, and
    /// nobody here takes a batch for one that has left. A relay that `revision` divides into other
    /// units is not among them either: a waiting batch would still go by its former unit, whose
    /// number another set of keys has by then.
    fn relays_changing_readers(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
        stops: SwapStops<'_>,
    ) -> BTreeSet<RelayName> {
        let mut changing = BTreeSet::new();
        // A node that knows no cluster node of its own is routed nothing.
        let Some(local_node_id) = stops.local_node_id else {
            return changing;
        };
        for part in stops.explicitly_replaced {
            let reads_batches = matches!(part.kind, ModelKind::Reingestor | ModelKind::Emitter)
                || part.kind.is_processor();
            if !reads_batches || !self.part_ends_here(domain, revision, stops, part) {
                continue;
            }
            let Some(desired) = revision.nodes.get(part) else {
                continue;
            };
            if desired.units_executing_on(local_node_id).is_empty() {
                continue;
            }
            let Some(execution) = self.inner.executions.get(domain) else {
                return changing;
            };
            let Some(installed) = execution.revision.nodes.get(part) else {
                continue;
            };
            for relay in &desired.gate_relays {
                let repartitioned = match (
                    execution.relay_services.get(relay),
                    revision.activation.relays.get(relay),
                ) {
                    (Some(services), Some(planned)) => {
                        services.is_repartitioned_by(&planned.parametrization)
                    }
                    (None, _) | (_, None) => false,
                };
                if installed.gate_relays.contains(relay) && !repartitioned {
                    changing.insert(relay.clone());
                }
            }
        }
        changing
    }

    /// Holds back, for each relay of `stage` that is among `changing_readers`, the batches owners
    /// on other nodes route here, until the swap ends.
    ///
    /// A batch that waits for room at a reader steps back as soon as its gate closes, so this waits
    /// for no reader. A node that swaps at the same time can wait for such a batch: while it holds
    /// the relay itself, or while an owner that leaves it hands on. So this comes after the owners
    /// that leave this node have handed on theirs, and no two nodes wait for each other with these
    /// batches.
    async fn hold_routed_batches(
        &self,
        domain: &DomainName,
        changing_readers: &BTreeSet<RelayName>,
        stage: &[RelayName],
        holds: &mut Vec<EntityGateHold>,
    ) -> error_stack::Result<(), RuntimeError> {
        let mut relays = Vec::new();
        for relay in stage {
            if changing_readers.contains(relay) {
                relays.push(relay.clone());
            }
        }
        if relays.is_empty() {
            return Ok(());
        }
        let hold = self.engage_routed_gates(domain, &relays, self.swap_hold_lease());
        Self::fence_swap_hold(domain, hold, holds).await
    }

    /// Holds `relays`, those of one stage, and waits for what already entered them, for as long as
    /// one entity gate may take.
    ///
    /// The swap changes the routes an owner's fan-out reads, so it holds that hand-on back too. The
    /// fan-out waits for the swap rather than being refused. What is already on its way into or out
    /// of these relays waits for none of them here, and for no relay the swap holds: a node that
    /// hands rows on to another relay of this swap puts that relay in a later stage. A producer
    /// enters a relay whose owner is here only once the owner's buffer has room for its batch, so
    /// the fence never waits for one that waits for that owner. It does wait for a delivery to an
    /// owner on another node, for as long as that owner takes to admit it.
    async fn hold_swapped_relays(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
        stops: SwapStops<'_>,
        relays: &[RelayName],
        holds: &mut Vec<EntityGateHold>,
        fenced_routes: &mut Vec<(RelayName, Vec<Unit>)>,
    ) -> error_stack::Result<(), RuntimeError> {
        if relays.is_empty() {
            return Ok(());
        }
        let hold = self.engage_entity_unit_gates(
            domain,
            relays,
            stops.targets,
            self.swap_hold_lease(),
            RelayDispatchGateHold::ProducersAndHandOn,
        );
        if let Some(local_node_id) = stops.local_node_id {
            let fenced = self.fence_forced_recovery_routes(
                domain,
                revision,
                relays,
                stops.forced_recovery,
                local_node_id,
            );
            fenced_routes.extend(fenced);
        }
        Self::fence_swap_hold(domain, hold, holds).await
    }

    /// How long one hold of a swap may wait for what is already on its way through its gates.
    fn swap_hold_lease(&self) -> EntityGateLease<'static> {
        EntityGateLease {
            deadline: Instant::now() + self.entity_gate_deadline(),
            reason: "local scheduled node swap",
        }
    }

    /// Waits until nothing is on its way through the gates of `hold` any more, which joins `holds`
    /// either way.
    async fn fence_swap_hold(
        domain: &DomainName,
        mut hold: EntityGateHold,
        holds: &mut Vec<EntityGateHold>,
    ) -> error_stack::Result<(), RuntimeError> {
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
        let repartitioned = services.is_repartitioned_by(&desired.parametrization);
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

    /// Ends the owner of each unit of a relay in `held` that leaves this node, once it has handed
    /// on what its buffer holds, along the routes the relay has.
    ///
    /// The swap has just held these relays, so nothing new reaches them. Every reader here still
    /// runs, and the swap holds no relay further down. So the owners empty for as long as their
    /// readers take batches, and each batch may take as long as an entity gate. Where a reader
    /// takes nothing any more, the owners serve on, what they hold stays with them, and the swap
    /// fails and is tried again, as it does when such a batch keeps a relay from being held at all.
    async fn end_leaving_relay_owners(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
        stops: SwapStops<'_>,
        held: &[RelayName],
        journal: &mut EntitySwapJournal,
    ) -> error_stack::Result<(), RuntimeError> {
        let build = || RuntimeError::build_domain_execution(domain);
        let mut leaving = BTreeSet::new();
        if let Some(execution) = self.inner.executions.get(domain) {
            for relay in held {
                let units =
                    Self::leaving_relay_owners(&execution, revision, relay, stops.local_node_id);
                for unit in units {
                    leaving.insert(RelayUnitRef::new(relay.clone(), unit));
                }
            }
        }
        if leaving.is_empty() {
            return Ok(());
        }
        let (hand_on, mut answers) = RelayOwnerOrder::to_hand_on(leaving.clone());
        self.order_relay_owners(domain, &leaving, hand_on);
        match answers.until_emptied(self.entity_gate_deadline()).await {
            RelayOwnerHandOnOutcome::Emptied => {}
            RelayOwnerHandOnOutcome::Stalled { owner } => {
                self.order_relay_owners(domain, &leaving, RelayOwnerOrder::Serve);
                return Err(Report::new(ExecutionBuildError::RelayHandOnStalled {
                    relay: owner.relay,
                })
                .change_context(build()));
            }
        }
        // Every leaving owner ends, even after one fails to: each is waited for until it has ended,
        // and a restore starts each again.
        let mut stop_failure = None;
        for owned in leaving {
            nervix_primitives::task::consume_budget().await;
            let owner = self
                .inner
                .executions
                .get_mut(domain)
                .and_then(|mut execution| execution.relay_owner_tasks.remove(&owned));
            let Some(owner) = owner else {
                continue;
            };
            let relay = owned.relay.clone();
            journal.record_step(EntitySwapStep::RelayOwner(owned));
            if let Err(error) = owner.stop(self.graceful_task_stop()).await
                && stop_failure.is_none()
            {
                stop_failure =
                    Some(error.change_context(ExecutionBuildError::DrainRelay { relay }));
            }
        }
        match stop_failure {
            Some(error) => Err(error.change_context(build())),
            None => Ok(()),
        }
    }

    /// Gives `order` to each of the relay owners `owned` that this node runs.
    fn order_relay_owners(
        &self,
        domain: &DomainName,
        owned: &BTreeSet<RelayUnitRef>,
        order: RelayOwnerOrder,
    ) {
        let Some(execution) = self.inner.executions.get(domain) else {
            return;
        };
        for unit in owned {
            if let Some(owner) = execution.relay_owner_tasks.get(unit) {
                owner.follow(order.clone());
            }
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

/// The state identities one pass of a swap installed early, for the parts it stops before the swap
/// installs every identity.
///
/// A part writes its last state as it stops, and its replacement reads that state under the
/// identity the swap installs. So a part the swap replaces or moves stops under that identity even
/// when it stops before the swap installs every other one. The first identity a pass installs is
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

// The tests also fail and pause swaps through the swap fault injection, which only a test build
// carries.
#[cfg(all(test, feature = "testing"))]
#[path = "swap_stops_tests.rs"]
mod tests;

// The fixtures build a whole running domain, which only a test build does.
#[cfg(all(test, feature = "testing"))]
#[path = "swap_stops_recount_tests.rs"]
mod recount_tests;

#[cfg(all(test, feature = "testing"))]
#[path = "swap_stops_taken_away_tests.rs"]
mod taken_away_tests;

#[cfg(all(test, feature = "testing"))]
#[path = "swap_stops_due_result_tests.rs"]
mod due_result_tests;
