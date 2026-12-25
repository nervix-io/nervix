//! The stops of an entity swap that come before its main hold, upstream first.
//!
//! Layer: data plane.
//! - **Owns.** Stopping, before a swap holds any relay, the generator and ingestor units upstream
//!   of the relays it holds, and stopping the processors, reingestors and emitters it replaces or
//!   moves in the order rows flow through them, each once the swap holds its input relays.
//! - **Depends on.** The swap's decided stop order, the unit stops of each kind, the local entity
//!   gates and the swap journal that restores what a failed swap stopped.
//! - **Must not know.** How a part finishes the work it holds, placement decisions, or what the
//!   swap replaces under its main hold.
//!
//! A swap holds the input relays of every part it replaces until it ends, and a part that stops
//! delivers what it holds before it ends, with no limit of its own. A part that delivered into a
//! relay the swap already holds would wait for the swap while the swap waited for it, so the swap
//! stops parts in the order rows flow: first, before any hold, the generators it replaces and the
//! ingestor units whose rows reach a relay it holds; then each reader it replaces, which is a
//! processor, a reingestor or an emitter, upstream first, once it holds that reader's input relays.
//! A domain's graph has no loops, so a stop never waits for a hold the same swap engaged.
//!
//! Nodes that install one change on the same revision stop their parts in the same order. So a part
//! that delivers into a relay whose owner is another node waits for a hold of that node only where
//! that node is further along in the order, and no two swaps wait for each other.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "an entity swap of schedule publication stops each replaced part once per \
                  published revision"
    )
)]

use error_stack::ResultExt as _;

use super::{
    entity_gate::EntityGateHold,
    entity_swap_restore::{EntitySwapJournal, EntitySwapStep, IngestorSwap},
    installation_wait::BusyEnd,
    *,
};

#[cfg(test)]
#[path = "swap_stops_tests.rs"]
mod tests;

/// What the stops before a swap's main hold read: the parts it replaces and the order it stops
/// them in.
#[derive(Clone, Copy)]
pub(super) struct UpstreamStops<'a> {
    /// Every node the swap replaces on this cluster node, in node order.
    pub(super) entities: &'a [NodeRef],
    pub(super) explicitly_replaced: &'a BTreeSet<NodeRef>,
    /// The reassigned nodes, in node order.
    pub(super) reassignments: &'a [NodeRef],
    pub(super) stop_order: &'a SwapStopOrder,
    /// The state each replaced node keeps that its replacement cannot use.
    pub(super) state_purges: &'a BTreeMap<NodeRef, Vec<nervix_models::StatePurge>>,
    /// What the swap holds back, which every hold it engages fences the same way.
    pub(super) targets: &'a EntityGateTargets,
    pub(super) local_node_id: Option<&'a ClusterNodeName>,
}

impl<'a> UpstreamStops<'a> {
    /// Every reader the swap replaces or moves, in the order it stops them: first those the decided
    /// order names, upstream first, then, in node order, any it does not name. The order names
    /// every reader of the schedule the domain runs, so a reader it leaves out is one the installed
    /// execution lacks, which its stop reports.
    fn readers_upstream_first(self) -> Vec<&'a NodeRef> {
        let mut ordered = Vec::new();
        let mut named = BTreeSet::new();
        for reader in self.stop_order.readers() {
            if self.entities.binary_search(reader).is_ok() {
                ordered.push(reader);
                named.insert(reader);
            }
        }
        for entity in self.entities {
            let reads_relays = match entity.kind {
                ModelKind::Emitter | ModelKind::Reingestor => true,
                kind => kind.is_processor(),
            };
            if reads_relays && !named.contains(entity) {
                ordered.push(entity);
            }
        }
        ordered
    }

    /// What becomes of `unit`, a processor unit of `installed` that the swap to `revision` stops.
    /// Where nothing goes on from its state, each branch of the stopping task sends what it still
    /// owes as it hands over, before the replacement takes any input. A reorderer whose key the
    /// swap replaces is such a unit: its rows were admitted under the key that ends.
    pub(super) fn course_of(
        self,
        unit: &NodeUnitRef,
        revision: &ExecutionRevision,
        installed: &ExecutionRevision,
    ) -> UnitCourse {
        for purge in self.state_purges.get(&unit.node).into_iter().flatten() {
            if let nervix_models::StatePurge::ReordererBuffer = purge {
                return UnitCourse::Ends;
            }
        }
        if !revision.continues_unit_state(installed, unit) {
            return UnitCourse::Ends;
        }
        match revision.nodes.get(&unit.node) {
            Some(node)
                if Runtime::scheduled_unit_executes_locally(
                    node,
                    unit.unit,
                    self.local_node_id,
                ) =>
            {
                UnitCourse::Replaced
            }
            Some(_) | None => UnitCourse::HandedOver,
        }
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
        stops: UpstreamStops<'_>,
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
                self.keep_ingestor_listener(revision, &ingestor.name, unit, stops.local_node_id);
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
        stops: UpstreamStops<'_>,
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
            if !stops.stop_order.stops_before_holds(&name) {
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

    /// Stops each reader the swap replaces or moves, upstream first. Where the reader runs on this
    /// node, the swap holds its input relays and waits for what is entering them, then the reader
    /// finishes what it already received and delivers it into relays the swap does not hold yet.
    /// Every stop is recorded in `journal`.
    ///
    /// Every reader the swap replaces goes through its stop, also where none of it runs here, so a
    /// swap of a reader the installed execution lacks fails, naming it, before anything starts in
    /// its place.
    ///
    /// Returns the holds engaged so far, which stay engaged until the swap ends, with the error
    /// when a hold cannot be fenced or a stop fails.
    pub(super) async fn stop_swapped_readers(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
        stops: UpstreamStops<'_>,
        journal: &mut EntitySwapJournal,
    ) -> ReaderStops {
        let mut holds = Vec::new();
        let mut identities = StagedIdentities::default();
        for reader in stops.readers_upstream_first() {
            nervix_primitives::task::consume_budget().await;
            let units = self.reader_units_stopping_here(domain, revision, stops, reader);
            if !units.is_empty() {
                let relays = self.entity_pause_relays(
                    domain,
                    &EntityGateTargets::Entities(vec![reader.clone()]),
                );
                let mut hold = self.engage_entity_unit_gates(
                    domain,
                    &relays,
                    stops.targets,
                    EntityGateLease {
                        deadline: Instant::now() + self.entity_gate_deadline(),
                        reason: "local scheduled node swap",
                    },
                    RelayHold::EntriesAndArrivals,
                );
                let fenced = hold.wait_quiescent().await;
                holds.push(hold);
                if !fenced {
                    return ReaderStops {
                        holds,
                        outcome: Err(Report::new(ExecutionBuildError::GateFenceTimeout)
                            .change_context(RuntimeError::build_domain_execution(domain))),
                    };
                }
                identities.install(self, revision, reader, journal);
            }
            // The reader has everything it will get, and ends once that went on. It can wait for
            // this node's next route, or behind a batch that does.
            let _waiting = self.wait_for_reader_end(domain, revision, stops, reader, &units);
            if let Err(error) = self
                .stop_swapped_reader(domain, revision, stops, reader, &units, journal)
                .await
            {
                return ReaderStops {
                    holds,
                    outcome: Err(error),
                };
            }
        }
        ReaderStops {
            holds,
            outcome: Ok(()),
        }
    }

    /// Says that this node waits for the end of `units` of `reader` when one of them can wait for
    /// work in hand. No count shows what a processor unit still sends as its state ends with it.
    fn wait_for_reader_end(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
        stops: UpstreamStops<'_>,
        reader: &NodeRef,
        units: &[Unit],
    ) -> Option<BusyEnd<'_>> {
        let installed = self.inner.executions.get(domain)?.revision.clone();
        for unit in units {
            if reader.kind.is_processor() {
                let owner = NodeUnitRef::new(reader.clone(), *unit);
                if stops.course_of(&owner, revision, &installed) == UnitCourse::Ends {
                    return Some(self.wait_for_busy_end(domain));
                }
            }
            let unit = DomainNodeUnitRef::new(reader.clone().in_domain(domain), *unit);
            let waiting = self.wait_for_unit_end(&unit);
            if waiting.is_some() {
                return waiting;
            }
        }
        None
    }

    /// Stops `units` of `reader`, which all run on this node. Nothing new reaches them, because the
    /// swap holds their input relays.
    async fn stop_swapped_reader(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
        stops: UpstreamStops<'_>,
        reader: &NodeRef,
        units: &[Unit],
        journal: &mut EntitySwapJournal,
    ) -> error_stack::Result<(), RuntimeError> {
        match reader.kind {
            ModelKind::Reingestor => {
                self.stop_swapped_reingestor(domain, reader, revision, journal)
                    .await?;
                // Where the reingestor does not run here, the swap reaches its fault once it starts
                // the replacement.
                #[cfg(feature = "testing")]
                if !units.is_empty() {
                    self.hold_or_fail_entity_swap(domain, reader, stops.local_node_id)
                        .await?;
                }
                Ok(())
            }
            ModelKind::Emitter => {
                self.stop_swapped_emitter_units(domain, reader, revision, units, journal)
                    .await
            }
            _ => {
                self.stop_swapped_processor_units(domain, reader, revision, units, stops, journal)
                    .await
            }
        }
    }

    /// The units of `reader` the swap stops that run on this node. A reingestor runs as one unit,
    /// which the swap stops wherever it runs.
    fn reader_units_stopping_here(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
        stops: UpstreamStops<'_>,
        reader: &NodeRef,
    ) -> Vec<Unit> {
        let candidates = match reader.kind {
            ModelKind::Reingestor => vec![Unit::SINGLE],
            _ => self.processor_units_to_swap(
                domain,
                reader,
                revision,
                stops.explicitly_replaced.contains(reader),
                stops.local_node_id,
            ),
        };
        let mut running = Vec::new();
        let Some(execution) = self.inner.executions.get(domain) else {
            return running;
        };
        for unit in candidates {
            let owner = NodeUnitRef::new(reader.clone(), unit);
            let runs_here = match reader.kind {
                ModelKind::Reingestor => {
                    execution.reingestor_tasks.contains_key(reader)
                        || execution
                            .parametrized_entrypoints
                            .contains_key(&reader.identifier)
                }
                ModelKind::Emitter => execution.emitter_tasks.contains_key(&owner),
                _ => execution.node_tasks.contains_key(&owner),
            };
            if runs_here {
                running.push(unit);
            }
        }
        running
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
/// when it stops before the swap's main hold. The first identity a stage installs is recorded in
/// the journal, so a swap that fails afterwards installs the previous identities again.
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

/// What stopping the replaced readers left: the holds engaged on their input relays, which stay
/// engaged until the swap ends, and whether every stop succeeded.
pub(super) struct ReaderStops {
    pub(super) holds: Vec<EntityGateHold>,
    pub(super) outcome: error_stack::Result<(), RuntimeError>,
}
