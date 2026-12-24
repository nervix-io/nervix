//! Having the processors one stage of a swap ends hand on what they hold while they still serve.
//!
//! Layer: data plane.
//! - **Owns.** Telling those processors that they are about to end, waiting until none of them
//!   holds anything any more, deciding when the swap gives up instead, and telling the ones that
//!   run on that they stay.
//! - **Depends on.** The held question about a domain's work and the flushes it asks for, the work
//!   and queue counts of a unit, and how far the relays of the later stages are.
//! - **Must not know.** How a processor finishes the work it holds, or what the swap does once
//!   nothing is left of it.
//!
//! A processor that ends delivers what it holds first, and takes as long as that takes. A relay
//! further down can be full because a reader takes nothing from it, and a processor that waits for
//! room there would end only once that reader goes on. The swap would wait with it, and so would
//! every later change of the domain on this node, also the one that repairs the reader.
//!
//! So a processor empties before it is told to end. It holds every input relay by then, so little
//! comes in, and it still serves, so nothing is lost where the swap gives up. The swap gives up
//! where the processors make no progress and a relay it has yet to hold lets nothing through
//! either: holding that relay would fail in the same way. The swap is tried again, with whatever
//! has been changed by then. Where every such relay moves or is empty, the processors wait for
//! something else, which their end waits for as well, and the swap goes on to end them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "an entity swap of schedule publication empties each replaced processor once per \
                  published revision"
    )
)]

use nervix_primitives::time::timeout;

use super::*;
use crate::runtime::{
    domain_drain::{DomainQuestion, DrainReach, FlushDemand},
    relay_transit::RelayStanding,
};

/// The processor units of one stage that know they are about to end here.
///
/// Dropped, it tells each of them that it stays after all. The swap keeps it until it has ended
/// every unit of the stage, so that reaches a unit that still runs only where the swap has failed.
#[derive(Default)]
pub(super) struct LeavingUnits {
    units: Vec<LeavingUnit>,
}

struct LeavingUnit {
    owner: NodeUnitRef,
    counters: Arc<NodeQuiesceCounters>,
    tenure: watch::Sender<UnitTenure>,
    /// Where this swap ended the key the unit's held rows were admitted under.
    ended_ordering: Option<watch::Sender<HeldRowOrdering>>,
}

impl LeavingUnits {
    fn backlogs(&self) -> Vec<UnitBacklog> {
        let mut backlogs = Vec::with_capacity(self.units.len());
        for leaving in &self.units {
            backlogs.push(UnitBacklog::of(&leaving.counters));
        }
        backlogs
    }

    /// The first of the units that still holds something.
    fn first_that_holds(&self) -> Option<&NodeUnitRef> {
        self.units
            .iter()
            .find(|leaving| !UnitBacklog::of(&leaving.counters).is_empty())
            .map(|leaving| &leaving.owner)
    }
}

impl Drop for LeavingUnits {
    fn drop(&mut self) {
        for leaving in &self.units {
            UnitTenure::stay(&leaving.tenure);
            if let Some(held_rows) = &leaving.ended_ordering {
                HeldRowOrdering::resume(held_rows);
            }
        }
    }
}

/// What one unit still has to hand on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct UnitBacklog {
    /// The batches its input relays queued for it and it has yet to take.
    queued: usize,
    /// The work it took in, and the flushes it owes.
    work: usize,
}

impl UnitBacklog {
    /// A unit counts a batch among its work before it takes it from the queue, so reading the two
    /// in this order misses none.
    fn of(counters: &NodeQuiesceCounters) -> Self {
        let queued = counters.queued();
        let work = counters.outstanding_work_for(EntityGatePurpose::OwnershipHandoff);
        Self { queued, work }
    }

    fn is_empty(self) -> bool {
        self.queued == 0 && self.work == 0
    }
}

/// How the wait for the units of a stage ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Emptying {
    /// None of them holds anything any more.
    Emptied,
    /// One still does and makes no progress, and no relay further down is the reason.
    Unfinished,
}

/// What the wait for the units of a stage woke for.
enum EmptyingStep {
    Emptied,
    Moved,
}

/// How far the relays of the later stages were when the swap last read them, in stage order.
struct RelaysFurtherDown {
    relays: Vec<RelayReading>,
}

struct RelayReading {
    relay: RelayName,
    transits: Vec<TransitReading>,
}

struct TransitReading {
    transit: Arc<RelayTransit>,
    standing: RelayStanding,
}

impl RelaysFurtherDown {
    /// The relay furthest down that has let nothing through since this reading although batches
    /// wait there.
    fn furthest_stuck(self) -> Option<RelayName> {
        for reading in self.relays.into_iter().rev() {
            for read in &reading.transits {
                if read.transit.standing().is_stuck_since(read.standing) {
                    return Some(reading.relay);
                }
            }
        }
        None
    }
}

impl Runtime {
    /// Has every processor of `stage` that ends here hand on what it holds, while it still serves,
    /// and answers with those units once none of them holds anything any more.
    ///
    /// The swap holds the relays the processors read, and none of `further_down`, those they write
    /// into among them. While the units make progress this takes as long as they do. Where nothing
    /// of theirs moves for as long as an entity gate may take, the swap fails if one of the relays
    /// further down lets nothing through either, and ends the units as they are otherwise.
    ///
    /// Two kinds of units stay out of it. A unit that a planned move holds here is empty already,
    /// and finishes no flush until that move ends. And a reingestor or emitter of the stage is no
    /// processor: nothing asks a reingestor to empty, and an emitter ends within the drain timeout.
    pub(super) async fn empty_processors(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
        stops: SwapStops<'_>,
        stage: &SwapStopStage,
        further_down: &[SwapStopStage],
    ) -> error_stack::Result<LeavingUnits, RuntimeError> {
        let leaving = self.tell_processors_they_leave(domain, revision, stops, stage);
        if leaving.units.is_empty() {
            return Ok(leaving);
        }
        let held_something = leaving.first_that_holds().is_some();
        let emptying = self
            .flush_until_empty(domain, &leaving, further_down)
            .await
            .change_context_lazy(|| RuntimeError::build_domain_execution(domain))?;
        if held_something && emptying == Emptying::Emptied {
            // A guest can have kept a row of a batch it took after its flush, which no count shows.
            self.flush_until_empty(domain, &leaving, further_down)
                .await
                .change_context_lazy(|| RuntimeError::build_domain_execution(domain))?;
        }
        Ok(leaving)
    }

    /// Tells each processor unit of `stage` that ends here that it does, so it waits for nothing
    /// that comes only once it has ended, and lets go of the rows it holds under a key the change
    /// ends.
    fn tell_processors_they_leave(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
        stops: SwapStops<'_>,
        stage: &SwapStopStage,
    ) -> LeavingUnits {
        let moves = self.ownership_holds();
        let mut leaving = LeavingUnits::default();
        for part in &stage.stops {
            if !part.kind.is_processor() {
                continue;
            }
            let running = self.running_units_to_swap(
                domain,
                part,
                revision,
                stops.explicitly_replaced.contains(part),
                stops.local_node_id,
            );
            let ends_ordering = stops.processor_change(part).ends_held_row_ordering();
            for unit in running {
                let owner = NodeUnitRef::new(part.clone(), unit);
                if moves
                    .iter()
                    .any(|hold| &hold.domain == domain && hold.targets.contains(&owner))
                {
                    continue;
                }
                let counters = self.unit_quiesce_counters(domain, owner.clone());
                let Some(execution) = self.inner.executions.get(domain) else {
                    continue;
                };
                let Some(task) = execution.node_tasks.get(&owner) else {
                    continue;
                };
                UnitTenure::leave(&task.tenure);
                let mut ended_ordering = None;
                if ends_ordering && HeldRowOrdering::end(&task.held_rows) {
                    ended_ordering = Some(task.held_rows.clone());
                }
                leaving.units.push(LeavingUnit {
                    owner,
                    counters,
                    tenure: task.tenure.clone(),
                    ended_ordering,
                });
            }
        }
        leaving
    }

    /// Has the units `leaving` flush what they hold, and waits until they are empty.
    async fn flush_until_empty(
        &self,
        domain: &DomainName,
        leaving: &LeavingUnits,
        further_down: &[SwapStopStage],
    ) -> error_stack::Result<Emptying, ExecutionBuildError> {
        // The parts and the relays they read announce whatever leaves the queues and the work this
        // waits for.
        let mut reach = BTreeSet::new();
        let mut counters = Vec::with_capacity(leaving.units.len());
        for unit in &leaving.units {
            reach.insert(unit.owner.node.clone());
            counters.push(unit.counters.clone());
        }
        if let Some(execution) = self.inner.executions.get(domain) {
            for unit in &leaving.units {
                let Some(installed) = execution.revision.nodes.get(&unit.owner.node) else {
                    continue;
                };
                for relay in &installed.gate_relays {
                    reach.insert(NodeRef::new(ModelKind::Relay, ModelName::from(relay)));
                }
            }
        }
        let flushes = self
            .inner
            .force_flush_by_domain
            .get(domain)
            .map(|flushes| flushes.value().clone());
        if let Some(flushes) = flushes {
            // The question below asks for no flush where the counts show nothing. A unit owes this
            // one until it has flushed what they do not show either.
            flushes.request_for_units(&counters);
        }
        let (moved, mut movement) = watch::channel(());
        let emptied = self.hold_domain_question(
            DomainQuestion {
                domain,
                reach: DrainReach::GraphNodes(&reach),
                acknowledgements: None,
                flush: FlushDemand::WhileAsked,
                read: |_: &Self| leaving.backlogs(),
                settled: |backlogs: &Vec<UnitBacklog>| {
                    backlogs.iter().all(|backlog| backlog.is_empty())
                },
            },
            |_| {
                moved.send_replace(());
            },
        );
        let mut emptied = std::pin::pin!(emptied);
        loop {
            nervix_primitives::task::consume_budget().await;
            let before = self.read_relays_further_down(domain, further_down);
            let step = async {
                nervix_primitives::select! {
                    biased;
                    _ = emptied.as_mut() => EmptyingStep::Emptied,
                    _ = movement.changed() => EmptyingStep::Moved,
                }
            };
            let stepped = nervix_primitives::declare_timer!(
                silence,
                "A processor that empties shows each batch and flush it finishes",
                timeout(self.entity_gate_deadline(), step)
            )
            .await;
            match stepped {
                Ok(EmptyingStep::Emptied) => return Ok(Emptying::Emptied),
                Ok(EmptyingStep::Moved) => {}
                Err(_) => {
                    let (Some(relay), Some(owner)) =
                        (before.furthest_stuck(), leaving.first_that_holds())
                    else {
                        return Ok(Emptying::Unfinished);
                    };
                    return Err(Report::new(ExecutionBuildError::ProcessorHandOnStalled {
                        node: owner.node.clone(),
                        relay,
                    }));
                }
            }
        }
    }

    fn read_relays_further_down(
        &self,
        domain: &DomainName,
        further_down: &[SwapStopStage],
    ) -> RelaysFurtherDown {
        let mut relays = Vec::new();
        for stage in further_down {
            for relay in &stage.holds {
                let node = DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay.clone());
                let Some(fanout) = self.inner.relay_boundary_fanouts.get(&node) else {
                    continue;
                };
                let mut transits = Vec::new();
                for transit in fanout.every_transit() {
                    let standing = transit.standing();
                    transits.push(TransitReading { transit, standing });
                }
                relays.push(RelayReading {
                    relay: relay.clone(),
                    transits,
                });
            }
        }
        RelaysFurtherDown { relays }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use super::*;

    /// The swap gave up before it came to the unit, which serves on and holds its rows as before.
    #[nervix_primitives::test]
    async fn a_unit_that_a_swap_leaves_running_learns_that_it_stays() {
        let (tenure, unit) = watch::channel(UnitTenure::Stays);
        let (held_rows, ordering) = watch::channel(HeldRowOrdering::Continues);
        UnitTenure::leave(&tenure);
        assert!(HeldRowOrdering::end(&held_rows));
        assert!(!HeldRowOrdering::end(&held_rows), "it has ended already");
        let leaving = LeavingUnits {
            units: vec![LeavingUnit {
                owner: NodeUnitRef::new(
                    NodeRef::new(ModelKind::Reorderer, named::<ModelName>("in_order")),
                    Unit::SINGLE,
                ),
                counters: Arc::new(NodeQuiesceCounters::default()),
                tenure,
                ended_ordering: Some(held_rows),
            }],
        };
        assert!(leaving.first_that_holds().is_none());
        drop(leaving);
        assert!(!UnitTenure::ends(&unit));
        assert_eq!(*ordering.borrow(), HeldRowOrdering::Continues);
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "emptying_shuttle_tests.rs"]
mod shuttle_tests;
