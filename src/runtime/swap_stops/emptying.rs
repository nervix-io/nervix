//! Having the processors one stage of a swap ends hand on what they hold while they still serve.
//!
//! Layer: data plane.
//! - **Owns.** Telling those processors that they are about to end, and what becomes of them where
//!   they have to know it before they flush, waiting until none of them holds anything any more,
//!   deciding when the swap gives up instead, and telling the ones that run on that they stay.
//! - **Depends on.** The held question about a domain's work and the flushes it asks for, the work
//!   and queue counts of a unit, what a change makes of a unit, and how far the relays of the later
//!   stages are.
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
//!
//! The processors and that relay need not come to a standstill at the same moment. A relay passes
//! a batch on shortly after the processor that delivered its last row has stopped moving. So the
//! swap follows each of the relays by itself, and gives up over one that has stood still for all
//! of the time, counted from the last batch it let through.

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

use std::time::Duration;

use nervix_primitives::sync::futures::Notified;

use super::*;
use crate::runtime::{
    domain_drain::{DomainQuestion, DrainReach, FlushDemand},
    partition_claims::UnitPartitionTransition,
    relay_inputs::UnitInputs,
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
    /// This swap will reuse the input registrations, including on rollback.
    keeps_waiting_input: bool,
    /// What becomes of the unit, where it had to know that before it flushes.
    _told: Option<ProvisionalCourse>,
}

impl LeavingUnits {
    fn backlogs(&self) -> Vec<UnitBacklog> {
        let mut backlogs = Vec::with_capacity(self.units.len());
        for leaving in &self.units {
            backlogs.push(UnitBacklog::of(leaving));
        }
        backlogs
    }

    /// The first of the units that still holds something.
    fn first_that_holds(&self) -> Option<&NodeUnitRef> {
        self.units
            .iter()
            .find(|leaving| !UnitBacklog::of(leaving).is_empty())
            .map(|leaving| &leaving.owner)
    }
}

impl Drop for LeavingUnits {
    fn drop(&mut self) {
        for leaving in &self.units {
            UnitTenure::stay(&leaving.tenure);
        }
    }
}

/// What one unit still has to hand on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct UnitBacklog {
    /// The batches its input relays queued for it and it has yet to take.
    queued: usize,
    /// The work it took in, what its WASM guests kept of it included, and the flushes it owes.
    work: usize,
}

impl UnitBacklog {
    /// A unit counts a batch among its work before it takes it from the queue, so reading the two
    /// in this order misses none.
    fn of(unit: &LeavingUnit) -> Self {
        let queued = if unit.keeps_waiting_input {
            unit.counters.queued_for_handoff()
        } else {
            unit.counters.queued()
        };
        let work = unit
            .counters
            .outstanding_work_for(EntityGatePurpose::OwnershipHandoff);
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
    /// Something of the units moved.
    UnitsMoved,
    /// The relay at `relay` among the relays further down handed a batch on (via `observer`).
    RelayMoved {
        observer: usize,
        relay: usize,
        unread: bool,
    },
}

/// Resolves with `(observer, relay, unread)` once the observed count of a relay further down has
/// announced movement after `announced` was registered with it.
async fn handed_on(
    observer: usize,
    relay: usize,
    unread: bool,
    announced: Notified<'_>,
) -> (usize, usize, bool) {
    announced.await;
    (observer, relay, unread)
}

/// The relays of the later stages in stage order, each as a whole and in each of its partitions
/// here, as the swap saw them when it last looked.
struct RelaysFurtherDown {
    relays: Vec<RelayFurtherDown>,
}

struct RelayFurtherDown {
    relay: RelayName,
    transit: Arc<RelayTransit>,
    standing: RelayStanding,
    /// Unread batches waiting in local readers of this relay (present on the relay's whole entry).
    unread: Option<Arc<crate::runtime_drain_count::DrainCount>>,
    unread_count: usize,
    looked_at: Instant,
    /// Since when batches have waited there without one getting through, as far as the looks show:
    /// never earlier than it was. Nothing while none waits.
    stands_since: Option<Instant>,
    /// The look after which a batch last got through. It can have done so right after that look,
    /// because a delivery that ends at the relay's owner on another node announces nothing.
    moved_after: Option<Instant>,
}

/// Whether a relay further down is why units make no progress.
#[derive(Debug, PartialEq, Eq)]
enum ReasonFurtherDown {
    /// Batches wait in this relay, and none has got through for as long as an entity gate may take.
    Stuck(RelayName),
    /// No batch waits in any of the relays, or one got through although the units stood still.
    NoRelay,
    /// It shows at this moment, unless something moves before.
    OpenUntil(Instant),
}

impl RelayFurtherDown {
    #[cfg(test)]
    fn new(relay: RelayName, transit: Arc<RelayTransit>, now: Instant) -> Self {
        Self::with_unread(relay, transit, None, now)
    }

    fn with_unread(
        relay: RelayName,
        transit: Arc<RelayTransit>,
        unread: Option<Arc<crate::runtime_drain_count::DrainCount>>,
        now: Instant,
    ) -> Self {
        let standing = transit.standing();
        let unread_count = match unread.as_ref() {
            Some(count) => count.read(),
            None => 0,
        };
        let waiting = standing.has_batches_waiting() || unread_count > 0;
        Self {
            relay,
            transit,
            standing,
            unread,
            unread_count,
            looked_at: now,
            stands_since: waiting.then_some(now),
            moved_after: None,
        }
    }

    fn look_again(&mut self, now: Instant) {
        self.look_again_with(now, false);
    }

    fn look_again_with(&mut self, now: Instant, unread_moved: bool) {
        let standing = self.transit.standing();
        let unread_count = match self.unread.as_ref() {
            Some(count) => count.read(),
            None => 0,
        };
        if standing.let_a_batch_through_since(self.standing)
            || unread_moved
            || unread_count < self.unread_count
        {
            self.moved_after = Some(self.looked_at);
            self.stands_since = None;
        }
        let waiting = standing.has_batches_waiting() || unread_count > 0;
        if !waiting {
            self.stands_since = None;
        } else if self.stands_since.is_none() {
            self.stands_since = Some(now);
        }
        self.standing = standing;
        self.unread_count = unread_count;
        self.looked_at = now;
    }
}

impl RelaysFurtherDown {
    /// Returns `(relay_index, is_unread, count)` for every observable drain count across all relays
    /// further down.
    fn watched_counts(&self) -> Vec<(usize, bool, Arc<crate::runtime_drain_count::DrainCount>)> {
        let mut counts = Vec::with_capacity(self.relays.len());
        for (relay, further) in self.relays.iter().enumerate() {
            if let Some(unread) = &further.unread {
                counts.push((relay, true, unread.clone()));
            }
        }
        counts
    }

    fn transits(&self) -> Vec<Arc<RelayTransit>> {
        let mut transits = Vec::with_capacity(self.relays.len());
        for further in &self.relays {
            transits.push(further.transit.clone());
        }
        transits
    }

    /// Looks at each of the relays. Nothing announces a batch that comes into one, so that shows
    /// only here.
    fn look_again(&mut self, now: Instant) {
        for further in &mut self.relays {
            further.look_again(now);
        }
    }

    /// Looks at the relay at `place` alone, which has announced that it handed a batch on.
    fn look_again_at(&mut self, place: usize, unread_moved: bool, now: Instant) {
        self.relays[place].look_again_with(now, unread_moved);
    }

    /// Whether one of these relays is why units have made no progress since `still_since`, as far
    /// as that shows at `now`. Both have to have stood still for `limit`, each counted by itself.
    ///
    /// A relay that lets a batch through once the units have stood still for that long goes on
    /// without them, so they wait for something else. Among several that are stuck, the one
    /// furthest down is the reason: it can be what keeps the others full.
    fn reason(&self, still_since: Instant, limit: Duration, now: Instant) -> ReasonFurtherDown {
        let still_for_long = still_since + limit;
        if now < still_for_long {
            return ReasonFurtherDown::OpenUntil(still_for_long);
        }
        let mut open_until = None::<Instant>;
        for further in self.relays.iter().rev() {
            let Some(stands_since) = further.stands_since else {
                continue;
            };
            if let Some(moved_after) = further.moved_after
                && moved_after >= still_for_long
            {
                continue;
            }
            let stuck_from = stands_since + limit;
            if stuck_from <= now {
                return ReasonFurtherDown::Stuck(further.relay.clone());
            }
            if open_until.is_none_or(|until| stuck_from < until) {
                open_until = Some(stuck_from);
            }
        }
        match open_until {
            Some(until) => ReasonFurtherDown::OpenUntil(until),
            None => ReasonFurtherDown::NoRelay,
        }
    }
}

impl Runtime {
    /// Has every processor of `stage` that ends here hand on what it holds, while it still serves,
    /// and answers with those units once none of them holds anything any more.
    ///
    /// The swap holds the relays the processors read, and none of `further_down`, those they write
    /// into among them. While the units make progress this takes as long as they do. Where nothing
    /// of theirs moves for as long as an entity gate may take, the swap fails if one of the relays
    /// further down lets nothing through for that long either, and ends the units as they are
    /// otherwise.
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
        let emptying = self
            .flush_until_empty(domain, &leaving, further_down)
            .await
            .change_context_lazy(|| RuntimeError::build_domain_execution(domain))?;
        if emptying == Emptying::Unfinished
            && let Some(unit) = leaving.first_that_holds()
        {
            info!(
                domain = domain.as_str(),
                processor = unit.node.identifier.as_str(),
                unit = ?unit.unit,
                "a processor this change ends still holds work and has made no progress; the \
                 change ends it now and waits until it has handed that work on"
            );
        }
        Ok(leaving)
    }

    /// Tells each processor unit of `stage` that ends here that it does, so it waits for nothing
    /// that comes only once it has ended.
    ///
    /// A unit from whose state nobody here goes on learns that as well, before it flushes. Where
    /// another node goes on from a copy, that node sends what falls due in it. And a unit whose
    /// state ends lets go of what it holds, as a reorderer does under a key the change ends. A unit
    /// that is replaced here is not told yet: what falls due in it leaves in time until it stops.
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
            let change = stops.processor_change(part);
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
                let course =
                    change.course_of(&owner, &execution.revision, revision, stops.local_node_id);
                let keeps_waiting_input = course == UnitCourse::Replaced
                    && stops.lets_claim_input_wait(&owner, &execution.revision, revision);
                if keeps_waiting_input {
                    UnitTenure::leave_waiting_input(&task.tenure);
                } else {
                    UnitTenure::leave(&task.tenure);
                }
                let told = if course == UnitCourse::Replaced {
                    None
                } else {
                    Some(ProvisionalCourse::tell(&task.course, course))
                };
                leaving.units.push(LeavingUnit {
                    owner,
                    counters,
                    tenure: task.tenure.clone(),
                    keeps_waiting_input,
                    _told: told,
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
        // The question below asks for no flush where the counts show nothing. A unit owes this one
        // until it has flushed what they do not show either, as what a guest made of a timeout.
        self.domain_flushes(domain).request_for_units(&counters);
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
        let limit = self.entity_gate_deadline();
        let mut relays = self.relays_further_down(domain, further_down);
        // Kept until the wait ends: a relay announces the batches it hands on only while somebody
        // observes it. The question above must not cover these relays, because it has the units
        // flush again whenever something it covers moves.
        let transits = relays.transits();
        let unread_counts = relays.watched_counts();
        let mut observers = Vec::with_capacity(transits.len() + unread_counts.len());
        for (relay, transit) in transits.iter().enumerate() {
            observers.push((relay, false, transit.drain_count().observe()));
        }
        for (relay, is_unread, count) in &unread_counts {
            observers.push((*relay, *is_unread, count.observe()));
        }
        let mut hand_ons = FuturesUnordered::new();
        for (observer_idx, (relay, is_unread, observer)) in observers.iter().enumerate() {
            hand_ons.push(handed_on(
                observer_idx,
                *relay,
                *is_unread,
                observer.signal().notified(),
            ));
            observer.synchronize();
        }
        relays.look_again(Instant::now());
        let mut still_since = Instant::now();
        loop {
            nervix_primitives::task::consume_budget().await;
            let open_until = match relays.reason(still_since, limit, Instant::now()) {
                ReasonFurtherDown::OpenUntil(until) => until,
                ReasonFurtherDown::NoRelay => return Ok(Emptying::Unfinished),
                ReasonFurtherDown::Stuck(relay) => {
                    let Some(owner) = leaving.first_that_holds() else {
                        return Ok(Emptying::Unfinished);
                    };
                    return Err(Report::new(ExecutionBuildError::ProcessorHandOnStalled {
                        node: owner.node.clone(),
                        relay,
                    }));
                }
            };
            let step = async {
                nervix_primitives::select! {
                    biased;
                    _ = emptied.as_mut() => EmptyingStep::Emptied,
                    _ = movement.changed() => EmptyingStep::UnitsMoved,
                    Some((observer, relay, unread)) = hand_ons.next(), if !hand_ons.is_empty() => {
                        EmptyingStep::RelayMoved {
                            observer,
                            relay,
                            unread,
                        }
                    }
                }
            };
            let stepped = nervix_primitives::declare_timer!(
                silence,
                "A processor that empties shows each batch and flush it finishes, and a relay \
                 each batch it hands on",
                timeout_at(open_until, step)
            )
            .await;
            match stepped {
                Ok(EmptyingStep::Emptied) => return Ok(Emptying::Emptied),
                Ok(EmptyingStep::UnitsMoved) => {
                    still_since = Instant::now();
                    relays.look_again(still_since);
                }
                Ok(EmptyingStep::RelayMoved {
                    observer,
                    relay,
                    unread,
                }) => {
                    // Registered before the relay is read, so a batch it hands on after that shows
                    // here again.
                    let (_, _, active) = &observers[observer];
                    hand_ons.push(handed_on(
                        observer,
                        relay,
                        unread,
                        active.signal().notified(),
                    ));
                    active.synchronize();
                    relays.look_again_at(relay, unread, Instant::now());
                }
                Err(_) => relays.look_again(Instant::now()),
            }
        }
    }

    fn relays_further_down(
        &self,
        domain: &DomainName,
        further_down: &[SwapStopStage],
    ) -> RelaysFurtherDown {
        let now = Instant::now();
        let mut relays = Vec::new();
        for stage in further_down {
            for relay in &stage.holds {
                let node = DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay.clone());
                let Some(fanout) = self.inner.relay_boundary_fanouts.get(&node) else {
                    continue;
                };
                let mut unread = Some(fanout.shared().unread().clone());
                for transit in fanout.every_transit() {
                    relays.push(RelayFurtherDown::with_unread(
                        relay.clone(),
                        transit,
                        unread.take(),
                        now,
                    ));
                }
            }
        }
        RelaysFurtherDown { relays }
    }
}

impl SwapStops<'_> {
    /// A claimant's next task can take the same input once this swap has given a lost holder to
    /// another node. Keep input with no branch reader in the retained queues, provided the
    /// processor and its partition transition continue with the same configuration.
    fn lets_claim_input_wait(
        self,
        unit: &NodeUnitRef,
        installed: &ExecutionRevision,
        desired: &ExecutionRevision,
    ) -> bool {
        if self.forced_recovery.relays.is_empty() {
            return false;
        }
        let (Some(before), Some(after)) = (
            installed.nodes.get(&unit.node),
            desired.nodes.get(&unit.node),
        ) else {
            return false;
        };
        let Some(transition) = UnitPartitionTransition::of(before, unit.unit) else {
            return false;
        };
        if before.partition_transition != after.partition_transition
            || installed
                .processors
                .processor(unit.node.kind, &unit.node.identifier)
                != desired
                    .processors
                    .processor(unit.node.kind, &unit.node.identifier)
            || UnitInputs::of(installed, unit, self.local_node_id)
                != UnitInputs::of(desired, unit, self.local_node_id)
        {
            return false;
        }
        let peers = transition.units();
        self.change.reassignments.iter().any(|reassigned| {
            if reassigned.node != unit.node || !peers.contains(&reassigned.unit) {
                return false;
            }
            let (Some(previous), Some(next)) = (
                before.units.get(&reassigned.unit),
                after.units.get(&reassigned.unit),
            ) else {
                return false;
            };
            previous.execution_node() != next.execution_node()
                && next
                    .ownership_transition
                    .as_ref()
                    .is_some_and(|transition| {
                        matches!(
                            transition.state_recovery,
                            OwnershipStateRecoveryOutcome::Unverified
                                | OwnershipStateRecoveryOutcome::Reset
                        )
                    })
        })
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use super::*;
    use crate::runtime::relay_transit::{RelayOwnerSend, RelayTransitStay};

    /// How long units and relays have to stand still in these tests.
    const LIMIT: Duration = Duration::from_secs(30);

    /// The relay `name` with `waiting` batches in it.
    fn relay_with(name: &str, waiting: usize, now: Instant) -> RelayFurtherDown {
        let transit = Arc::new(RelayTransit::default());
        for _ in 0..waiting {
            let_one_in(&transit);
        }
        RelayFurtherDown::new(named::<RelayName>(name), transit, now)
    }

    fn let_one_in(relay: &Arc<RelayTransit>) {
        std::mem::forget(RelayTransitStay::begin(relay.clone()));
    }

    fn let_one_through(relay: &Arc<RelayTransit>) {
        relay.hand_on();
    }

    /// The units delivered their last batch into the relay, and a moment later the relay moved up
    /// by one for the last time.
    #[test]
    fn a_relay_that_stood_still_a_moment_after_the_units_is_the_reason() {
        let start = Instant::now();
        let mut relays = RelaysFurtherDown {
            relays: vec![relay_with("outgoing", 2, start)],
        };
        let outgoing = relays.relays[0].transit.clone();
        let moved_up = start + Duration::from_millis(5);
        let_one_through(&outgoing);
        relays.look_again(moved_up);
        assert_eq!(
            relays.reason(start, LIMIT, moved_up),
            ReasonFurtherDown::OpenUntil(start + LIMIT)
        );

        let units_stood_still = start + LIMIT;
        relays.look_again(units_stood_still);
        assert_eq!(
            relays.reason(start, LIMIT, units_stood_still),
            ReasonFurtherDown::OpenUntil(moved_up + LIMIT),
            "the relay let a batch through after the units had stopped"
        );

        let both_stood_still = moved_up + LIMIT;
        relays.look_again(both_stood_still);
        assert_eq!(
            relays.reason(start, LIMIT, both_stood_still),
            ReasonFurtherDown::Stuck(named("outgoing"))
        );
    }

    /// Other parts deliver into the relay as well, and it always has a batch waiting.
    #[test]
    fn a_relay_that_goes_on_without_the_units_is_not_the_reason() {
        let start = Instant::now();
        let mut relays = RelaysFurtherDown {
            relays: vec![relay_with("outgoing", 2, start)],
        };
        let outgoing = relays.relays[0].transit.clone();
        let mut now = start;
        for _ in 0..3 {
            now += Duration::from_secs(9);
            let_one_in(&outgoing);
            let_one_through(&outgoing);
            relays.look_again(now);
        }
        let last_moved = now;
        let units_stood_still = start + LIMIT;
        relays.look_again(units_stood_still);
        assert_eq!(
            relays.reason(start, LIMIT, units_stood_still),
            ReasonFurtherDown::OpenUntil(last_moved + LIMIT)
        );

        let_one_in(&outgoing);
        let_one_through(&outgoing);
        let went_on = units_stood_still + Duration::from_secs(1);
        relays.look_again(went_on);
        assert_eq!(
            relays.reason(start, LIMIT, went_on),
            ReasonFurtherDown::NoRelay
        );
    }

    /// The relay's owner is on another node. A delivery to it ended soon after the units had
    /// stopped, which nothing announced, and the next one never ends.
    #[test]
    fn a_delivery_that_ended_unnoticed_does_not_make_a_stuck_relay_look_busy() {
        let start = Instant::now();
        let transit = Arc::new(RelayTransit::default());
        let first = RelayOwnerSend::begin(&transit);
        let _never_ends = RelayOwnerSend::begin(&transit);
        let mut relays = RelaysFurtherDown {
            relays: vec![RelayFurtherDown::new(
                named::<RelayName>("outgoing"),
                transit.clone(),
                start,
            )],
        };
        drop(first);

        let units_stood_still = start + LIMIT + Duration::from_millis(1);
        relays.look_again(units_stood_still);
        assert_eq!(
            relays.reason(start, LIMIT, units_stood_still),
            ReasonFurtherDown::OpenUntil(units_stood_still + LIMIT)
        );
        let both_stood_still = units_stood_still + LIMIT;
        relays.look_again(both_stood_still);
        assert_eq!(
            relays.reason(start, LIMIT, both_stood_still),
            ReasonFurtherDown::Stuck(named("outgoing"))
        );
    }

    /// Nothing announces a batch that comes in, so the swap can see it only as it looks for the
    /// reason. That says nothing yet about how long the batch has waited.
    #[test]
    fn a_batch_the_swap_has_just_seen_come_in_gets_the_whole_time() {
        let start = Instant::now();
        let mut relays = RelaysFurtherDown {
            relays: vec![relay_with("outgoing", 0, start)],
        };
        let outgoing = relays.relays[0].transit.clone();
        let units_stood_still = start + LIMIT;
        relays.look_again(units_stood_still);
        assert_eq!(
            relays.reason(start, LIMIT, units_stood_still),
            ReasonFurtherDown::NoRelay,
            "nothing waits in an empty relay"
        );

        let_one_in(&outgoing);
        relays.look_again(units_stood_still);
        assert_eq!(
            relays.reason(start, LIMIT, units_stood_still),
            ReasonFurtherDown::OpenUntil(units_stood_still + LIMIT)
        );
    }

    /// The reader behind the last relay takes nothing. That relay is full, and so is the one before
    /// it.
    #[test]
    fn the_last_of_several_stuck_relays_is_the_reason() {
        let start = Instant::now();
        let mut relays = RelaysFurtherDown {
            relays: vec![
                relay_with("between", 1, start),
                relay_with("outgoing", 1, start),
                relay_with("failed", 0, start),
            ],
        };
        let units_stood_still = start + LIMIT;
        relays.look_again(units_stood_still);
        assert_eq!(
            relays.reason(start, LIMIT, units_stood_still),
            ReasonFurtherDown::Stuck(named("outgoing"))
        );
    }

    /// The swap gave up before it came to the unit, which serves on and holds its rows as before.
    #[nervix_primitives::test]
    async fn a_unit_that_a_swap_leaves_running_learns_that_it_stays() {
        let (tenure, unit) = watch::channel(UnitTenure::Stays);
        let (handle, course) = watch::channel(UnitCourse::Rests);
        UnitTenure::leave(&tenure);
        let told = ProvisionalCourse::tell(&handle, UnitCourse::Ends);
        assert_eq!(UnitCourse::current(&course), UnitCourse::Ends);
        let leaving = LeavingUnits {
            units: vec![LeavingUnit {
                owner: NodeUnitRef::new(
                    NodeRef::new(ModelKind::Reorderer, named::<ModelName>("in_order")),
                    Unit::SINGLE,
                ),
                counters: Arc::new(NodeQuiesceCounters::default()),
                tenure,
                keeps_waiting_input: false,
                _told: Some(told),
            }],
        };
        assert!(leaving.first_that_holds().is_none());
        drop(leaving);
        assert!(!UnitTenure::ends(&unit));
        assert_eq!(UnitCourse::current(&course), UnitCourse::Rests);
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "emptying_shuttle_tests.rs"]
mod shuttle_tests;
