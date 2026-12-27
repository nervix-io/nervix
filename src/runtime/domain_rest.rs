//! A paused domain's processor units at rest: what becomes of the results that fall due in them, and
//! whether one of them can still start a result.
//!
//! Layer: data plane.
//! - **Owns.** The course a domain's state gives its processor units on this node: as they start, at
//!   each step of the domain's drain, and once the domain runs on. The reading that shows, while they
//!   rest, whether they have anything in hand to make a result from, whether a record waits for what
//!   one of them can have left, and how many rows the graph started itself.
//! - **Depends on.** The units' courses, the domain's installed lifecycle and its notes about a pause,
//!   the runtime revision a pass applies, and the domain's counts of work.
//! - **Must not know.** What the change that paused the domain does, or how its coordinator compares
//!   the readings of the nodes.
//!
//! A window and a WASM guest start results as time passes, from state for which no record waits any
//! more, and a paused domain's clock runs on. A change that rebuilds the domain ends its relays
//! together with its units, so a result that starts shortly before it would have nowhere to arrive.
//!
//! A paused domain therefore drains in two steps. In the first its units run on, because a record in
//! motion can wait for a result that only a window brings. In the second they rest: a window leaves
//! what falls due in its state, and the unit that goes on from that state once the domain runs on,
//! the same one or the one the change puts in its place, sends it. A guest passes on what it has
//! collected for its next flush as it comes to rest, while the relays still carry it. A unit that
//! starts while the domain is paused rests as well, since the nodes rebuild at different times and
//! another one can still run the relays of the graph that ends.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "puts the local domain's units on their course and reads its work"
    ),
    nervix::context(
        lifecycle,
        reason = "a pass over the schedule and a held drain question reach the domain's retained \
                  units"
    )
)]

use std::collections::BTreeSet;

use nervix_interconnect::PausedDrainStep;

use super::{entity_gate::DomainDrainStatus, *};

/// What a node reads of a paused domain while the domain's units rest, beside what every drain of
/// the domain waits for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DomainRestStatus {
    /// What the units that start results as time passes have in hand on this node: turns under way,
    /// what they collected or buffered, and flushes they owe. A message that such a unit parked on
    /// `REQUIRED WAIT` is not part of it.
    pub(crate) unit_work: usize,
    /// Whether a record waits on this node for what only another record brings, while its source waits
    /// for the answer: on `REQUIRED WAIT` for a state, in a correlator for its partner, or in a WASM
    /// guest that has not decided it.
    pub(crate) waiting_record: bool,
    /// Every row that the domain's graph on this node ever started itself. It only tells whether two
    /// readings are the same: if they differ here, such a row started between them.
    pub(crate) new_rows: u64,
}

/// A domain on this node whose units rest, as a reading looks at it.
struct DomainAtRest {
    units: Vec<UnitAtRest>,
    /// The domain's acknowledgement roots, unless no record ever began one here.
    roots: Option<Arc<AckRootTracker>>,
}

/// One unit of a [`DomainAtRest`], of whichever kind.
struct UnitAtRest {
    counters: Arc<NodeQuiesceCounters>,
    /// Whether the unit starts results as time passes, so what it has in hand can still become one.
    starts_results_in_time: bool,
}

impl DomainAtRest {
    /// Reads what the units have in hand, whether a record waits for another one, and how many rows
    /// the graph started, and only then, through `drain`, what every drain of the domain waits for.
    /// That reads the domain's acknowledgement roots last.
    ///
    /// The order lets two readings in a row settle that no result is left. A unit counts a turn as
    /// its work before it looks up its course, so a turn this reading misses finds that the unit
    /// rests. A turn whose end it saw has counted every row it started, and every record it left
    /// waiting. And a row whose root begins after the roots were read here counts after the rows were,
    /// so the next reading finds one more. What is left are rows whose roots had resolved by this
    /// reading.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the one reading of the domain's drain \
                                   that this observation ends with")
    )]
    fn read(&self, drain: impl FnOnce() -> DomainDrainStatus) -> DomainDrainStatus {
        let mut unit_work = 0_usize;
        let mut waiting_record = false;
        for unit in &self.units {
            if unit.starts_results_in_time {
                // The flushes first: whoever acquires a completed flush also sees the work it
                // resumed.
                let flushes = unit.counters.force_flush_obligations_after_quiesce();
                let admitted = unit.counters.admitted_work_after_quiesce();
                for items in [flushes, admitted] {
                    unit_work = unit_work
                        .checked_add(items)
                        .assured("both counts total work items this node already holds in memory");
                }
            }
            waiting_record |= unit.counters.holds_waiting_record();
        }
        let mut new_rows = 0;
        if let Some(roots) = &self.roots {
            waiting_record |= roots.holds_parked_share();
            new_rows = roots.new_rows();
        }
        let mut status = drain();
        status.rest = Some(DomainRestStatus {
            unit_work,
            waiting_record,
            new_rows,
        });
        status
    }
}

impl Runtime {
    /// The course a processor unit of `kind` starts on in `domain`. Nothing that holds this node's
    /// execution of the domain calls this, because it reads the domain's lifecycle.
    pub(super) fn starting_unit_course(&self, domain: &DomainName, kind: ModelKind) -> UnitCourse {
        let Some(state) = self.inner.domains.get(domain) else {
            return UnitCourse::RunsOn;
        };
        if matches!(state.status, nervix_models::DomainStatus::Paused) || state.clock.units_rest() {
            UnitCourse::at_rest(kind)
        } else {
            UnitCourse::RunsOn
        }
    }

    /// Lets every processor unit of `domain` on this node run on, once a pass over `revision` applied
    /// a state in which the domain runs. This also takes back what a pause or cancelled stop
    /// announced: a change that ends a unit's state replaces the unit, so a unit that is still here
    /// goes on.
    ///
    /// A node saving itself to stop never wakes its rested units, and an older revision applied
    /// before a stop's `began_at_revision` never wakes units that the stop's confirmation already
    /// put to rest.
    pub(super) fn let_units_run_on(&self, domain: &DomainName, revision: Option<u64>) {
        if self
            .domain_clock_lifecycle(domain)
            .is_ok_and(|clock| clock.saving_units_rest())
        {
            return;
        }
        let Some(mut execution) = self.inner.executions.get_mut(domain) else {
            return;
        };
        if let Some(revision) = revision {
            let updated_run_on_since = match execution.units_run_on_since {
                Some(since) => since.max(revision),
                None => revision,
            };
            execution.units_run_on_since = Some(updated_run_on_since);
            if execution
                .units_rest_since
                .is_some_and(|rest_since| revision < rest_since)
            {
                return;
            }
        }
        execution.units_rest_since = None;
        for task in execution.node_tasks.values() {
            task.put_on_course(UnitCourse::RunsOn);
        }
    }

    /// Clears leftover pause courses when a pass installs `domain` in `Stopping` without advancing
    /// `units_run_on_since`. If the stop's confirmation (at `stopping_began_at` or later) already
    /// put timed units to rest, those timed units stay at rest; a saving node wakes nothing.
    pub(super) fn let_unrested_stopping_units_run_on(
        &self,
        domain: &DomainName,
        stopping_began_at: Option<u64>,
    ) {
        if self
            .domain_clock_lifecycle(domain)
            .is_ok_and(|clock| clock.saving_units_rest())
        {
            return;
        }
        let Some(execution) = self.inner.executions.get(domain) else {
            return;
        };
        let keep_timed_resting = execution
            .units_rest_since
            .is_some_and(|rest_since| stopping_began_at.is_none_or(|began| rest_since >= began));
        for (unit, task) in &execution.node_tasks {
            if keep_timed_resting && unit.node.kind.starts_results_in_time() {
                continue;
            }
            task.put_on_course(UnitCourse::RunsOn);
        }
    }

    /// Puts every processor unit of `domain` that starts results as time passes (windows and WASM
    /// guests) on [`UnitCourse::Rests`] as the stop that began at `began_at_revision` enters its
    /// confirming step, and holds branch expiration on this node until the domain runs on.
    ///
    /// Returns the WASM guests that were not yet resting so the caller can flush them when this
    /// node has not applied the stopping record yet. A confirming question from a cancelled stop
    /// whose revision is at or before `units_run_on_since` is ignored.
    pub(super) fn begin_stopping_rest(
        &self,
        domain: &DomainName,
        began_at_revision: u64,
    ) -> Vec<DomainNodeUnitRef> {
        let mut guests = Vec::new();
        {
            let Some(mut execution) = self.inner.executions.get_mut(domain) else {
                return guests;
            };
            if execution
                .units_run_on_since
                .is_some_and(|since| since >= began_at_revision)
            {
                return guests;
            }
            let updated_rest_since = match execution.units_rest_since {
                Some(since) => since.max(began_at_revision),
                None => began_at_revision,
            };
            execution.units_rest_since = Some(updated_rest_since);
            for (unit, task) in &execution.node_tasks {
                if !unit.node.kind.starts_results_in_time() {
                    continue;
                }
                if unit.node.kind == ModelKind::WasmProcessor
                    && task.current_course() != UnitCourse::Rests
                {
                    guests.push(DomainNodeUnitRef::new(
                        unit.node.in_domain(domain),
                        unit.unit,
                    ));
                }
                task.put_on_course(UnitCourse::Rests);
            }
        }
        // Last, so a removal decided before this note finds branches that already rest: they send
        // what they owe as they end, and the confirming view sees it.
        if let Ok(lifecycle) = self.domain_clock_lifecycle(domain) {
            lifecycle.note_stopping_units_rest(began_at_revision);
        }
        guests
    }

    /// Puts every processor unit of `domain` that starts results as time passes on
    /// [`UnitCourse::Rests`] as this node's orderly save confirms that nothing moves, and holds
    /// branch expiration until the node stops.
    pub(super) fn begin_saved_rest(&self, domain: &DomainName) {
        if !self.inner.node_save.borrow().is_saving() {
            return;
        }
        {
            let Some(execution) = self.inner.executions.get(domain) else {
                return;
            };
            for (unit, task) in &execution.node_tasks {
                if unit.node.kind.starts_results_in_time() {
                    task.put_on_course(UnitCourse::Rests);
                }
            }
        }
        if let Ok(lifecycle) = self.domain_clock_lifecycle(domain) {
            lifecycle.note_saving_units_rest();
        }
    }

    /// Puts every processor unit of the paused `domain` on this node on the course that `step` of the
    /// drain gives it, and has each guest that comes to rest flush once. The units of `ending` end
    /// with the state they keep, whatever the step. While units rest, this node's partitions remove
    /// no branch of theirs. `revision` is the runtime revision whose application paused the domain.
    ///
    /// A question can begin late, after its coordinator gave up and the domain ran on. The pause it
    /// is about is over then, and nothing would let units run on that it put to rest, so it leaves
    /// them alone.
    pub(super) fn begin_paused_drain_step(
        &self,
        domain: &DomainName,
        revision: u64,
        step: PausedDrainStep,
        ending: &[NodeRef],
    ) {
        let ending = ending.iter().collect::<BTreeSet<_>>();
        let mut guests = Vec::new();
        {
            let Some(execution) = self.inner.executions.get(domain) else {
                return;
            };
            if execution
                .units_run_on_since
                .is_some_and(|since| since >= revision)
            {
                return;
            }
            for (unit, task) in &execution.node_tasks {
                let course = if ending.contains(&unit.node) {
                    UnitCourse::Ends
                } else {
                    match step {
                        PausedDrainStep::Release => UnitCourse::RunsOn,
                        PausedDrainStep::Rest => UnitCourse::at_rest(unit.node.kind),
                    }
                };
                if step == PausedDrainStep::Rest
                    && unit.node.kind == ModelKind::WasmProcessor
                    && task.current_course() != UnitCourse::Rests
                {
                    guests.push(DomainNodeUnitRef::new(
                        unit.node.in_domain(domain),
                        unit.unit,
                    ));
                }
                task.put_on_course(course);
            }
        }
        // Last, so a removal decided before this note finds branches that already rest: they send
        // what they owe as they end, and the readings of this step see it.
        if let Ok(lifecycle) = self.domain_clock_lifecycle(domain) {
            lifecycle.note_paused_units(match step {
                PausedDrainStep::Release => PausedUnits::RunOn,
                PausedDrainStep::Rest => PausedUnits::Rest,
            });
        }
        self.flush_guests(domain, &guests);
    }

    /// Asks every branch of `guests` for the flush a guest is promised when its domain pauses or
    /// confirms a stop. By the first step's end the guests have what was on its way to them, and no
    /// other flush is sure to follow while the domain holds no work. The rest or confirming round's
    /// readings count each flush still owed, so nothing waits for them here.
    pub(super) fn flush_guests(&self, domain: &DomainName, guests: &[DomainNodeUnitRef]) {
        let mut units = Vec::with_capacity(guests.len());
        for guest in guests {
            if let Some(counters) = self.inner.node_quiesce_counters.get(guest) {
                units.push(counters.value().clone());
            }
        }
        if units.is_empty() {
            return;
        }
        if let Some(flushes) = self.inner.force_flush_by_domain.get(domain) {
            flushes.value().request_for_units(&units);
        }
    }

    /// Reads what this node holds of `domain` while the domain's units rest.
    pub(super) fn domain_rest_status(&self, domain: &DomainName) -> DomainDrainStatus {
        let mut units = Vec::new();
        for counters in self.inner.node_quiesce_counters.iter() {
            let entity = &counters.key().entity;
            if &entity.domain == domain {
                units.push(UnitAtRest {
                    counters: counters.value().clone(),
                    starts_results_in_time: entity.node.kind.starts_results_in_time(),
                });
            }
        }
        let roots = self
            .inner
            .in_flight_by_domain
            .get(domain)
            .map(|roots| roots.value().clone());
        DomainAtRest { units, roots }.read(|| self.domain_drain_status(domain))
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "domain_rest_tests.rs"]
mod tests;

#[cfg(all(test, feature = "loom"))]
#[path = "domain_rest_loom_models.rs"]
mod loom_models;
