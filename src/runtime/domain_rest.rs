//! A paused domain's processor units at rest: what becomes of the results that fall due in them, and
//! whether the results they started before are still on their way.
//!
//! Layer: data plane.
//! - **Owns.** The course a domain's state gives its processor units on this node: as they start, at
//!   each step of the domain's drain, and once the domain runs on. The reading that shows what is
//!   still on its way through the domain's graph while they rest.
//! - **Depends on.** The units' courses, the domain's installed lifecycle, the runtime revision a
//!   pass applies, and the domain's counts of work.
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
    /// What the domain's graph on this node has in hand between its intake and its emitters. A message
    /// parked on `REQUIRED WAIT` is not part of it.
    pub(crate) graph_work: usize,
    /// The unresolved acknowledgement roots, apart from those whose every pending share waits on
    /// `REQUIRED WAIT`.
    pub(crate) unparked_acks: usize,
    /// Every batch the domain's relays on this node have admitted, as it stood before the rest of the
    /// reading. It only tells whether two readings are the same: if they differ here, a batch entered
    /// a relay between them.
    pub(crate) relay_admissions: u64,
}

impl Runtime {
    /// The course a processor unit of `kind` starts on in `domain`. Nothing that holds this node's
    /// execution of the domain calls this, because it reads the domain's lifecycle.
    pub(super) fn starting_unit_course(&self, domain: &DomainName, kind: ModelKind) -> UnitCourse {
        let Some(state) = self.inner.domains.get(domain) else {
            return UnitCourse::RunsOn;
        };
        match state.status {
            nervix_models::DomainStatus::Paused => UnitCourse::at_rest(kind),
            nervix_models::DomainStatus::Running
            | nervix_models::DomainStatus::Stopping
            | nervix_models::DomainStatus::Stopped => UnitCourse::RunsOn,
        }
    }

    /// Lets every processor unit of `domain` on this node run on, once a pass over `revision` applied
    /// a state in which the domain runs. This also takes back what a pause announced for a change
    /// that never applied: a change that ends a unit's state replaces the unit, so a unit that is
    /// still here goes on.
    pub(super) fn let_units_run_on(&self, domain: &DomainName, revision: Option<u64>) {
        let Some(mut execution) = self.inner.executions.get_mut(domain) else {
            return;
        };
        if revision.is_some() {
            execution.units_run_on_since = revision;
        }
        for task in execution.node_tasks.values() {
            task.put_on_course(UnitCourse::RunsOn);
        }
    }

    /// Puts every processor unit of the paused `domain` on this node on the course that `step` of the
    /// drain gives it, and has each guest that comes to rest flush once. The units of `ending` end
    /// with the state they keep, whatever the step. `revision` is the runtime revision whose
    /// application paused the domain.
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
        self.flush_guests(domain, &guests);
    }

    /// Asks every branch of `guests` for the flush a guest is promised when its domain pauses. By the
    /// first step's end the guests have what was on its way to them, and no other flush is sure to
    /// follow while the domain holds no work. The rest round's readings count each flush still owed,
    /// so nothing waits for them here.
    fn flush_guests(&self, domain: &DomainName, guests: &[DomainNodeUnitRef]) {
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
    ///
    /// Work that passes from node to node while a coordinator collects their readings can be missing
    /// from each of them, so the coordinator compares two rounds, and that comparison relies on the
    /// order of the reads here. The admissions come first: a batch that reaches this node later shows
    /// in the admissions of the next round, and one that reached it before shows in the counts read
    /// after them for as long as this node has it in hand. Every acknowledgement root is counted
    /// last: a unit starts the root of a result while it still has in hand what it made the result
    /// from.
    pub(super) fn domain_rest_status(&self, domain: &DomainName) -> DomainDrainStatus {
        let relay_admissions = self.domain_relay_admissions(domain).total();
        let local = self.local_domain_drain_status(domain);
        let mut status = self.domain_drain_status(domain);
        status.rest = Some(DomainRestStatus {
            graph_work: local.graph_work(),
            unparked_acks: local.outstanding_acks,
            relay_admissions,
        });
        status
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "domain_rest_tests.rs"]
mod tests;
