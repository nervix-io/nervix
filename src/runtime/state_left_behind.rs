//! Keeping this node from confirming rows into state that a swap leaves behind, from sending the
//! results that another node sends from its copy of that state, and from waiting there for something
//! that no longer comes.
//!
//! Layer: data plane.
//! - **Owns.** Telling the units and relay owners here that answer for such rows, the units in
//!   which such results fall due, and the input that waits in a unit for its key to leave, for as
//!   long as the swap lasts, and taking that back from those that run on.
//! - **Depends on.** The units the change names, which of them keep their state's identity, the
//!   handles of the tasks that run here, and the names that waiting input listens for.
//! - **Must not know.** Which rows end in which state, how a task refuses a row or leaves a result,
//!   or why another node went on from an earlier copy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "an entity swap of schedule publication tells the units it takes from this node \
                  once per published revision"
    )
)]

use super::{units_taken_away::NamedUnits, *};
use crate::registry::StateLeftBehind;

/// The tasks one swap told that their state is left behind, and the units it named because input
/// waits in vain there.
///
/// Dropped, it takes that back from each of them. That reaches the ones that run on: all of them
/// where the swap failed, and otherwise a relay owner that stays while the reader beside it leaves.
/// The swap drops it before it releases its holds, so no row that goes on along the routes the swap
/// leaves is refused.
#[derive(Default)]
pub(super) struct ToldOfStateLeftBehind {
    tenures: Vec<watch::Sender<UnitTenure>>,
    courses: Vec<ProvisionalCourse>,
    _taken_away: Option<NamedUnits>,
}

impl Runtime {
    /// Tells every unit and relay owner here that would confirm a row into `state` that nobody goes
    /// on from it. From then on each of them refuses what it takes in, and the row's source sends
    /// it again, to the node that has the state now.
    ///
    /// Every unit that another node went on from a copy of hears that as well, so what falls due in
    /// it from then on is left to that node. The swap ends such a unit only once the parts before
    /// it have handed on what they hold, and a result can fall due in the meantime. Where
    /// `revision` gives the state another identity, the next owner has no copy it can use. Such a
    /// unit goes on sending its results until the swap ends it.
    ///
    /// Input can also wait in a unit here until another unit has taken its key over. Whoever does so
    /// turns to the unit's next owner, so nothing here would end that wait, and the swap waits for
    /// whatever a unit holds before it ends the unit. The unit's name ends the wait. Only units that
    /// run here now are named: the next owner's node decides the same units, and the one it starts
    /// waits like any other.
    pub(super) fn tell_of_state_left_behind(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
        state: &StateLeftBehind,
    ) -> ToldOfStateLeftBehind {
        let mut told = ToldOfStateLeftBehind::default();
        let Some(execution) = self.inner.executions.get(domain) else {
            return told;
        };
        for unit in state.confirming_units() {
            let tenure = if unit.node.kind == ModelKind::Relay {
                let relay = RelayName::from(&unit.node.identifier);
                if let Some(services) = execution.relay_services.get(&relay)
                    && let Some(relay_unit) = services.unit(unit.unit)
                {
                    Some(relay_unit.tenure())
                } else {
                    None
                }
            } else {
                execution.node_tasks.get(unit).map(|task| &task.tenure)
            };
            // The change names units of every node, and only some of them run here.
            let Some(tenure) = tenure else {
                continue;
            };
            UnitTenure::leave_state_behind(tenure);
            told.tenures.push(tenure.clone());
        }
        for unit in state.units_continued_elsewhere() {
            let Some(task) = execution.node_tasks.get(unit) else {
                continue;
            };
            if revision.continues_unit_state(&execution.revision, unit) {
                let course = ProvisionalCourse::tell(&task.course, UnitCourse::HandedOver);
                told.courses.push(course);
            }
        }
        let mut taken_away = BTreeSet::new();
        for unit in state.units_waiting_in_vain() {
            let runs_here = if unit.node.kind == ModelKind::Relay {
                let relay = RelayName::from(&unit.node.identifier);
                let relay_unit = RelayUnitRef::new(relay, unit.unit);
                execution.relay_state_tasks.contains_key(&relay_unit)
            } else {
                execution.node_tasks.contains_key(unit)
            };
            if runs_here {
                let node = unit.node.in_domain(domain);
                taken_away.insert(DomainNodeUnitRef::new(node, unit.unit));
            }
        }
        drop(execution);
        if !taken_away.is_empty() {
            info!(
                domain = domain.as_str(),
                units = taken_away.len(),
                "the cluster took units from this node that still run here; until this change is \
                 done, one of them refuses a record that waits in it for its key to move"
            );
            told._taken_away = Some(self.inner.units_taken_away.name(taken_away));
        }
        if !told.tenures.is_empty() {
            info!(
                domain = domain.as_str(),
                tasks = told.tenures.len(),
                "another node has gone on from an earlier copy of state kept here; rows that \
                 would end in it are refused until this change is done, so their sources send \
                 them again"
            );
        }
        told
    }
}

impl Drop for ToldOfStateLeftBehind {
    fn drop(&mut self) {
        for tenure in &self.tenures {
            UnitTenure::keep_state(tenure);
        }
    }
}

// The tests fail a swap through the swap fault injection, which only a test build carries.
#[cfg(all(test, feature = "testing"))]
#[path = "state_left_behind_tests.rs"]
mod tests;
