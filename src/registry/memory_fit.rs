//! What a change adds to the memory of each server, and whether the server has the room for it.
//!
//! Layer: decisions.
//! - **Owns.** Which units a change makes a server hold more for, what the units placed so far add
//!   to each server, and how well the room of a server suits the units placed next.
//! - **Depends on.** The memory plans of the graph the change leaves and of the schedule it started
//!   from, and the room each server reported.
//! - **Must not know.** Where a reading comes from, what else a server is chosen for, or how a
//!   figure is shown.
//!
//! A server's room is what its reading left, less what the same change already puts there. What
//! earlier changes put there counts by what it holds, and the reading has that. A unit that keeps
//! its server adds nothing there unless the change plans more for it than before. Then its whole
//! figure counts, because no reading tells what the unit holds of it now.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::{cmp::Reverse, collections::BTreeMap};

use nervix_models::{
    ClusterNodeName, NodeRef, NodeUnitRef, PlanBasis, PlannedMemory, PlannedServerRoom,
    ScheduledDomain,
};

use super::memory_planning::{GraphMemory, MemoryPlanningError};

/// The memory of a cluster, for a change that is placed by it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ServerMemory<'a> {
    /// The room of each server that was asked for it.
    pub rooms: &'a BTreeMap<ClusterNodeName, PlannedServerRoom>,
    /// The schedule the whole change started from. A domain has none before its first graph.
    pub base: Option<&'a ScheduledDomain>,
    /// The live servers. Each keeps the units it runs, and each runs every node that runs on all
    /// of them.
    pub live_nodes: &'a [ClusterNodeName],
}

/// Where a change adds nothing for a unit: the unit ran there before it, and is planned no more.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Covered<'a> {
    Nowhere,
    On(&'a ClusterNodeName),
    OnEveryServer,
}

/// What one unit makes the server hold that runs it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::registry) struct AddedUnit<'a> {
    pub planned: PlannedMemory,
    basis: PlanBasis,
    covered: Covered<'a>,
}

impl AddedUnit<'_> {
    /// Whether the change makes `server` hold more if the unit runs there.
    pub fn adds_to(&self, server: &ClusterNodeName) -> bool {
        match self.covered {
            Covered::Nowhere => true,
            Covered::On(covered) => covered != server,
            Covered::OnEveryServer => false,
        }
    }
}

/// The schedule a change started from, with the plans of its nodes.
struct PlannedBase<'a> {
    scheduled: &'a ScheduledDomain,
    memory: GraphMemory,
}

/// What a change makes the servers hold beyond what they were planned to hold before it.
pub(in crate::registry) struct AddedMemory<'a> {
    changed: &'a GraphMemory,
    base: Option<PlannedBase<'a>>,
}

impl<'a> AddedMemory<'a> {
    /// Compares `changed`, the plans of the graph a change leaves, with `base`, the schedule the
    /// change started from.
    pub fn new(
        changed: &'a GraphMemory,
        base: Option<&'a ScheduledDomain>,
    ) -> error_stack::Result<Self, MemoryPlanningError> {
        let base = match base {
            Some(scheduled) => Some(PlannedBase {
                scheduled,
                memory: GraphMemory::of_schedule(scheduled)?,
            }),
            None => None,
        };
        Ok(Self { changed, base })
    }

    /// The plans of the schedule the change started from, when it had one.
    pub fn base_plans(&self) -> Option<&GraphMemory> {
        self.base.as_ref().map(|base| &base.memory)
    }

    /// What `unit` makes a server hold, when its node's plan gives one unit a figure.
    pub fn of_unit(&self, unit: &NodeUnitRef) -> Option<AddedUnit<'a>> {
        let plan = self.changed.plan(&unit.node)?;
        let planned = plan.planned_for(unit.unit)?;
        Some(AddedUnit {
            planned,
            basis: plan.basis(),
            covered: self.covered(unit, planned),
        })
    }

    fn covered(&self, unit: &NodeUnitRef, planned: PlannedMemory) -> Covered<'a> {
        let Some(base) = &self.base else {
            return Covered::Nowhere;
        };
        let Some(plan) = base.memory.plan(&unit.node) else {
            return Covered::Nowhere;
        };
        let Some(before) = plan.planned_for(unit.unit) else {
            return Covered::Nowhere;
        };
        if planned.known_bytes() > before.known_bytes() {
            return Covered::Nowhere;
        }
        if base.memory.runs_everywhere(&unit.node) {
            return Covered::OnEveryServer;
        }
        let ran = match base.scheduled.placement.unit(unit) {
            Some(scheduled) => scheduled.execution_node(),
            None => None,
        };
        match ran {
            Some(server) => Covered::On(server),
            None => Covered::Nowhere,
        }
    }
}

/// What the units placed so far add to one server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AddedSums {
    /// For the units whose node writes a `MEMORY REQUEST`.
    requested: PlannedMemory,
    /// For all of them: what is requested, and the most the others can hold.
    planned: PlannedMemory,
}

impl AddedSums {
    const NOTHING: Self = Self {
        requested: PlannedMemory::NOTHING,
        planned: PlannedMemory::NOTHING,
    };

    fn add(&mut self, unit: &AddedUnit<'_>) {
        self.planned = self.planned.plus(unit.planned);
        match unit.basis {
            PlanBasis::Request => self.requested = self.requested.plus(unit.planned),
            PlanBasis::Maximum => {}
        }
    }
}

/// Whether a server has the room for the memory that nodes request for units placed together. The
/// greater one is preferred. By how much a server is short is left out, because no server has the
/// room then, and what the units read and write decides where they go.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::registry) enum RequestFit {
    Short,
    /// The server gave no reading.
    Unknown,
    Fits,
}

/// Whether a server has the room for all that is planned for units placed together. The greater
/// one is preferred.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::registry) enum PlannedFit {
    Short {
        by: Reverse<u64>,
    },
    /// The server gave no reading.
    Unknown,
    Fits,
}

/// How well the room of one server suits units placed together. Two servers compare alike where
/// there is nothing to compare them by.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(in crate::registry) struct MemoryFit {
    /// None when no node of these units writes a `MEMORY REQUEST`.
    pub request: Option<RequestFit>,
    /// None when no memory is planned for these units.
    pub planned: Option<PlannedFit>,
}

/// What units find on a server that they add memory to.
enum Room {
    /// They add nothing there, or what is known of them fits.
    Enough,
    Short {
        by: u64,
    },
    Unknown,
}

/// What a change adds to the memory of each server while its units are placed one after another.
pub(in crate::registry) struct MemoryLedger<'a> {
    added: AddedMemory<'a>,
    rooms: &'a BTreeMap<ClusterNodeName, PlannedServerRoom>,
    placed: BTreeMap<ClusterNodeName, AddedSums>,
}

impl<'a> MemoryLedger<'a> {
    pub fn new(
        added: AddedMemory<'a>,
        rooms: &'a BTreeMap<ClusterNodeName, PlannedServerRoom>,
    ) -> Self {
        Self {
            added,
            rooms,
            placed: BTreeMap::new(),
        }
    }

    /// Whether every server runs the one unit of `node`.
    pub fn runs_everywhere(&self, node: &NodeRef) -> bool {
        self.added.changed.runs_everywhere(node)
    }

    /// The figures of `units` that go to one server together. A node that runs on every server adds
    /// the same to each of them, so it decides nothing here.
    fn weigh(&self, units: &[NodeUnitRef]) -> Vec<AddedUnit<'a>> {
        let mut added = Vec::with_capacity(units.len());
        for unit in units {
            if self.runs_everywhere(&unit.node) {
                continue;
            }
            if let Some(unit) = self.added.of_unit(unit) {
                added.push(unit);
            }
        }
        added
    }

    /// How well each server suits `units`, which go to one of them together.
    pub fn suitability(&self, units: &[NodeUnitRef]) -> Suitability<'_, 'a> {
        Suitability {
            ledger: self,
            units: self.weigh(units),
        }
    }

    /// Counts `units` on `server`, the one they were placed on together.
    pub fn place(&mut self, units: &[NodeUnitRef], server: &ClusterNodeName) {
        for unit in self.weigh(units) {
            self.count(unit, server);
        }
    }

    /// Counts `unit` on `server`, where it runs wherever the others are placed: it stays there, or
    /// its node runs on every server.
    pub fn settle(&mut self, unit: &NodeUnitRef, server: &ClusterNodeName) {
        if let Some(unit) = self.added.of_unit(unit) {
            self.count(unit, server);
        }
    }

    fn count(&mut self, unit: AddedUnit<'_>, server: &ClusterNodeName) {
        if !unit.adds_to(server) {
            return;
        }
        match self.placed.get_mut(server) {
            Some(sums) => sums.add(&unit),
            None => {
                let mut sums = AddedSums::NOTHING;
                sums.add(&unit);
                self.placed.insert(server.clone(), sums);
            }
        }
    }

    /// Whether `server` has the room for `adds` beside the `placed` units.
    fn room_for(
        &self,
        server: &ClusterNodeName,
        placed: PlannedMemory,
        adds: PlannedMemory,
    ) -> Room {
        if adds == PlannedMemory::NOTHING {
            return Room::Enough;
        }
        let Some(PlannedServerRoom::Read(room)) = self.rooms.get(server) else {
            return Room::Unknown;
        };
        match placed.plus(adds).beyond(room.bytes) {
            Some(shortfall) => Room::Short {
                by: shortfall.known_bytes(),
            },
            None => Room::Enough,
        }
    }
}

/// How well each server suits units that go to one of them together.
pub(in crate::registry) struct Suitability<'ledger, 'a> {
    ledger: &'ledger MemoryLedger<'a>,
    units: Vec<AddedUnit<'a>>,
}

impl Suitability<'_, '_> {
    pub fn of(&self, server: &ClusterNodeName) -> MemoryFit {
        if self.units.is_empty() {
            return MemoryFit::default();
        }
        let mut requested = false;
        let mut adds = AddedSums::NOTHING;
        for unit in &self.units {
            requested = requested || unit.basis == PlanBasis::Request;
            if unit.adds_to(server) {
                adds.add(unit);
            }
        }
        let placed = match self.ledger.placed.get(server) {
            Some(sums) => *sums,
            None => AddedSums::NOTHING,
        };
        let request = if requested {
            let room = self
                .ledger
                .room_for(server, placed.requested, adds.requested);
            Some(match room {
                Room::Enough => RequestFit::Fits,
                Room::Short { by: _ } => RequestFit::Short,
                Room::Unknown => RequestFit::Unknown,
            })
        } else {
            None
        };
        let planned = match self.ledger.room_for(server, placed.planned, adds.planned) {
            Room::Enough => PlannedFit::Fits,
            Room::Short { by } => PlannedFit::Short { by: Reverse(by) },
            Room::Unknown => PlannedFit::Unknown,
        };
        MemoryFit {
            request,
            planned: Some(planned),
        }
    }
}

#[cfg(test)]
mod tests;
