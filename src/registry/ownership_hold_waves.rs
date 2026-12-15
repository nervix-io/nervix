//! The waves in which a planned move holds the relays that feed the units it moves.
//!
//! Layer: decisions.
//!
//! - **Owns.** Which of a move's held relays each wave holds and which moved units drain and freeze
//!   by the end of each wave, decided from the schedule the move starts from.
//! - **Depends on.** The vocabulary's schedules, the record flow of their Models and the move's
//!   gate plan.
//! - **Must not know.** How a relay is held, how a node drains or freezes a unit, or which cluster
//!   node runs what.
//!
//! A move holds each relay that feeds a unit it moves from a unit that stays, so nothing new reaches
//! the moved units while their state is copied, and it lets the relays that only moved units write
//! stay open, so what the moved units already took in drains through them. A unit that stays can sit
//! between two moved units: rows of a moved unit reach it, and its own rows reach a relay the move
//! holds. Holding that relay at once would stop the unit that stays from taking anything more in,
//! and a relay hands a batch over only when every unit reading it has room, so the moved units
//! upstream could never drain. The move therefore holds that relay only once every moved unit whose
//! rows can reach it has drained and frozen: wave one holds the relays no moved unit's rows reach,
//! and each later wave holds the relays the moved units of the waves before it reach. A domain's
//! graph has no loops, so that order always exists.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::collections::{BTreeMap, BTreeSet};

use meticulous::OptionExt as _;
use nervix_models::{DomainSchedule, EntityGateTargets, ModelKind, NodeRef, RelayName};

use crate::registry::{
    entity_gate::{EntityGatePlan, entity_input_relays},
    record_flow::RecordFlow,
};

/// The hold of a planned move as it stands once one of its waves is engaged: every relay it holds
/// from that wave on and every unit that drains and freezes by its end, both including what the
/// waves before it hold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OwnershipHoldWave {
    relays: Vec<RelayName>,
    targets: EntityGateTargets,
}

impl OwnershipHoldWave {
    pub(crate) fn relays(&self) -> &[RelayName] {
        &self.relays
    }

    pub(crate) fn targets(&self) -> &EntityGateTargets {
        &self.targets
    }

    pub(crate) fn affected_entities(&self) -> Vec<NodeRef> {
        self.targets.entities()
    }
}

/// The waves of one planned move, in the order the move engages them. The last one is the move's
/// whole hold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OwnershipHoldWaves {
    waves: Vec<OwnershipHoldWave>,
}

impl OwnershipHoldWaves {
    /// Decides the waves of the move whose whole hold is `gate`, from the schedule `existing` the
    /// move starts from.
    pub(crate) fn plan(existing: &DomainSchedule, gate: &EntityGatePlan) -> Self {
        let ordering = WaveOrdering::of(existing, gate);
        let numbers = ordering.numbers();
        let mut waves = Vec::new();
        for wave in 1..=numbers.last() {
            let mut relays = Vec::new();
            for relay in gate.relays() {
                if numbers.of_relay(relay) <= wave {
                    relays.push(relay.clone());
                }
            }
            let targets = match gate.targets() {
                EntityGateTargets::Units(units) => {
                    let mut selected = Vec::new();
                    for unit in units {
                        if numbers.of_entity(&unit.node) <= wave {
                            selected.push(unit.clone());
                        }
                    }
                    EntityGateTargets::Units(selected)
                }
                EntityGateTargets::Entities(entities) => {
                    let mut selected = Vec::new();
                    for entity in entities {
                        if numbers.of_entity(entity) <= wave {
                            selected.push(entity.clone());
                        }
                    }
                    EntityGateTargets::Entities(selected)
                }
            };
            waves.push(OwnershipHoldWave { relays, targets });
        }
        Self { waves }
    }

    /// The waves, first to last, each including what the waves before it hold.
    pub(crate) fn waves(&self) -> &[OwnershipHoldWave] {
        &self.waves
    }
}

/// What decides the waves of one move: the entities it moves, the relays it holds, which moved
/// entities each held relay's rows come from, and the relays each moved entity reads.
struct WaveOrdering {
    moved: BTreeSet<NodeRef>,
    held: BTreeSet<RelayName>,
    /// For each held relay, the moved entities whose rows reach it, through any units.
    reached_by: BTreeMap<RelayName, BTreeSet<NodeRef>>,
    /// For each moved entity, the relays it reads as the move's gate counts them, with the moved
    /// entities that write each one it reads that the move leaves open.
    inputs: BTreeMap<NodeRef, Vec<WaveInput>>,
}

/// One relay a moved entity reads.
enum WaveInput {
    /// A relay the move holds, which the entity can drain only after the move holds it.
    Held(RelayName),
    /// A relay the move leaves open because only moved entities write it, which the entity drains
    /// together with those writers.
    Open { writers: BTreeSet<NodeRef> },
}

/// The wave of every held relay and moved entity.
struct WaveNumbers {
    relays: BTreeMap<RelayName, u32>,
    entities: BTreeMap<NodeRef, u32>,
}

impl WaveNumbers {
    fn of_relay(&self, relay: &RelayName) -> u32 {
        *self
            .relays
            .get(relay)
            .verified("every held relay of the move has a wave")
    }

    fn of_entity(&self, entity: &NodeRef) -> u32 {
        *self
            .entities
            .get(entity)
            .verified("every moved entity of the move has a wave")
    }

    /// The last wave: one for a move whose held relays no moved unit's rows reach.
    fn last(&self) -> u32 {
        let mut last = 1;
        for wave in self.relays.values().chain(self.entities.values()) {
            last = last.max(*wave);
        }
        last
    }
}

impl WaveOrdering {
    fn of(existing: &DomainSchedule, gate: &EntityGatePlan) -> Self {
        let flow = RecordFlow::of(existing);
        let moved = gate
            .affected_entities()
            .into_iter()
            .collect::<BTreeSet<_>>();
        let held = gate.relays().iter().cloned().collect::<BTreeSet<_>>();
        let mut reached_by = BTreeMap::new();
        for relay in &held {
            let mut moved_writers = BTreeSet::new();
            for node in flow.nodes_reaching(std::slice::from_ref(relay)) {
                if moved.contains(&node) {
                    moved_writers.insert(node);
                }
            }
            reached_by.insert(relay.clone(), moved_writers);
        }
        let writers = flow.writers();
        let mut inputs = BTreeMap::new();
        for entity in &moved {
            let relays = match entity.kind {
                // A moved relay is fed by the units that write it.
                ModelKind::Relay => vec![RelayName::from(&entity.identifier)],
                _ => match existing.nodes.get(entity) {
                    Some(node) => entity_input_relays(node.config.as_ref()),
                    None => Vec::new(),
                },
            };
            let mut entity_inputs = Vec::with_capacity(relays.len());
            for relay in relays {
                if held.contains(&relay) {
                    entity_inputs.push(WaveInput::Held(relay));
                    continue;
                }
                let mut moved_writers = BTreeSet::new();
                if let Some(relay_writers) = writers.get(&relay) {
                    for writer in relay_writers {
                        if moved.contains(writer) {
                            moved_writers.insert(writer.clone());
                        }
                    }
                }
                entity_inputs.push(WaveInput::Open {
                    writers: moved_writers,
                });
            }
            inputs.insert(entity.clone(), entity_inputs);
        }
        Self {
            moved,
            held,
            reached_by,
            inputs,
        }
    }

    /// Numbers the waves: a held relay comes one wave after the last of the moved entities whose
    /// rows reach it, or in the first wave when none does, and a moved entity drains in the last
    /// wave of the relays it reads.
    ///
    /// Each pass can only raise a number, and a number is raised only along the rows of the
    /// domain's graph, which has no loops, so the numbers settle within as many passes as there
    /// are relays and entities to number.
    fn numbers(&self) -> WaveNumbers {
        let mut numbers = WaveNumbers {
            relays: self.held.iter().map(|relay| (relay.clone(), 1)).collect(),
            entities: self
                .moved
                .iter()
                .map(|entity| (entity.clone(), 1))
                .collect(),
        };
        let mut passes_left = self
            .held
            .len()
            .checked_add(self.moved.len())
            .assured("a move holds and moves fewer relays and entities than a usize counts");
        loop {
            let mut raised = false;
            for (relay, moved_writers) in &self.reached_by {
                let mut wave = 1;
                for writer in moved_writers {
                    let after = numbers
                        .of_entity(writer)
                        .checked_add(1)
                        .assured("a move has fewer waves than a u32 counts");
                    wave = wave.max(after);
                }
                let current = numbers
                    .relays
                    .get_mut(relay)
                    .verified("every held relay was numbered above");
                if wave > *current {
                    *current = wave;
                    raised = true;
                }
            }
            for (entity, inputs) in &self.inputs {
                let mut wave = 1;
                for input in inputs {
                    match input {
                        WaveInput::Held(relay) => wave = wave.max(numbers.of_relay(relay)),
                        WaveInput::Open { writers } => {
                            for writer in writers {
                                wave = wave.max(numbers.of_entity(writer));
                            }
                        }
                    }
                }
                let current = numbers
                    .entities
                    .get_mut(entity)
                    .verified("every moved entity was numbered above");
                if wave > *current {
                    *current = wave;
                    raised = true;
                }
            }
            if !raised {
                return numbers;
            }
            passes_left = passes_left.checked_sub(1).verified(
                "the registry refuses every loop in a domain's graph before a schedule holds it, \
                 so a number rises along rows that never come back and settles within one pass \
                 per relay and entity numbered",
            );
        }
    }
}

#[cfg(test)]
#[path = "ownership_hold_waves_tests.rs"]
mod tests;
