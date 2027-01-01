//! A recorded move of units from one node to another: the part each moved unit's record holds while
//! the move lasts, the writes that begin, switch and end it, and what its end leaves for the command
//! that asked for it.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The identity of a recorded move, its kind and phase, the runs it moves a unit
//!   between, the record generation it was planned against, the command it serves, the writes of
//!   its three steps, the outcome its end records, the identity every node-to-node step of a move
//!   carries, and the operation a hold on a node's entity gate is kept for.
//! - **Depends on.** Cluster node names and runs, coordination identities, record generations, unit
//!   identities, scheduled units and command execution references.
//! - **Must not know.** How a move is planned, executed, refused or applied on a node.
//!
//! This is replicated control-plane state, which belongs to consensus rather than to the
//! vocabulary: the crate root names that contradiction.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use strum::AsRefStr;

use crate::{
    ClusterNodeIncarnation, ClusterNodeName, CommandExecutionReference, CoordinationIdentity,
    DomainName, NodeRef, NodeUnitRef, OwnershipTransition, RecordGeneration, ScheduledUnit, Unit,
};

/// The identity of one recorded move: the same for every unit the move moves, on every leader
/// that runs it, and in every step a node is asked to take for it. The switch of a move writes it
/// as the identity of the ownership transition it records.
///
/// It is a UUID version 7, which the requester draws when it records the move, so a move recorded
/// later sorts after an earlier one. It is shown and written as the UUID's hyphenated text.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
#[rkyv(derive(PartialEq, Eq, PartialOrd, Ord, Hash))]
pub struct MoveId(u128);

impl MoveId {
    /// The move whose UUID has the 128 bits `bits`.
    pub const fn from_u128(bits: u128) -> Self {
        Self(bits)
    }

    /// The 128 bits of the UUID this move is identified by.
    pub const fn as_u128(self) -> u128 {
        self.0
    }

    /// The identity of the ownership transition the switch of this move writes.
    pub fn transition_id(self) -> String {
        self.to_string()
    }

    /// The move whose switch writes the ownership transition `id`, when `id` names one: the
    /// hyphenated text of a UUID.
    pub fn of_transition(id: &str) -> Option<Self> {
        let uuid = uuid::Uuid::try_parse(id).ok()?;
        let parsed = Self(uuid.as_u128());
        // Only the one spelling this move writes names it.
        (parsed.transition_id() == id).then_some(parsed)
    }

    /// Whether `transition` is the one the switch of this move wrote.
    pub fn names(self, transition: &OwnershipTransition) -> bool {
        transition.id == self.transition_id()
    }
}

impl fmt::Display for MoveId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        uuid::Uuid::from_u128(self.0).hyphenated().fmt(formatter)
    }
}

/// How a recorded move carries the state of what it moves.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    AsRefStr,
)]
#[rkyv(derive(PartialEq, Eq, Hash))]
#[strum(serialize_all = "snake_case")]
pub enum MoveKind {
    /// The source runs the unit: the move holds and drains it, freezes and captures its state,
    /// prepares a copy on the destination and confirms it before the unit switches.
    Planned,
}

/// How far a recorded move has come.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    AsRefStr,
)]
#[rkyv(derive(PartialEq, Eq, PartialOrd, Ord, Hash))]
#[strum(serialize_all = "snake_case")]
pub enum MovePhase {
    /// The move is recorded and the unit still belongs to its source.
    Preparing,
    /// The unit belongs to its destination; the source keeps what it froze until the move ends.
    Switched,
}

/// One run of a cluster node: the node, and the process incarnation it runs as.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct NodeRun {
    pub node: ClusterNodeName,
    pub incarnation: ClusterNodeIncarnation,
}

/// A move as one unit takes part in it: which move, how it carries the unit's state, the runs it
/// moves the unit between, what it was planned against and which command asked for it.
///
/// Units that move together, such as a hard colocation group or every unit one `RELOCATE` moves,
/// share one move, and each of them takes part in it with the same `id`.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct UnitMove {
    pub id: MoveId,
    pub kind: MoveKind,
    /// The run that owned the unit when the move was planned, which freezes and gives its state.
    pub source: NodeRun,
    /// The run that owns the unit once the move switches. Absent only for a unit of a regrouped
    /// reader that the switch removes, whose state goes to the units of the new layout.
    pub destination: Option<NodeRun>,
    /// The generation of the unit's record the move was planned against. Absent for a unit of a
    /// regrouped reader that the switch creates.
    pub planned_against: Option<RecordGeneration>,
    /// The command that asked for the move, when one did, whose execution learns the move's
    /// outcome when it ends.
    pub origin: Option<CommandExecutionReference>,
}

impl UnitMove {
    /// Whether `placed` places the unit where this move's switch does: its primary owner is the
    /// move's destination, under the ownership transition the move's identity names.
    pub fn places_on_destination(&self, placed: &ScheduledUnit) -> bool {
        let Some(destination) = &self.destination else {
            return false;
        };
        let Some(transition) = &placed.ownership_transition else {
            return false;
        };
        placed.primary_node.as_ref() == Some(&destination.node)
            && transition.destination == destination.node
            && self.id.names(transition)
    }
}

/// What a unit's record holds of the move it takes part in, from the move's begin until its end.
/// Every node keeps or drops what a move left on it by whether the record still holds the move.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct RecordedMove {
    pub unit_move: UnitMove,
    pub phase: MovePhase,
    /// The revision whose application began the move. A leadership that continues a move it did
    /// not begin names it in its steps, so a node answers them once it holds the move's begin.
    pub begun_at: u64,
}

/// What one change writes of the move a unit's record holds.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum MoveWrite {
    /// The move begins: the unit's record holds it, preparing, and the unit stays where it runs.
    /// Refused for a unit whose record already holds a move.
    Begin(Box<UnitMove>),
    /// The unit switches to the move's destination: the same change places it there, under an
    /// ownership transition with the move's identity, and its record holds the move, switched.
    /// Refused unless the move is recorded and preparing.
    Switch(Box<UnitMove>),
    /// The move ends: the unit's record no longer holds it. Refused unless the record holds this
    /// move in phase `from`, so an end decided while the move prepared never ends one that
    /// switched meanwhile.
    End { id: MoveId, from: MovePhase },
}

impl MoveWrite {
    /// The move this write begins, switches or ends.
    pub fn id(&self) -> MoveId {
        match self {
            Self::Begin(unit_move) | Self::Switch(unit_move) => unit_move.id,
            Self::End { id, .. } => *id,
        }
    }
}

/// What identifies one step a node is asked to take for a recorded move: the move, the leadership
/// whose executor runs it, and the revision whose application records the move.
///
/// A node answers a step only once it has applied `recorded_at` and its applied record still holds
/// the move, and only from the leadership it sees leading or a later one than it has seen: a step an
/// earlier leadership sends after a later one began is refused.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct MoveStep {
    pub id: MoveId,
    /// The node that led when its executor sent the step.
    pub leader: ClusterNodeName,
    /// The term of that leadership.
    pub term: u64,
    /// The revision whose application records the move.
    pub recorded_at: u64,
}

impl fmt::Display for MoveStep {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "move '{}' of the leadership of '{}' in term {}",
            self.id, self.leader, self.term
        )
    }
}

/// What a hold on a node's entity gate is kept for: an operation its coordinator names by a
/// coordination identity, or a step of a recorded move, which the move's identity and the
/// leadership running it name.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum GateOperation {
    Coordination(CoordinationIdentity),
    Move(MoveStep),
}

impl GateOperation {
    /// The coordination identity of the operation, when a coordinator names it by one.
    pub fn coordination(&self) -> Option<&CoordinationIdentity> {
        match self {
            Self::Coordination(coordination) => Some(coordination),
            Self::Move(_) => None,
        }
    }

    /// The step of a recorded move the hold is kept for, when it is kept for one.
    pub fn move_step(&self) -> Option<&MoveStep> {
        match self {
            Self::Coordination(_) => None,
            Self::Move(step) => Some(step),
        }
    }
}

impl fmt::Display for GateOperation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Coordination(coordination) => write!(formatter, "coordination '{coordination}'"),
            Self::Move(step) => step.fmt(formatter),
        }
    }
}

/// How a recorded move ended, as its end records it for the command that asked for it.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    AsRefStr,
)]
#[strum(serialize_all = "snake_case")]
pub enum MoveConclusion {
    /// The units switched to their destination before the move ended.
    Switched,
    /// The move ended before its units switched, so they stayed with their source.
    NotSwitched,
}

/// What the end of a recorded move leaves for the command that asked for it: which units it moved
/// and whether they switched, so the command answers with the move it made whichever leader ends
/// it.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct EndedMove {
    pub id: MoveId,
    pub conclusion: MoveConclusion,
    /// Every unit the move moved, with the node it ended on.
    pub units: Vec<EndedMoveUnit>,
}

/// One unit of an ended move, and the node it ended on, which a unit without an owner has none of.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct EndedMoveUnit {
    pub unit: NodeUnitRef,
    pub node: Option<ClusterNodeName>,
}

/// Every move a committed schedule records, by its identity, with the moves of each domain and the
/// moves each command asked for.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RecordedMoves {
    moves: BTreeMap<MoveId, MoveRecord>,
    by_domain: BTreeMap<DomainName, BTreeSet<MoveId>>,
    by_origin: BTreeMap<CommandExecutionReference, BTreeSet<MoveId>>,
}

/// One recorded move as a committed schedule holds it: the domain it moves units of, how far it
/// came, and the part each unit taking part in it holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MoveRecord {
    pub domain: DomainName,
    pub phase: MovePhase,
    /// The revision whose application began the move.
    pub begun_at: u64,
    pub units: BTreeMap<NodeUnitRef, UnitMove>,
}

impl MoveRecord {
    /// Whether a unit of `node` takes part in this move. A node's units are ordered after it and
    /// begin no lower than its single unit, so the first one at or after that key is the node's
    /// own when it has any.
    pub fn moves_node(&self, node: &NodeRef) -> bool {
        let first = NodeUnitRef::new(node.clone(), Unit::SINGLE);
        self.units
            .range(first..)
            .next()
            .is_some_and(|(unit, _)| &unit.node == node)
    }

    /// The command that asked for this move, when one did. Every unit of a move is written by the
    /// same change, so they all name the same command.
    pub fn origin(&self) -> Option<&CommandExecutionReference> {
        let (_, unit_move) = self.units.first_key_value()?;
        unit_move.origin.as_ref()
    }

    /// The nodes this move places its units on. A unit its switch takes away has none.
    pub fn destination_nodes(&self) -> BTreeSet<ClusterNodeName> {
        let mut nodes = BTreeSet::new();
        for unit_move in self.units.values() {
            if let Some(destination) = &unit_move.destination {
                nodes.insert(destination.node.clone());
            }
        }
        nodes
    }
}

impl RecordedMoves {
    /// Adds what the record of `unit` in `domain` holds of the move it takes part in. The units of
    /// one move begin and switch in one write each, so they share its phase and its begin.
    pub fn insert(&mut self, domain: &DomainName, unit: &NodeUnitRef, recorded: &RecordedMove) {
        let id = recorded.unit_move.id;
        self.by_domain.entry(domain.clone()).or_default().insert(id);
        if let Some(origin) = &recorded.unit_move.origin {
            self.by_origin.entry(origin.clone()).or_default().insert(id);
        }
        match self.moves.get_mut(&id) {
            Some(record) => {
                record
                    .units
                    .insert(unit.clone(), recorded.unit_move.clone());
            }
            None => {
                let mut units = BTreeMap::new();
                units.insert(unit.clone(), recorded.unit_move.clone());
                self.moves.insert(
                    id,
                    MoveRecord {
                        domain: domain.clone(),
                        phase: recorded.phase,
                        begun_at: recorded.begun_at,
                        units,
                    },
                );
            }
        }
    }

    /// The record of move `id`, while one is recorded.
    pub fn get(&self, id: MoveId) -> Option<&MoveRecord> {
        self.moves.get(&id)
    }

    /// Whether move `id` is recorded.
    pub fn contains(&self, id: MoveId) -> bool {
        self.moves.contains_key(&id)
    }

    /// Whether a move of `domain` is recorded.
    pub fn moves_domain(&self, domain: &DomainName) -> bool {
        self.by_domain.contains_key(domain)
    }

    /// Whether a move the command executing under `origin` asked for is recorded.
    pub fn asked_by(&self, origin: &CommandExecutionReference) -> bool {
        self.by_origin.contains_key(origin)
    }

    /// Every recorded move the command executing under `origin` asked for, in the order of their
    /// identities.
    pub fn asked_moves(&self, origin: &CommandExecutionReference) -> Vec<(MoveId, &MoveRecord)> {
        let mut asked = Vec::new();
        let Some(ids) = self.by_origin.get(origin) else {
            return asked;
        };
        for id in ids {
            if let Some(record) = self.moves.get(id) {
                asked.push((*id, record));
            }
        }
        asked
    }

    /// Every recorded move, in the order of their identities.
    pub fn iter(&self) -> impl Iterator<Item = (&MoveId, &MoveRecord)> {
        self.moves.iter()
    }

    /// Whether no move is recorded.
    pub fn is_empty(&self) -> bool {
        self.moves.is_empty()
    }
}
