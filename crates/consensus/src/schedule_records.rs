//! The committed schedule of every domain: one record of its Models, one record per unit with the
//! move it takes part in, and the MQTT session retirements a write of its Models left owed.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The stored shape of the three record kinds, the one write that changes them together,
//!   their generations, the begin, switch and end of a recorded move, the payment of an owed
//!   retirement, and the recovery check that every unit stands beside the Models that schedule its
//!   node.
//! - **Depends on.** The schedule vocabulary and the keyed consensus records.
//! - **Must not know.** What a change read, who may make it, or how a node applies it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{collections::BTreeMap, io};

use error_stack::{Report, ResultExt as _};
use fjall::Keyspace;
use nervix_models::{
    ClusterSchedule, DomainName, DomainNodeUnitRef, DomainPlacement, DomainSchedule, DomainWrites,
    ModelsWrite, MoveId, MovePhase, MoveWrite, NodeRef, NodeUnitRef, OwedSessionRetirements,
    RecordGeneration, RecordedMove, RecordedMoves, ScheduledDomain, ScheduledUnit, UnitRecord,
    UnitWrite,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use crate::{
    durable_batch::{DurableBatch, StorageFailure},
    records::{Records, StoredUnder},
};

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "stored domain Models sit under this record-family tag byte in the persisted \
                  consensus state keyspace"
    )
)]
const MODELS_TAG: u8 = b's';
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "stored unit placements sit under this record-family tag byte in the persisted \
                  consensus state keyspace"
    )
)]
const UNIT_TAG: u8 = b'U';
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "stored owed MQTT session retirements sit under this record-family tag byte in \
                  the persisted consensus state keyspace"
    )
)]
const SESSION_RETIREMENTS_TAG: u8 = b'M';

/// The committed Models of one domain, under a generation that rises with every write of them. A
/// domain left without Models keeps the record, so one generation never names two writes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub(crate) struct ModelsRecord {
    pub(crate) generation: RecordGeneration,
    pub(crate) schedule: Option<DomainSchedule>,
}

impl StoredUnder<DomainName> for ModelsRecord {
    /// A schedule names its domain, and keys each entry by the node its configuration places,
    /// which every reader resolving an entry by kind relies on.
    fn is_stored_under(&self, domain: &DomainName) -> bool {
        let Some(schedule) = &self.schedule else {
            return true;
        };
        schedule.domain == *domain
            && schedule
                .nodes
                .iter()
                .all(|(node, scheduled)| *node == scheduled.identity())
    }
}

/// The stored key of a unit record names the unit, and its value holds nothing but where the unit
/// is and the move it takes part in.
impl StoredUnder<DomainNodeUnitRef> for UnitRecord {
    fn is_stored_under(&self, _: &DomainNodeUnitRef) -> bool {
        true
    }
}

/// The owed retirements of a domain name only units of that domain's ingestors, which every reader
/// keys by unit alone.
impl StoredUnder<DomainName> for OwedSessionRetirements {
    fn is_stored_under(&self, _: &DomainName) -> bool {
        true
    }
}

/// Why the writes of a change cannot be made. Such a change was planned wrongly, and makes none of
/// them.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    thiserror::Error,
)]
pub enum DomainWriteError {
    #[error(
        "the change of domain '{}' places a unit of {} '{}', which its Models do not schedule",
        .domain.as_str(),
        .node.kind.as_str(),
        .node.identifier.as_str()
    )]
    UnscheduledNode { domain: DomainName, node: NodeRef },
    #[error("the change of domain '{}' writes the Models of domain '{}'", .domain.as_str(), .written.as_str())]
    AnotherDomain {
        domain: DomainName,
        written: DomainName,
    },
    #[error(
        "the change of domain '{}' writes move '{id}' of a unit of {} '{}'{} that has no record",
        .domain.as_str(),
        .unit.node.kind.as_str(),
        .unit.node.identifier.as_str(),
        .unit.unit.status_field()
    )]
    MoveOfUnrecordedUnit {
        domain: DomainName,
        unit: NodeUnitRef,
        id: MoveId,
    },
    #[error(
        "the change of domain '{}' begins a move of {} '{}'{}, which takes part in move \
         '{recorded}' already",
        .domain.as_str(),
        .unit.node.kind.as_str(),
        .unit.node.identifier.as_str(),
        .unit.unit.status_field()
    )]
    MoveAlreadyRecorded {
        domain: DomainName,
        unit: NodeUnitRef,
        recorded: MoveId,
    },
    #[error(
        "the change of domain '{}' switches {} '{}'{} in move '{id}', which the unit's record does \
         not hold as preparing",
        .domain.as_str(),
        .unit.node.kind.as_str(),
        .unit.node.identifier.as_str(),
        .unit.unit.status_field()
    )]
    MoveNotPreparing {
        domain: DomainName,
        unit: NodeUnitRef,
        id: MoveId,
    },
    #[error(
        "the change of domain '{}' switches {} '{}'{} in move '{id}' without placing it on the \
         move's destination under the move's transition",
        .domain.as_str(),
        .unit.node.kind.as_str(),
        .unit.node.identifier.as_str(),
        .unit.unit.status_field()
    )]
    SwitchOffDestination {
        domain: DomainName,
        unit: NodeUnitRef,
        id: MoveId,
    },
    #[error(
        "a step of a recorded move in domain '{}' writes Models, begins or switches a move, or \
         places a unit other than to record what became of a switched move's state",
        .domain.as_str()
    )]
    NotAMoveStep { domain: DomainName },
    #[error(
        "the change of domain '{}' ends move '{id}' of {} '{}'{}, whose record does not hold it \
         {}",
        .domain.as_str(),
        .unit.node.kind.as_str(),
        .unit.node.identifier.as_str(),
        .unit.unit.status_field(),
        .phase.as_ref()
    )]
    MoveNotRecorded {
        domain: DomainName,
        unit: NodeUnitRef,
        id: MoveId,
        phase: MovePhase,
    },
}

/// The committed schedule of every domain.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ScheduleRecords {
    models: Records<DomainName, ModelsRecord>,
    /// Each domain's units by their identity. A domain without units has no entry.
    units: Records<DomainName, Records<NodeUnitRef, UnitRecord>>,
    /// The MQTT session retirements each domain's ingestor instances owe. A domain that owes none
    /// has no entry.
    session_retirements: Records<DomainName, OwedSessionRetirements>,
    /// The units whose records hold each move, by the move. Derived from `units` as each unit's
    /// record is put or removed, so that reading the recorded moves costs the units that move
    /// rather than every unit; never stored on its own.
    moves: Records<MoveId, MovingUnits>,
}

/// The units of one domain whose records hold one move, each with what its record holds of it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct MovingUnits {
    domain: DomainName,
    units: BTreeMap<NodeUnitRef, RecordedMove>,
}

impl ScheduleRecords {
    /// The Models of `domain`, when it has any.
    pub(crate) fn schedule(&self, domain: &DomainName) -> Option<&DomainSchedule> {
        self.models.get(domain)?.schedule.as_ref()
    }

    /// The Models of every domain that has any.
    pub(crate) fn schedules(&self) -> impl Iterator<Item = (&DomainName, &DomainSchedule)> {
        self.models
            .iter()
            .filter_map(|(domain, record)| Some((domain, record.schedule.as_ref()?)))
    }

    /// Whether no domain ever had Models.
    pub(crate) fn is_empty(&self) -> bool {
        self.models.len() == 0
    }

    /// The generation of the Models of `domain`, absent for a domain that never had any.
    pub(crate) fn models_generation(&self, domain: &DomainName) -> Option<RecordGeneration> {
        Some(self.models.get(domain)?.generation)
    }

    /// The record of `unit` in `domain`.
    pub(crate) fn unit(&self, domain: &DomainName, unit: &NodeUnitRef) -> Option<&UnitRecord> {
        self.units.get(domain)?.get(unit)
    }

    /// The record of every unit of `domain`, by node and then in unit order.
    pub(crate) fn units(
        &self,
        domain: &DomainName,
    ) -> impl Iterator<Item = (&NodeUnitRef, &UnitRecord)> {
        self.units
            .get(domain)
            .into_iter()
            .flat_map(|units| units.iter())
    }

    /// Every unit record across all domains, keyed by domain and unit identity.
    pub(crate) fn all_unit_records(
        &self,
    ) -> BTreeMap<DomainName, BTreeMap<NodeUnitRef, UnitRecord>> {
        self.units
            .iter()
            .map(|(domain, units)| {
                let by_unit = units
                    .iter()
                    .map(|(unit, record)| (unit.clone(), record.clone()))
                    .collect();
                (domain.clone(), by_unit)
            })
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn put_unit_for_test(
        &mut self,
        domain: &DomainName,
        unit: NodeUnitRef,
        record: UnitRecord,
    ) {
        self.put_unit(domain, unit, record);
    }

    /// Every move the units of every domain take part in.
    pub(crate) fn recorded_moves(&self) -> RecordedMoves {
        let mut moves = RecordedMoves::default();
        for moving in self.moves.values() {
            for (unit, recorded) in &moving.units {
                moves.insert(&moving.domain, unit, recorded);
            }
        }
        moves
    }

    /// Every move the units of every domain take part in, read from each unit's record rather than
    /// from the index of moving units, which it must equal.
    #[cfg(test)]
    pub(crate) fn recorded_moves_of_every_unit(&self) -> RecordedMoves {
        let mut moves = RecordedMoves::default();
        for (domain, units) in self.units.iter() {
            for (unit, record) in units.iter() {
                if let Some(recorded) = &record.moving {
                    moves.insert(domain, unit, recorded);
                }
            }
        }
        moves
    }

    /// The MQTT session retirements every domain's ingestor instances owe, by domain.
    pub(crate) fn owed_session_retirements(
        &self,
    ) -> std::collections::BTreeMap<DomainName, OwedSessionRetirements> {
        (&self.session_retirements).into()
    }

    /// Records that the ingestor instance `unit` of `domain` paid the retirement it owed since
    /// `generation`. Returns whether that debt was owed: a payment of a debt a later write replaced,
    /// or one recorded already, changes nothing.
    pub(crate) fn pay_session_retirement(
        &mut self,
        domain: &DomainName,
        unit: &NodeUnitRef,
        generation: RecordGeneration,
    ) -> bool {
        let Some(owed) = self.session_retirements.get(domain) else {
            return false;
        };
        let mut owed = owed.clone();
        if !owed.pay(unit, generation) {
            return false;
        }
        self.put_session_retirements(domain, owed);
        true
    }

    /// Leaves `domain` owing `owed`, as writes of its Models could have, for a generated state.
    #[cfg(test)]
    pub(crate) fn owe_session_retirements_of(
        &mut self,
        domain: &DomainName,
        owed: OwedSessionRetirements,
    ) {
        self.put_session_retirements(domain, owed);
    }

    fn put_session_retirements(&mut self, domain: &DomainName, owed: OwedSessionRetirements) {
        if owed.is_empty() {
            self.session_retirements.remove(domain);
        } else {
            self.session_retirements.insert(domain.clone(), owed);
        }
    }

    /// Where the units of `domain` run.
    fn placement(&self, domain: &DomainName) -> DomainPlacement {
        self.units(domain)
            .map(|(unit, record)| (unit.clone(), record.actual.clone()))
            .collect()
    }

    /// The Models of `domain` and where its units run, when it has Models.
    pub(crate) fn scheduled(&self, domain: &DomainName) -> Option<ScheduledDomain> {
        Some(ScheduledDomain {
            schedule: self.schedule(domain)?.clone(),
            placement: self.placement(domain),
        })
    }

    /// These records once every write of one change of `domain` is made. Each record the change
    /// writes takes its next generation, and every other record keeps the one it has.
    pub(crate) fn after(
        &self,
        domain: &DomainName,
        writes: &DomainWrites,
        raft_revision: u64,
    ) -> Result<Self, Report<DomainWriteError>> {
        let mut written = self.clone();
        match &writes.models {
            ModelsWrite::Keep => {}
            ModelsWrite::Replace(schedule) => {
                if schedule.domain != *domain {
                    return Err(Report::new(DomainWriteError::AnotherDomain {
                        domain: domain.clone(),
                        written: schedule.domain.clone(),
                    }));
                }
                written.write_models(domain, Some((**schedule).clone()));
                written.owe_session_retirements(self, domain);
            }
            ModelsWrite::Clear => {
                written.write_models(domain, None);
                written.owe_session_retirements(self, domain);
            }
        }
        for (unit, write) in &writes.units {
            match write {
                UnitWrite::Place(placed) => written.place_unit(domain, unit, placed, raft_revision),
                UnitWrite::Remove => written.remove_unit(domain, unit),
            }
        }
        for (unit, write) in &writes.moves {
            written.write_move(self, domain, unit, write, raft_revision)?;
        }
        match &writes.models {
            // The Models still schedule the node of every unit this change leaves alone.
            ModelsWrite::Keep => {
                for (unit, write) in &writes.units {
                    if let UnitWrite::Place(_) = write {
                        written.check_unit(domain, unit)?;
                    }
                }
            }
            ModelsWrite::Replace(_) | ModelsWrite::Clear => written.check_units(domain)?,
        }
        Ok(written)
    }

    fn write_models(&mut self, domain: &DomainName, schedule: Option<DomainSchedule>) {
        let generation = RecordGeneration::after(self.models_generation(domain));
        self.models.insert(
            domain.clone(),
            ModelsRecord {
                generation,
                schedule,
            },
        );
    }

    /// Records what the ingestor instances of `domain` owe their broker sessions once its Models
    /// changed from those `preceding` holds to these, under the generation of that write.
    fn owe_session_retirements(&mut self, preceding: &Self, domain: &DomainName) {
        let Some(generation) = self.models_generation(domain) else {
            return;
        };
        let owed = match self.session_retirements.get(domain) {
            Some(owed) => owed.clone(),
            None => OwedSessionRetirements::default(),
        };
        let owed = owed.after_models(
            preceding.schedule(domain),
            self.schedule(domain),
            generation,
        );
        self.put_session_retirements(domain, owed);
    }

    /// Places `unit` where `placed` says. The unit keeps the move it takes part in: only a write of
    /// the move itself begins, switches or ends one.
    fn place_unit(
        &mut self,
        domain: &DomainName,
        unit: &NodeUnitRef,
        placed: &ScheduledUnit,
        raft_revision: u64,
    ) {
        let current = self.unit(domain, unit);
        let owner_revision = match current {
            Some(record) if record.actual.execution_node() == placed.execution_node() => {
                record.owner_revision
            }
            _ => raft_revision,
        };
        let moving = current.and_then(|record| record.moving.clone());
        let record = UnitRecord {
            generation: RecordGeneration::after(current.map(|record| record.generation)),
            owner_revision,
            actual: placed.clone(),
            moving,
        };
        self.put_unit(domain, unit.clone(), record);
    }

    /// The revision that began move `id` in `domain`, while a unit of `domain` holds it preparing.
    fn preparing_move_begun_at(&self, domain: &DomainName, id: MoveId) -> Option<u64> {
        let moving = self.moves.get(&id)?;
        if moving.domain != *domain {
            return None;
        }
        for recorded in moving.units.values() {
            if recorded.phase == MovePhase::Preparing {
                return Some(recorded.begun_at);
            }
        }
        None
    }

    /// Makes `write` of the move `unit` takes part in, to these records as the change's unit writes
    /// left them. `preceding` holds the records before the change. The unit's generation versions
    /// where the unit is, which plans read, so a move's write leaves it as the change's unit writes
    /// left it: a begin or an end keeps it, and a switch takes the next one with the placement the
    /// same change writes.
    ///
    /// A move begins on a unit that takes part in none. It switches only from `Preparing`, on a unit
    /// the same change places on the move's destination under the move's transition: the unit held
    /// the move before the change, or the change creates the unit, as a regrouped reader's switch
    /// creates the units of its new layout, while another unit of the domain holds the move. It
    /// ends only on a unit that holds it.
    fn write_move(
        &mut self,
        preceding: &Self,
        domain: &DomainName,
        unit: &NodeUnitRef,
        write: &MoveWrite,
        raft_revision: u64,
    ) -> Result<(), Report<DomainWriteError>> {
        let Some(record) = self.unit(domain, unit) else {
            return Err(Report::new(DomainWriteError::MoveOfUnrecordedUnit {
                domain: domain.clone(),
                unit: unit.clone(),
                id: write.id(),
            }));
        };
        let moving = match write {
            MoveWrite::Begin(unit_move) => {
                if let Some(recorded) = &record.moving {
                    return Err(Report::new(DomainWriteError::MoveAlreadyRecorded {
                        domain: domain.clone(),
                        unit: unit.clone(),
                        recorded: recorded.unit_move.id,
                    }));
                }
                Some(RecordedMove {
                    unit_move: (**unit_move).clone(),
                    phase: MovePhase::Preparing,
                    begun_at: raft_revision,
                })
            }
            MoveWrite::Switch(unit_move) => {
                let begun_at = match &record.moving {
                    Some(recorded)
                        if recorded.unit_move.id == unit_move.id
                            && recorded.phase == MovePhase::Preparing =>
                    {
                        Some(recorded.begun_at)
                    }
                    Some(_) => None,
                    None if preceding.unit(domain, unit).is_none() => {
                        preceding.preparing_move_begun_at(domain, unit_move.id)
                    }
                    None => None,
                };
                let Some(begun_at) = begun_at else {
                    return Err(Report::new(DomainWriteError::MoveNotPreparing {
                        domain: domain.clone(),
                        unit: unit.clone(),
                        id: unit_move.id,
                    }));
                };
                if !unit_move.places_on_destination(&record.actual) {
                    return Err(Report::new(DomainWriteError::SwitchOffDestination {
                        domain: domain.clone(),
                        unit: unit.clone(),
                        id: unit_move.id,
                    }));
                }
                Some(RecordedMove {
                    unit_move: (**unit_move).clone(),
                    phase: MovePhase::Switched,
                    begun_at,
                })
            }
            MoveWrite::End { id, from } => match &record.moving {
                Some(recorded) if recorded.unit_move.id == *id && recorded.phase == *from => None,
                _ => {
                    return Err(Report::new(DomainWriteError::MoveNotRecorded {
                        domain: domain.clone(),
                        unit: unit.clone(),
                        id: *id,
                        phase: *from,
                    }));
                }
            },
        };
        let record = UnitRecord {
            generation: record.generation,
            owner_revision: record.owner_revision,
            actual: record.actual.clone(),
            moving,
        };
        self.put_unit(domain, unit.clone(), record);
        Ok(())
    }

    fn put_unit(&mut self, domain: &DomainName, unit: NodeUnitRef, record: UnitRecord) {
        self.forget_moving_unit(domain, &unit);
        if let Some(recorded) = &record.moving {
            self.index_moving_unit(domain, &unit, recorded);
        }
        match self.units.get_mut(domain) {
            Some(units) => units.insert(unit, record),
            None => {
                let mut units = Records::default();
                units.insert(unit, record);
                self.units.insert(domain.clone(), units);
            }
        }
    }

    fn remove_unit(&mut self, domain: &DomainName, unit: &NodeUnitRef) {
        self.forget_moving_unit(domain, unit);
        let Some(units) = self.units.get_mut(domain) else {
            return;
        };
        units.remove(unit);
        if units.len() == 0 {
            self.units.remove(domain);
        }
    }

    /// Takes `unit` of `domain` out of the index of the move its record holds, when it holds one.
    fn forget_moving_unit(&mut self, domain: &DomainName, unit: &NodeUnitRef) {
        let Some(record) = self.unit(domain, unit) else {
            return;
        };
        let Some(recorded) = &record.moving else {
            return;
        };
        let id = recorded.unit_move.id;
        let Some(moving) = self.moves.get_mut(&id) else {
            return;
        };
        moving.units.remove(unit);
        if moving.units.is_empty() {
            self.moves.remove(&id);
        }
    }

    /// Adds `unit` of `domain` to the index of the move `recorded` holds of.
    fn index_moving_unit(
        &mut self,
        domain: &DomainName,
        unit: &NodeUnitRef,
        recorded: &RecordedMove,
    ) {
        let id = recorded.unit_move.id;
        match self.moves.get_mut(&id) {
            Some(moving) => {
                moving.units.insert(unit.clone(), recorded.clone());
            }
            None => {
                let mut units = BTreeMap::new();
                units.insert(unit.clone(), recorded.clone());
                self.moves.insert(
                    id,
                    MovingUnits {
                        domain: domain.clone(),
                        units,
                    },
                );
            }
        }
    }

    /// Checks that every unit of `domain` is a unit of a node its Models schedule, which every
    /// reader of the two relies on.
    fn check_units(&self, domain: &DomainName) -> Result<(), Report<DomainWriteError>> {
        for (unit, _) in self.units(domain) {
            self.check_unit(domain, unit)?;
        }
        Ok(())
    }

    fn check_unit(
        &self,
        domain: &DomainName,
        unit: &NodeUnitRef,
    ) -> Result<(), Report<DomainWriteError>> {
        let scheduled = match self.schedule(domain) {
            Some(schedule) => schedule.nodes.contains_key(&unit.node),
            None => false,
        };
        if scheduled && unit.node.kind.is_schedulable() {
            return Ok(());
        }
        Err(Report::new(DomainWriteError::UnscheduledNode {
            domain: domain.clone(),
            node: unit.node.clone(),
        }))
    }

    /// Refuses recovered records no change could have left: a unit without Models that schedule its
    /// node, or a debt of a domain without Models.
    pub(crate) fn check_recovered(&self) -> io::Result<()> {
        for domain in self.session_retirements.keys() {
            if self.schedule(domain).is_none() {
                return Err(crate::durable_batch::storage_report_io(Report::new(
                    StorageFailure::InvalidState,
                )));
            }
        }
        for domain in self.units.keys() {
            self.check_units(domain)
                .change_context(StorageFailure::InvalidState)
                .map_err(crate::durable_batch::storage_report_io)?;
        }
        Ok(())
    }

    pub(crate) fn load(
        sm: &Keyspace,
        failures: &nervix_models::LocalDatabaseFailures,
    ) -> io::Result<Self> {
        let mut records = Self {
            models: Records::load(MODELS_TAG, sm, failures)?,
            units: Records::default(),
            session_retirements: Records::load(SESSION_RETIREMENTS_TAG, sm, failures)?,
            moves: Records::default(),
        };
        let units: Records<DomainNodeUnitRef, UnitRecord> = Records::load(UNIT_TAG, sm, failures)?;
        for (key, record) in units.iter() {
            let unit = NodeUnitRef::new(key.entity.node.clone(), key.unit);
            records.put_unit(&key.entity.domain, unit, record.clone());
        }
        Ok(records)
    }

    /// The key the Models of `domain` are stored under, for a test that edits a stopped store.
    #[cfg(feature = "testing")]
    pub(crate) fn stored_models_key(domain: &DomainName) -> io::Result<Vec<u8>> {
        crate::records::encode_key(MODELS_TAG, domain)
    }

    /// How many keyed records the schedule stores.
    pub(crate) fn stored_records(&self) -> Option<usize> {
        let mut records = self.models.len();
        for units in self.units.values() {
            records = records.checked_add(units.len())?;
        }
        records = records.checked_add(self.session_retirements.len())?;
        Some(records)
    }

    pub(crate) fn write_changes(
        &self,
        preceding: &Self,
        batch: &mut DurableBatch<'_>,
        sm: &Keyspace,
    ) -> io::Result<()> {
        self.models
            .write_changes(&preceding.models, MODELS_TAG, batch, sm)?;
        self.units
            .write_member_changes(&preceding.units, UNIT_TAG, stored_unit, batch, sm)?;
        self.session_retirements.write_changes(
            &preceding.session_retirements,
            SESSION_RETIREMENTS_TAG,
            batch,
            sm,
        )
    }
}

/// The key the record of `unit` in `domain` is stored under.
fn stored_unit(domain: &DomainName, unit: &NodeUnitRef) -> DomainNodeUnitRef {
    DomainNodeUnitRef::new(
        nervix_models::DomainNodeRef::new(domain.clone(), unit.node.clone()),
        unit.unit,
    )
}

impl From<&ScheduleRecords> for ClusterSchedule {
    fn from(records: &ScheduleRecords) -> Self {
        records
            .schedules()
            .map(|(domain, schedule)| ScheduledDomain {
                schedule: schedule.clone(),
                placement: records.placement(domain),
            })
            .collect()
    }
}

/// Committed records that hold exactly `schedule`, each as its first write left it.
#[cfg(test)]
impl From<ClusterSchedule> for ScheduleRecords {
    fn from(schedule: ClusterSchedule) -> Self {
        let mut records = Self::default();
        for (domain, scheduled) in &schedule.domains {
            let first = DomainWrites::between(None, Some(scheduled));
            records = meticulous::ResultExt::assured(
                records.after(domain, &first, 0),
                "the test schedules the node of every unit it places",
            );
        }
        records
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replica_changes_keep_the_owners_committed_history() {
        let domain = DomainName::parse("payments").expect("the domain name is valid");
        let unit = NodeUnitRef::new(
            NodeRef::new(
                nervix_models::ModelKind::Deduplicator,
                nervix_models::ModelName::parse("ledger").expect("the model name is valid"),
            ),
            nervix_models::Unit::SINGLE,
        );
        let owner =
            nervix_models::ClusterNodeName::parse("node-1").expect("the owner name is valid");
        let replica =
            nervix_models::ClusterNodeName::parse("node-2").expect("the replica name is valid");
        let replacement =
            nervix_models::ClusterNodeName::parse("node-3").expect("the replacement name is valid");
        let mut placed = ScheduledUnit {
            primary_node: Some(owner.clone()),
            assigned_nodes: vec![owner, replica],
            ownership_transition: None,
            wasm_state_generations: None,
            wasm_state_reset: None,
            wasm_state_recovery: None,
        };
        let mut records = ScheduleRecords::default();
        records.place_unit(&domain, &unit, &placed, 10);
        assert_eq!(records.unit(&domain, &unit).unwrap().owner_revision, 10);

        placed.assigned_nodes.push(replacement.clone());
        records.place_unit(&domain, &unit, &placed, 11);
        assert_eq!(records.unit(&domain, &unit).unwrap().owner_revision, 10);

        placed.primary_node = Some(replacement);
        records.place_unit(&domain, &unit, &placed, 12);
        assert_eq!(records.unit(&domain, &unit).unwrap().owner_revision, 12);

        records.remove_unit(&domain, &unit);
        records.place_unit(&domain, &unit, &placed, 13);
        assert_eq!(records.unit(&domain, &unit).unwrap().owner_revision, 13);
    }
}
