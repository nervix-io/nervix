//! The committed schedule of every domain: one record of its Models and one record per unit.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The stored shape of both record kinds, the one write that changes them together,
//!   their generations, and the recovery check that every unit stands beside the Models that
//!   schedule its node.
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
    ModelsWrite, NodeRef, NodeUnitRef, RecordGeneration, ScheduledDomain, ScheduledUnit,
    UnitRecord, UnitWrite,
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
/// is.
impl StoredUnder<DomainNodeUnitRef> for UnitRecord {
    fn is_stored_under(&self, _: &DomainNodeUnitRef) -> bool {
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
}

/// The committed schedule of every domain.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ScheduleRecords {
    models: Records<DomainName, ModelsRecord>,
    /// Each domain's units by their identity. A domain without units has no entry.
    units: Records<DomainName, Records<NodeUnitRef, UnitRecord>>,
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
            }
            ModelsWrite::Clear => written.write_models(domain, None),
        }
        for (unit, write) in &writes.units {
            match write {
                UnitWrite::Place(placed) => written.place_unit(domain, unit, placed),
                UnitWrite::Remove => written.remove_unit(domain, unit),
            }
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

    /// The writes that put back every record `writes` would change, as it is now.
    pub(crate) fn replaced_by(&self, domain: &DomainName, writes: &DomainWrites) -> DomainWrites {
        let models = match &writes.models {
            ModelsWrite::Keep => ModelsWrite::Keep,
            ModelsWrite::Replace(_) | ModelsWrite::Clear => match self.schedule(domain) {
                Some(schedule) => ModelsWrite::Replace(Box::new(schedule.clone())),
                None => ModelsWrite::Clear,
            },
        };
        let mut units = BTreeMap::new();
        for unit in writes.units.keys() {
            let write = match self.unit(domain, unit) {
                Some(record) => UnitWrite::Place(record.actual.clone()),
                None => UnitWrite::Remove,
            };
            units.insert(unit.clone(), write);
        }
        DomainWrites { models, units }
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

    fn place_unit(&mut self, domain: &DomainName, unit: &NodeUnitRef, placed: &ScheduledUnit) {
        let current = self.unit(domain, unit).map(|record| record.generation);
        let record = UnitRecord {
            generation: RecordGeneration::after(current),
            actual: placed.clone(),
        };
        self.put_unit(domain, unit.clone(), record);
    }

    fn put_unit(&mut self, domain: &DomainName, unit: NodeUnitRef, record: UnitRecord) {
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
        let Some(units) = self.units.get_mut(domain) else {
            return;
        };
        units.remove(unit);
        if units.len() == 0 {
            self.units.remove(domain);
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
    /// node.
    pub(crate) fn check_recovered(&self) -> io::Result<()> {
        for domain in self.units.keys() {
            self.check_units(domain)
                .change_context(StorageFailure::InvalidState)
                .map_err(crate::durable_batch::storage_report_io)?;
        }
        Ok(())
    }

    pub(crate) fn load(sm: &Keyspace) -> io::Result<Self> {
        let mut records = Self {
            models: Records::load(MODELS_TAG, sm)?,
            units: Records::default(),
        };
        let units: Records<DomainNodeUnitRef, UnitRecord> = Records::load(UNIT_TAG, sm)?;
        for (key, record) in units.iter() {
            let unit = NodeUnitRef::new(key.entity.node.clone(), key.unit);
            records.put_unit(&key.entity.domain, unit, record.clone());
        }
        Ok(records)
    }

    /// How many keyed records the schedule stores.
    pub(crate) fn stored_records(&self) -> Option<usize> {
        let mut records = self.models.len();
        for units in self.units.values() {
            records = records.checked_add(units.len())?;
        }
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
            .write_member_changes(&preceding.units, UNIT_TAG, stored_unit, batch, sm)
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
                records.after(domain, &first),
                "the test schedules the node of every unit it places",
            );
        }
        records
    }
}
