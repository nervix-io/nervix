//! Whether a domain is still as a longer read of it found it.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Which write left each committed record of one domain, and naming the first record
//!   that another write left since.
//! - **Depends on.** The domain, Models and unit records of the applied state.
//! - **Must not know.** What the reader did meanwhile, or what the records configure and place.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::collections::BTreeMap;

use nervix_models::{DomainName, DomainState, NodeUnitRef, RecordGeneration};

use super::DomainReadConflict;
use crate::StateMachineData;

/// The write that left one unit's record as it is.
///
/// The generation alone does not name it: a record that was removed and created again counts its
/// writes from the first one again. The write that established the owner of such a record then has
/// a later place in the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct UnitWritten {
    generation: RecordGeneration,
    owner_revision: u64,
}

/// One domain's committed records at one moment: its lifecycle and configuration, and which write
/// left its Models and each of its units.
///
/// A read of a domain that takes time compares the records from before it with those from after it.
/// When they are the same, no unit moved, was reset, came or went in between, and the domain
/// neither stopped nor started. A pause that ended in between leaves them the same. The domain's
/// labels and how its stop went are no part of them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DomainRecords {
    domain: DomainName,
    /// Absent for a domain that does not exist.
    state: Option<Box<DomainState>>,
    /// Absent for a domain that never had Models.
    models: Option<RecordGeneration>,
    units: BTreeMap<NodeUnitRef, UnitWritten>,
}

impl DomainRecords {
    /// The first record another write left since `earlier` was read, if there is one.
    pub fn changed_since(&self, earlier: &Self) -> Option<DomainReadConflict> {
        if self.state != earlier.state {
            return Some(DomainReadConflict::Domain(self.domain.clone()));
        }
        if self.models != earlier.models {
            return Some(DomainReadConflict::Schedule(self.domain.clone()));
        }
        for unit in earlier.units.keys().chain(self.units.keys()) {
            if self.units.get(unit) != earlier.units.get(unit) {
                return Some(DomainReadConflict::Unit {
                    domain: self.domain.clone(),
                    unit: unit.clone(),
                });
            }
        }
        None
    }
}

impl StateMachineData {
    /// The committed records of `domain` in this state.
    pub(crate) fn domain_records(&self, domain: &DomainName) -> DomainRecords {
        let mut units = BTreeMap::new();
        for (unit, record) in self.schedule.units(domain) {
            let written = UnitWritten {
                generation: record.generation,
                owner_revision: record.owner_revision,
            };
            units.insert(unit.clone(), written);
        }
        DomainRecords {
            domain: domain.clone(),
            state: self.planned_domain_state(domain).map(Box::new),
            models: self.schedule.models_generation(domain),
            units,
        }
    }
}
