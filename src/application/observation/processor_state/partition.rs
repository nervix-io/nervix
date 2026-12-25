//! Which copy of each branch a count includes while partition claims are in flight.
//!
//! Layer: control plane.
//! - **Owns.** A bounded census of branch fingerprints, and choosing the current partition's
//!   installed copy or its holder.
//! - **Depends on.** Committed partition counts, the key catalogs of the units and the state-read
//!   memory the whole count was admitted.
//! - **Must not know.** Checkpoint transfer, branch tasks or how publications are mutated.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns inspection copy selection")
)]

use std::collections::{BTreeMap, BTreeSet};

use nervix_execution::{ADMISSION_TOKEN_BYTES, GrowingCharge, Reservation};
use nervix_models::{
    BranchKeyFingerprint, ResolvedParametrizerPartitions, StateInspectionRejection, Unit,
};

use crate::application::observation::inspection_pages::{
    InspectionGrowth, grow_inspection, inspection_refusal,
};

pub(in crate::application::observation) struct PartitionInspection {
    partitions: ResolvedParametrizerPartitions,
    catalogs: BTreeMap<Unit, nervix_models::StateInspectionKeyCatalog>,
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "processor or generator bookkeeping independently tracks branches; use branch-owned parts or the partition table in https://app.clickup.com/t/86bd1z1bj"
        )
    )]
    owners: BTreeMap<BranchKeyFingerprint, InspectionKeyOwner>,
    memory: GrowingCharge,
    max_bytes: u64,
}

struct InspectionKeyOwner {
    unit: Unit,
    origin: Option<nervix_models::InheritedPartitionOrigin>,
    ambiguous: bool,
}

impl PartitionInspection {
    /// An empty census under `memory`, which it grows as catalogs arrive, up to `max_bytes`.
    pub(in crate::application::observation) fn new(
        partitions: ResolvedParametrizerPartitions,
        memory: Reservation,
        max_bytes: u64,
    ) -> Self {
        Self {
            partitions,
            catalogs: BTreeMap::new(),
            owners: BTreeMap::new(),
            memory: GrowingCharge::new(memory),
            max_bytes,
        }
    }

    pub(in crate::application::observation) fn filter(
        &self,
        unit: Unit,
    ) -> Result<nervix_interconnect::MaterializedPartitionFilter, StateInspectionRejection> {
        if self.owners.values().any(|owner| owner.ambiguous) {
            return Err(StateInspectionRejection::NotReady);
        }
        Ok(nervix_interconnect::MaterializedPartitionFilter {
            catalog: self
                .catalogs
                .get(&unit)
                .ok_or(StateInspectionRejection::NotReady)?
                .clone(),
            excluded: self.exclusions(unit)?,
        })
    }

    fn reserve(&mut self, keys: usize) -> Result<InspectionGrowth, StateInspectionRejection> {
        // Charge catalog storage, the keyed owner index, the request's exclusion copy and tree
        // allocation overhead before retaining a catalog. Sparse trees can allocate a whole node
        // for one entry; overcharge those nodes as well as the four simultaneous representations.
        // The whole census uses one reply budget.
        let entry = std::mem::size_of::<BranchKeyFingerprint>()
            .checked_add(std::mem::size_of::<Unit>())
            .ok_or(StateInspectionRejection::ReplyTooLarge)?;
        let entries = keys
            .checked_mul(entry)
            .ok_or(StateInspectionRejection::ReplyTooLarge)?;
        let catalog_bytes = entries
            .checked_add(std::mem::size_of::<BTreeSet<BranchKeyFingerprint>>())
            .ok_or(StateInspectionRejection::ReplyTooLarge)?;
        let bytes = catalog_bytes
            .checked_mul(64)
            .ok_or(StateInspectionRejection::ReplyTooLarge)?;
        let bytes = u64::try_from(bytes)
            .map_err(|error| inspection_refusal(error, StateInspectionRejection::ReplyTooLarge))?;
        let total = self
            .memory
            .required()
            .checked_add(bytes)
            .ok_or(StateInspectionRejection::ReplyTooLarge)?;
        if total > self.max_bytes {
            return Err(StateInspectionRejection::ReplyTooLarge);
        }
        grow_inspection(&mut self.memory, bytes)
    }

    /// Record one unit's catalog. A class without room for it records nothing and reports the
    /// charge the census needs, which the whole read starts again under.
    pub(in crate::application::observation) async fn record(
        &mut self,
        unit: Unit,
        catalog: nervix_models::StateInspectionKeyCatalog,
    ) -> Result<InspectionGrowth, StateInspectionRejection> {
        if let InspectionGrowth::Short { needed } = self.reserve(catalog.len())? {
            return Ok(InspectionGrowth::Short { needed });
        }
        // The catalog is recorded on the caller's task in cooperative units of keys, yielding
        // between them; the read's deadline ends it between two units.
        let mut cooperative = nervix_execution::CooperativeUnits::new();
        for key in catalog.fingerprints() {
            cooperative.item().await;
            let origin = catalog.origin(key);
            let current = if self.partitions.is_inherited() {
                origin.map(|origin| self.partitions.unit_of(origin.partition.seed()))
            } else {
                Some(self.partitions.unit_of(key.partition_seed()))
            };
            match self.owners.entry(*key) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(InspectionKeyOwner {
                        unit,
                        origin,
                        ambiguous: false,
                    });
                }
                std::collections::btree_map::Entry::Occupied(mut entry) => {
                    let previous = entry.get();
                    let epoch = origin.map(|origin| origin.epoch);
                    let previous_epoch = previous.origin.map(|origin| origin.epoch);
                    if self.partitions.is_inherited() && epoch > previous_epoch {
                        entry.insert(InspectionKeyOwner {
                            unit,
                            origin,
                            ambiguous: false,
                        });
                    } else if self.partitions.is_inherited() && epoch < previous_epoch {
                        continue;
                    } else if Some(unit) == current {
                        entry.insert(InspectionKeyOwner {
                            unit,
                            origin,
                            ambiguous: false,
                        });
                    } else if Some(previous.unit) != current {
                        // Two holders without an installed claimant do not identify one source.
                        if self.partitions.is_inherited() {
                            entry.get_mut().ambiguous = true;
                        } else {
                            return Err(StateInspectionRejection::NotReady);
                        }
                    }
                }
            }
        }
        self.catalogs.insert(unit, catalog);
        Ok(InspectionGrowth::Grown)
    }

    fn exclusions(
        &self,
        unit: Unit,
    ) -> Result<BTreeSet<BranchKeyFingerprint>, StateInspectionRejection> {
        let catalog = self
            .catalogs
            .get(&unit)
            .ok_or(StateInspectionRejection::NotReady)?;
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "processor or generator bookkeeping independently tracks branches; use branch-owned parts or the partition table in https://app.clickup.com/t/86bd1z1bj"
            )
        )]
        let mut excluded = BTreeSet::new();
        for key in catalog.fingerprints() {
            if self.owners.get(key).is_none_or(|owner| owner.unit != unit) {
                excluded.insert(*key);
            }
        }
        Ok(excluded)
    }
}

/// What capturing the census of a whole read came to.
pub(in crate::application::observation) enum CensusCapture {
    /// The census, of an entity whose partitions are moving.
    Captured(Option<PartitionInspection>),
    /// The read runs again with `needed` bytes admitted for its census.
    Short { needed: u64 },
}

impl CensusCapture {
    /// The read was admitted no census yet and keeps one, which grows from the least charge.
    pub(in crate::application::observation) const NOT_ADMITTED: Self = Self::Short {
        needed: ADMISSION_TOKEN_BYTES,
    };
}

/// A census after one unit's catalog: grown to hold it, or short of the room it needs, in which
/// case the census and its charge are gone.
pub(in crate::application::observation) enum RecordedCensus {
    Grown(PartitionInspection),
    Short { needed: u64 },
}

impl PartitionInspection {
    /// Record one unit's catalog, cooperatively on the caller's task.
    pub(in crate::application::observation) async fn recorded(
        mut self,
        unit: Unit,
        catalog: nervix_models::StateInspectionKeyCatalog,
    ) -> Result<RecordedCensus, StateInspectionRejection> {
        match self.record(unit, catalog).await? {
            InspectionGrowth::Grown => Ok(RecordedCensus::Grown(self)),
            InspectionGrowth::Short { needed } => Ok(RecordedCensus::Short { needed }),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU16;

    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_execution::{ADMISSION_TOKEN_BYTES, Executor, MemoryClass};

    use super::*;

    fn key(seed: u64) -> BranchKeyFingerprint {
        let mut bytes = [9; 32];
        bytes[..8].copy_from_slice(&seed.to_le_bytes());
        BranchKeyFingerprint::new(bytes)
    }

    fn fixture(executor: &Executor, count: u16, max_bytes: u64) -> PartitionInspection {
        PartitionInspection {
            partitions: ResolvedParametrizerPartitions::Direct(
                NonZeroU16::new(count).assured("fixture counts are positive"),
            ),
            catalogs: BTreeMap::new(),
            owners: BTreeMap::new(),
            memory: GrowingCharge::new(
                executor
                    .try_reserve(MemoryClass::StateRead, ADMISSION_TOKEN_BYTES)
                    .assured("bounded fixture admission"),
            ),
            max_bytes,
        }
    }

    #[nervix_primitives::test]
    async fn the_installed_partition_wins_in_both_read_orders_and_both_count_directions() {
        struct Case {
            count: u16,
            holder: Unit,
            claimant: Unit,
        }
        let cases = [
            Case {
                count: 8,
                holder: Unit::partition(1),
                claimant: Unit::partition(5),
            },
            Case {
                count: 4,
                holder: Unit::partition(5),
                claimant: Unit::partition(1),
            },
            Case {
                count: 1,
                holder: Unit::partition(5),
                claimant: Unit::SINGLE,
            },
        ];
        let executor = Executor::default();
        for case in cases {
            for claimant_first in [false, true] {
                for installed in [false, true] {
                    nervix_primitives::task::consume_budget().await;
                    let moving = key(5);
                    let held =
                        nervix_models::StateInspectionKeyCatalog::Direct(BTreeSet::from([moving]));
                    let claimed = if installed {
                        held.clone()
                    } else {
                        nervix_models::StateInspectionKeyCatalog::Direct(BTreeSet::new())
                    };
                    let mut inspection = fixture(&executor, case.count, 1_048_576);
                    let holder = case.holder;
                    let claimant = case.claimant;
                    let recorded = if claimant_first {
                        match inspection.record(claimant, claimed).await {
                            Ok(_) => inspection.record(holder, held).await,
                            Err(rejection) => Err(rejection),
                        }
                    } else {
                        match inspection.record(holder, held).await {
                            Ok(_) => inspection.record(claimant, claimed).await,
                            Err(rejection) => Err(rejection),
                        }
                    };
                    recorded.assured("one holder and its claimant are consistent");
                    let excluded = inspection
                        .exclusions(holder)
                        .assured("the holder was sampled");
                    assert_eq!(excluded.contains(&moving), installed);
                    assert!(
                        inspection
                            .exclusions(claimant)
                            .assured("the claimant was sampled")
                            .is_empty()
                    );
                    let selected = if installed { claimant } else { holder };
                    assert_eq!(
                        inspection.owners.get(&moving).map(|holder| holder.unit),
                        Some(selected)
                    );
                }
            }
        }
    }

    #[nervix_primitives::test]
    async fn an_inherited_census_selects_the_copy_with_the_newest_origin() {
        let executor = Executor::default();
        let key = key(5);
        for order in [[0usize, 1, 2], [2, 1, 0], [1, 0, 2]] {
            let mut inspection = PartitionInspection::new(
                ResolvedParametrizerPartitions::Inherited(
                    NonZeroU16::new(4).assured("four is positive"),
                ),
                executor
                    .try_reserve(MemoryClass::StateRead, ADMISSION_TOKEN_BYTES)
                    .assured("the empty state-read class admits the census"),
                1_048_576,
            );
            let origins = [(7, 1, 3), (13, 2, 1), (10, 3, 2)].map(|(partition, epoch, unit)| {
                nervix_models::InheritedPartitionOrigin {
                    partition: nervix_models::ExternalPartition::new(partition),
                    epoch: nervix_models::PartitionEpochNumber::new(
                        std::num::NonZeroU64::new(epoch).assured("the epoch is positive"),
                    ),
                    unit: Unit::partition(unit),
                }
            });
            for index in order {
                let origin = origins[index];
                let mut catalog = nervix_models::StateInspectionKeyCatalog::default();
                catalog.insert(key, Some(origin));
                inspection
                    .record(origin.unit, catalog)
                    .await
                    .assured("the catalogs are coherent");
            }
            for (unit, excluded) in [(3, true), (1, true), (2, false)] {
                assert_eq!(
                    inspection
                        .filter(Unit::partition(unit))
                        .assured("the unit was sampled")
                        .excluded
                        .contains(&key),
                    excluded
                );
            }
        }
    }

    #[nervix_primitives::test]
    async fn a_census_is_refused_before_retaining_a_catalog_beyond_its_byte_budget() {
        let executor = Executor::default();
        let mut inspection = fixture(&executor, 8, 1);
        let result = inspection
            .record(
                Unit::partition(1),
                nervix_models::StateInspectionKeyCatalog::Direct(BTreeSet::from([key(5)])),
            )
            .await;
        assert_eq!(result, Err(StateInspectionRejection::ReplyTooLarge));
        assert!(inspection.catalogs.is_empty());
        assert!(inspection.owners.is_empty());
    }
}
