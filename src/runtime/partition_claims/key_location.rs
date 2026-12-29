//! Where the copies of a key lie: the lookups with which a claimant finds the units that hold keys
//! for it.
//!
//! Layer: data plane.
//!
//! - **Owns.** Asking every unit that can have a copy of a key whether it has one, which of several
//!   copies is the newest, in which order the others are forgotten, and reading the catalog of the
//!   keys that other units hold for one claimant.
//! - **Depends on.** The partition transition of the claimant's unit, the units the installed
//!   revision schedules, the claimant's requests to the owners of those units, and the memory
//!   needed for the answers of one lookup.
//! - **Must not know.** What a claimant does with a key it found, how a key's state travels, or when
//!   a transition retires.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a claimant reads its catalog once per transition and looks a demanded key up \
                  once, each again only after a failed attempt"
    )
)]

use error_stack::{Report, ResultExt as _};
use nervix_interconnect::{
    PartitionClaimSubject, PartitionKeyLocation, PartitionTransitionAnswer,
    PartitionTransitionRequest,
};
use nervix_models::{DomainName, InheritedCopyStanding, NodeRef, PartitionEpochNumber, Unit};

use super::{
    super::{
        BranchKey, Runtime,
        parametrizer_partition::copy_home::{CopyHome, HeldCopy, UsedBranch},
    },
    CatalogedKey, ClaimRequestKind, PartitionClaimError, ReadCatalog, UnitPartitionTransition,
};

/// Where the copies of a key lie that a lookup found.
///
/// A key whose external partition changed can lie in several units: in the one that claimed it last,
/// and in those it was claimed from before, as long as nobody had them forget it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::runtime) struct LocatedKey {
    /// The unit that holds the newest copy.
    pub(in crate::runtime) holder: Unit,
    /// The units that hold older copies, the newest of those first. The unit that asked can be one
    /// of them. The newest copy may have reached none of its holder's replicas yet, so the older
    /// ones stay until the claimant and its replicas have it.
    pub(in crate::runtime) outdated: Vec<Unit>,
}

impl LocatedKey {
    /// A key that only `holder` can hold outside its partition.
    pub(in crate::runtime) fn only_in(holder: Unit) -> Self {
        Self {
            holder,
            outdated: Vec::new(),
        }
    }

    /// The copies that are left once the newest one turned out to be gone, or nothing when it was
    /// the only one.
    pub(in crate::runtime) fn without_newest(self) -> Option<Self> {
        let mut older = self.outdated.into_iter();
        let holder = older.next()?;
        Some(Self {
            holder,
            outdated: older.collect(),
        })
    }

    /// The units that `claimant` has forget the key once it has the newest copy itself, in the
    /// order it asks them. The oldest copy goes first, so whoever looks for the key in between
    /// never finds an outdated copy alone.
    pub(in crate::runtime) fn into_forget_order(self, claimant: Unit) -> Vec<Unit> {
        let mut holders = self.outdated;
        holders.reverse();
        holders.push(self.holder);
        holders.retain(|holder| *holder != claimant);
        holders
    }
}

impl Runtime {
    /// Finds the units that hold copies of `key`, ordered by which copy is the newest, or nothing
    /// when no unit holds one.
    ///
    /// A demanded inherited key may have moved to any external shard on growth. Ask holders
    /// about this fingerprint only, retaining no cross-product of partition and key catalogs.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a demanded key is located once per key and epoch, again only after a failed \
                      attempt"
        )
    )]
    pub(in crate::runtime) async fn locate_partition_key(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
    ) -> error_stack::Result<Option<LocatedKey>, PartitionClaimError> {
        /// How new a unit's copy is. The unit where the key belongs has the newest one.
        /// Within one epoch, copies rank by standing (`Claimed > Begun > Retained`), so a third
        /// partition after two topic growths always continues from the new-partitioning branch of
        /// the first growth. `unit` provides a total order so lookup never stalls on a tie.
        #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
        struct CopyAge {
            current: bool,
            epoch: Option<PartitionEpochNumber>,
            standing: InheritedCopyStanding,
            unit: Unit,
        }
        #[derive(Clone, Copy)]
        struct Candidate {
            unit: Unit,
            age: CopyAge,
        }
        let peers = self.scheduled_partition_units(domain, entity, transition)?;
        let admission = || PartitionClaimError::LookupAdmission {
            entity: entity.clone(),
        };
        let bytes = peers
            .len()
            .checked_mul(std::mem::size_of::<Candidate>())
            .ok_or_else(|| Report::new(admission()))?;
        let bytes = u64::try_from(bytes).change_context_lazy(admission)?;
        let _memory = self
            .inner
            .executor
            .reserve(nervix_execution::DataKind::Source, bytes.max(1))
            .await
            .change_context_lazy(admission)?;
        let mut candidates = Vec::new();
        for peer in peers {
            nervix_primitives::task::consume_budget().await;
            if let Some(location) = self
                .locate_copy_at(domain, entity, transition, key, peer)
                .await?
            {
                candidates.push(Candidate {
                    unit: peer,
                    age: CopyAge {
                        current: !transition.current.is_inherited() && peer == transition.unit,
                        epoch: location.origin.map(|origin| origin.epoch),
                        standing: location.standing,
                        unit: peer,
                    },
                });
            }
        }
        candidates.sort_by_key(|candidate| std::cmp::Reverse(candidate.age));
        let mut candidates = candidates.into_iter();
        let Some(newest) = candidates.next() else {
            return Ok(None);
        };
        let mut outdated: Vec<Unit> = candidates.map(|older| older.unit).collect();
        if !outdated.is_empty()
            && entity.kind != nervix_models::ModelKind::Parametrizer
            && self
                .another_partition_holds_former_branch(domain, transition, key)
                .await
        {
            outdated.clear();
        }
        Ok(Some(LocatedKey {
            holder: newest.unit,
            outdated,
        }))
    }

    /// Locates the saved row of the branch that caused a relay offer. A different branch can have
    /// a row of the same key from a previous change. Only copies the tables place with this branch
    /// enter the comparison, and an equally recent copy of uncertain placement stops the offer.
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "an accepted offer finds its branch once")
    )]
    pub(in crate::runtime) async fn locate_offered_row(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
        branch: UsedBranch,
    ) -> error_stack::Result<Option<LocatedKey>, PartitionClaimError> {
        if !self.goes_on(domain, transition, key, branch) {
            return Ok(None);
        }
        #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
        struct CopyAge {
            epoch: Option<PartitionEpochNumber>,
            standing: InheritedCopyStanding,
            unit: Unit,
        }
        let peers = self.scheduled_partition_units(domain, entity, transition)?;
        let admission = || PartitionClaimError::LookupAdmission {
            entity: entity.clone(),
        };
        let bytes = peers
            .len()
            .checked_mul(std::mem::size_of::<(Unit, CopyAge)>())
            .ok_or_else(|| Report::new(admission()))?;
        let bytes = u64::try_from(bytes).change_context_lazy(admission)?;
        let _memory = self
            .inner
            .executor
            .reserve(nervix_execution::DataKind::Source, bytes.max(1))
            .await
            .change_context_lazy(admission)?;
        let mut candidates: Vec<(Unit, CopyAge)> = Vec::new();
        let mut uncertain: Option<CopyAge> = None;
        let mut holder = transition.clone();
        for peer in peers {
            nervix_primitives::task::consume_budget().await;
            let Some(location) = self
                .locate_copy_at(domain, entity, transition, key, peer)
                .await?
            else {
                continue;
            };
            let age = CopyAge {
                epoch: location.origin.map(|origin| origin.epoch),
                standing: location.standing,
                unit: peer,
            };
            holder.unit = peer;
            let copy = HeldCopy::of_origin(location.origin, transition.epoch);
            match self.copy_home(domain, &holder, key, copy) {
                CopyHome::Here if peer == branch.unit => {}
                CopyHome::Elsewhere(used) if used == branch => {}
                CopyHome::Here | CopyHome::Elsewhere(_) => continue,
                CopyHome::Unread(_) | CopyHome::Unplaced => {
                    uncertain = uncertain.max(Some(age));
                    continue;
                }
            }
            candidates.push((peer, age));
        }
        candidates.sort_by_key(|(_, age)| std::cmp::Reverse(*age));
        let mut candidates = candidates.into_iter();
        let Some((holder, age)) = candidates.next() else {
            return Ok(None);
        };
        if uncertain.is_some_and(|uncertain| uncertain >= age) {
            return Ok(None);
        }
        // Only copies whose tables placed them with this branch enter `outdated`; holders of other
        // branches keep their copies and can offer them separately.
        Ok(Some(LocatedKey {
            holder,
            outdated: candidates.map(|(unit, _)| unit).collect(),
        }))
    }

    /// Asks one scheduled unit whether it has a row or processor state for this key.
    async fn locate_copy_at(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        transition: &UnitPartitionTransition,
        key: &BranchKey,
        peer: Unit,
    ) -> error_stack::Result<Option<PartitionKeyLocation>, PartitionClaimError> {
        let request = PartitionTransitionRequest::Locate {
            subject: PartitionClaimSubject {
                domain: domain.clone(),
                entity: entity.clone(),
                epoch: transition.epoch,
                holder: peer,
                claimant: transition.unit,
            },
            fingerprint: key.fingerprint(),
        };
        let kind = ClaimRequestKind::reading(entity);
        match self.send_partition_request(request, kind).await? {
            PartitionTransitionAnswer::Located(location) => Ok(location),
            _ => Err(Report::new(PartitionClaimError::UnexpectedAnswer {
                entity: entity.clone(),
                unit: peer,
            })),
        }
    }

    /// Every unit of `entity` that the installed schedule holds in the epoch of `transition`, those
    /// it keeps for keys of earlier counts included.
    fn scheduled_partition_units(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        transition: &UnitPartitionTransition,
    ) -> error_stack::Result<Vec<Unit>, PartitionClaimError> {
        let changed = || {
            Report::new(PartitionClaimError::TopologyChanged {
                entity: entity.clone(),
            })
        };
        let installed = self.inner.executions.get(domain).ok_or_else(changed)?;
        if installed
            .revision
            .partition_epochs
            .get(&transition.parametrizer)
            .is_none_or(|epoch| epoch.number != transition.epoch)
        {
            return Err(changed());
        }
        let node = installed.revision.nodes.get(entity).ok_or_else(changed)?;
        Ok(node.units.keys().copied().collect())
    }

    /// Reads the catalog of `transition`'s unit: every key another unit holds for this one, with the
    /// unit that holds it. Where the count decides a key's place, those are the keys the previous
    /// count placed elsewhere. The place of an inherited key shows only with its records, so there a
    /// unit names the keys it already gave to this one and still has.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a unit reads its partition catalog once per transition, again only after a \
                      failed read"
        )
    )]
    pub(in crate::runtime) async fn read_partition_catalog(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        transition: &UnitPartitionTransition,
    ) -> error_stack::Result<ReadCatalog, PartitionClaimError> {
        let mut catalog = ReadCatalog::default();
        let peers = if transition.needs_key_lookup() {
            // The next change of an inherited count can begin before the last one ended, so a key
            // can also have been given to this unit by one that neither count has.
            let mut units = self.scheduled_partition_units(domain, entity, transition)?;
            units.retain(|unit| *unit != transition.unit);
            units
        } else {
            transition.catalog_peers()
        };
        for peer in peers {
            nervix_primitives::task::consume_budget().await;
            self.read_catalog_of(domain, entity, transition, peer, &mut catalog)
                .await?;
        }
        Ok(catalog)
    }

    /// Adds to `catalog` every key that the unit `holder` of `entity` holds and the current count
    /// places in `transition`'s unit.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a unit reads the catalog of another one once per transition, and again only \
                      after a failed read or once the other one may have started again"
        )
    )]
    pub(in crate::runtime) async fn read_catalog_of(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        transition: &UnitPartitionTransition,
        holder: Unit,
        catalog: &mut ReadCatalog,
    ) -> error_stack::Result<(), PartitionClaimError> {
        let mut after = None;
        loop {
            nervix_primitives::task::consume_budget().await;
            let request = PartitionTransitionRequest::CatalogShard {
                subject: PartitionClaimSubject {
                    domain: domain.clone(),
                    entity: entity.clone(),
                    epoch: transition.epoch,
                    holder,
                    claimant: transition.unit,
                },
                after,
            };
            let kind = ClaimRequestKind::reading(entity);
            let answer = self.send_partition_request(request, kind).await?;
            let PartitionTransitionAnswer::CatalogShard(shard) = answer else {
                return Err(Report::new(PartitionClaimError::UnexpectedAnswer {
                    entity: entity.clone(),
                    unit: holder,
                }));
            };
            for listed in shard.keys {
                let key = BranchKey::from_remote_key(listed.key.key).change_context_lazy(|| {
                    PartitionClaimError::CatalogKey {
                        entity: entity.clone(),
                        unit: holder,
                    }
                })?;
                let Some(key) = key else {
                    return Err(Report::new(PartitionClaimError::CatalogKey {
                        entity: entity.clone(),
                        unit: holder,
                    }));
                };
                catalog.insert_with_status(
                    listed.key.fingerprint,
                    CatalogedKey { key, holder },
                    listed.status,
                );
            }
            match shard.next {
                Some(next) => after = Some(next),
                None => return Ok(()),
            }
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "key_location_tests.rs"]
mod tests;
