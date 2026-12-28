//! How the owner of a parametrizer partition stores the list of its branches.
//!
//! Layer: data plane.
//!
//! - **Owns.** When an owner's registry has to be stored, where it is stored and what a save of it
//!   did.
//! - **Depends on.** The owner's registry and history, the state placement of its unit and the
//!   store-then-offer path of branch lists.
//! - **Must not know.** Which branch to create or remove, who asks for a save, Plexus text or
//!   message payloads.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use error_stack::ResultExt as _;

use super::{BranchOwnershipError, ParametrizerPartition};
use crate::runtime::{Runtime, RuntimeStatePlacement, branch_lru_state::BranchLruSnapshotError};

/// What became of a save of a partition's registry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use = "what a superseded registry holds is not stored"]
pub(super) enum RegistrySave {
    /// The store holds the registry as it stands, or a later one of the same owner.
    Stored,
    /// The store keeps the registry of a later owner. This one still tells the nodes that follow it
    /// what it decides, but no other partition may rely on what it took over, released or forgot.
    Superseded,
}

impl Runtime {
    /// Store the registry of `owner` and offer it to the partition's replicas, unless it is stored as
    /// it stands. `owner` itself says which history it forms the registry in, and nothing is stored of
    /// one that another owner on this node has gone on from.
    pub(super) fn persist_partition_registry(
        &self,
        owner: &mut ParametrizerPartition,
    ) -> error_stack::Result<RegistrySave, BranchOwnershipError> {
        if owner.has_successor {
            owner.last_save = Some(RegistrySave::Superseded);
            return Ok(RegistrySave::Superseded);
        }
        let lsm = owner.registry.version();
        if lsm <= owner.last_persisted_lsm {
            if let Some(transition) = owner.transition.as_ref() {
                transition.stored_forgets(lsm);
            }
            return Ok(RegistrySave::Stored);
        }
        let placement = self.owner_registry_placement(owner)?;
        self.store_partition_registry(owner, placement)
    }

    /// Store and offer the registry of `owner` for a sync. A partition that never held a branch has
    /// nothing to store.
    ///
    /// A registry that changed since it was stored last is stored as the partition's maintenance
    /// stores it. So is one the owner restored and has not offered since, because a replica is only
    /// sent the registry its owner published.
    pub(super) fn save_partition_registry(
        &self,
        owner: &mut ParametrizerPartition,
    ) -> error_stack::Result<RegistrySave, BranchOwnershipError> {
        if owner.has_successor {
            owner.last_save = Some(RegistrySave::Superseded);
            return Ok(RegistrySave::Superseded);
        }
        let lsm = owner.registry.version();
        if lsm == 0 {
            return Ok(RegistrySave::Stored);
        }
        let placement = self.owner_registry_placement(owner)?;
        if lsm <= owner.last_persisted_lsm && self.publishes_branch_list(&placement, lsm) {
            if let Some(transition) = owner.transition.as_ref() {
                transition.stored_forgets(lsm);
            }
            return Ok(RegistrySave::Stored);
        }
        self.store_partition_registry(owner, placement)
    }

    /// Where `owner` stores its registry. The published schema identity places the registry, and
    /// `owner` itself says which history it forms it in.
    fn owner_registry_placement(
        &self,
        owner: &ParametrizerPartition,
    ) -> error_stack::Result<RuntimeStatePlacement, BranchOwnershipError> {
        let mut placement = self
            .partition_registry_placement(&owner.subject)
            .change_context(BranchOwnershipError::StatePlacement)?;
        placement.checkpoint_lineage = owner.checkpoint_lineage.clone();
        Ok(placement)
    }

    fn store_partition_registry(
        &self,
        owner: &mut ParametrizerPartition,
        placement: RuntimeStatePlacement,
    ) -> error_stack::Result<RegistrySave, BranchOwnershipError> {
        let registry = owner.registry_checkpoint()?;
        let lsm = registry.lsm;
        let saved = match self.persist_branch_lru_snapshot(placement, registry) {
            Ok(()) => {
                owner.last_persisted_lsm = lsm;
                if let Some(transition) = owner.transition.as_ref() {
                    transition.stored_forgets(lsm);
                }
                RegistrySave::Stored
            }
            Err(error) => {
                let BranchLruSnapshotError::Superseded { .. } = error.current_context() else {
                    return Err(error.change_context(BranchOwnershipError::Persist));
                };
                tracing::debug!(
                    domain = owner.subject.domain.as_str(),
                    parametrizer = owner.subject.parametrizer.as_str(),
                    unit = ?owner.subject.unit,
                    lsm,
                    "the registry of a partition's later owner stays stored"
                );
                RegistrySave::Superseded
            }
        };
        owner.last_save = Some(saved);
        Ok(saved)
    }
}
