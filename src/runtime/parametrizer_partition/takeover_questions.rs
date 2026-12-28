//! How a partition drops its copy of a branch that another partition took over, and the question
//! whether that one has the branch, which a record of the branch's key elsewhere asks.
//!
//! Layer: data plane.
//!
//! - **Owns.** The step that drops a copy, and that it waits for an older one in a third partition;
//!   when a partition may take it before it is told to, so that a record of the key does not wait
//!   for another partition's replicas; the question whether a partition has a branch that was given
//!   to it, for the partition that gave it and for a third one with a record of the key; what a
//!   partition answers to that; and that it looks for a key it was given and lacks.
//! - **Depends on.** The partition's registry and table, which partition a key was given to, the
//!   question itself and this node's captures of a domain.
//! - **Must not know.** What a replica confirmed, how a key is located, or Plexus text.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_interconnect::KeyTakeover;

use super::*;
use crate::runtime::{RuntimeStatePlacement, state_replication::HeldBy};

/// The registry revision in which this partition no longer holds a claimed branch, and the owner
/// run that saved it. The request waits for its replicas after releasing the partition's lock.
pub(super) struct ForgottenPartition {
    placement: Option<RuntimeStatePlacement>,
    revision: u64,
    start: HolderStart,
}

impl Runtime {
    /// Drops this partition's copy of the branch of `key`, which it gave to the partition
    /// `claimant`, once that one has the branch. A record of the key waits here meanwhile.
    ///
    /// The external partition an inherited key left can hold older records of it, and its reader
    /// hands out one record after another. Once the claimant stored the branch, this partition
    /// removes its local copy so the record can continue. It keeps the removal in its published
    /// holdings until its assigned replicas confirm it and the claimant's later forget settles.
    /// While either partition rests for a move, whoever has the record waits for that move to end.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "an older record of a key this partition gave away has the copy dropped once"
        )
    )]
    pub(super) async fn give_key_up(
        &self,
        service: &ParametrizerPartitionService,
        claimant: Unit,
        key: &BranchKey,
    ) -> Result<(), RemoteOperationFailure> {
        self.confirm_key_takeover(service, service.subject.unit, claimant, key)
            .await?;
        match self.partition_owner_readiness(service).await {
            OwnerReadiness::Decides(mut owner) => {
                if owner.given_to(key) == Some(claimant) {
                    let forgotten = self.forget_moved_key(service, &mut owner, key).await?;
                    if forgotten.placement.is_some() {
                        // The older input may continue after the local save. Maintenance clears
                        // the published removal when this partition's replicas store it, even if
                        // the claimant has since stopped asking for a forget.
                        service.await_replicas(forgotten.revision);
                    } else if let Some(transition) = owner.transition.as_mut() {
                        // A transient runtime has no saved copy another node can promote.
                        transition.confirmed_forgets(forgotten.revision);
                    }
                }
                Ok(())
            }
            OwnerReadiness::Rests => Err(service.resting_refusal()),
            // The caller looks at the partition afresh, and finds what became of it.
            OwnerReadiness::NotOwner => Ok(()),
        }
    }

    /// Returns once the partition `claimant` has the branch of `key` that the partition `holder` gave
    /// it. Until then the partition of `service`, which has a record of the key, refuses it, and
    /// whoever has the record asks again.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a partition asks about a key given to another one only for a record of it"
        )
    )]
    pub(super) async fn confirm_key_takeover(
        &self,
        service: &ParametrizerPartitionService,
        holder: Unit,
        claimant: Unit,
        key: &BranchKey,
    ) -> Result<(), RemoteOperationFailure> {
        let question = PartitionClaimSubject {
            claimant,
            ..service.claim_from(holder)
        };
        let takeover = self
            .request_key_takeover(&question, key)
            .await
            .map_err(|error| service.claim_failure(&error))?;
        match takeover {
            KeyTakeover::Settled => Ok(()),
            KeyTakeover::Pending => Err(RemoteOperationFailure::not_ready(subject_failure(
                &service.subject,
            ))),
        }
    }

    /// Drops the branch of `key`, which another partition took over from `owner`, and returns once
    /// that is stored and every running follower knows it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a former partition forgets one moved branch key once per repartition epoch"
        )
    )]
    pub(super) async fn forget_moved_key(
        &self,
        service: &ParametrizerPartitionService,
        owner: &mut ParametrizerPartition,
        key: &BranchKey,
    ) -> Result<ForgottenPartition, RemoteOperationFailure> {
        let subject = &service.subject;
        if owner.table.is_released(key) && owner.owes_forget(key) {
            // This entry is all that remembers an older copy in a third partition. The owner's
            // maintenance has that one forgotten first.
            return Err(RemoteOperationFailure::not_ready(subject_failure(subject)));
        }
        // A cut that asked for its instant may have read the claimant's partition before the
        // claimant took the branch over, so it must still find the branch here.
        let _backup_publication = self.backup_publication_after_cuts(&subject.domain).await;
        // A branch that was given away counts in its new partition, and here no more.
        let counted = !owner.gave_away(key);
        let change = owner.forget(key);
        if counted && change.is_some() {
            self.observe_owned_branch_removed(&subject.domain, &subject.parametrizer, key, None);
        }
        if change.is_some() || !service.claim_steps_are_settled(owner, self) {
            self.settle_claim_step(service, owner, change.as_ref())
                .await?;
        }
        let placement = if self.inner.state_store.is_some() {
            let mut placement = self
                .partition_registry_placement(subject)
                .map_err(|_| RemoteOperationFailure::not_ready(subject_failure(subject)))?;
            placement.checkpoint_lineage = owner.checkpoint_lineage.clone();
            Some(placement)
        } else {
            None
        };
        let revision = owner.registry.version();
        if let Some(placement) = placement.as_ref() {
            self.announce_stored_checkpoint(placement, revision);
        }
        let Some(transition) = owner.transition.as_ref() else {
            return Err(RemoteOperationFailure::not_ready(subject_failure(subject)));
        };
        let start = transition.start();
        Ok(ForgottenPartition {
            placement,
            revision,
            start,
        })
    }

    /// Finish the forget only after each replica assigned to this partition stored the registry
    /// without the claimed key. The owner lock is free throughout that wait.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a holder checks the assigned replicas once per forgotten branch key during \
                      a repartition epoch"
        )
    )]
    pub(super) async fn confirm_parametrizer_forget(
        &self,
        service: &ParametrizerPartitionService,
        forgotten: ForgottenPartition,
    ) -> Result<(), RemoteOperationFailure> {
        let subject = subject_failure(&service.subject);
        let held = match forgotten.placement {
            Some(placement) => {
                self.wait_for_holder_replicas(subject.clone(), placement, forgotten.revision)
                    .await?
            }
            None => HeldBy::Nobody,
        };
        let mut installed = service.owner.lock().await;
        let Some(owner) = installed.as_mut() else {
            return Err(RemoteOperationFailure::not_ready(subject));
        };
        let Some(transition) = owner.transition.as_mut() else {
            // The partition already retired this transition while the replica wait ran. Its
            // claimant no longer needs a pending holding from this owner.
            return Ok(());
        };
        if transition.start() != forgotten.start || !self.is_still_held(&held) {
            return Err(RemoteOperationFailure::not_ready(subject));
        }
        transition.confirmed_forgets(forgotten.revision);
        Ok(())
    }

    /// Answers whether the partition that `subject` names as claimant has the branch of `key`, which
    /// the holder gave it. If it has, that is stored and every running follower knows it by then.
    ///
    /// While this node's capture holds the domain the answer is no: the holder's node may still have
    /// to capture the branch. A partition that lacks the key although nobody is claiming it looks
    /// for the key by itself: the claim that the key was given for ended before it was done.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "another partition asks about a key given to this one only for a record of it"
        )
    )]
    pub(in crate::runtime) async fn answer_key_takeover(
        &self,
        subject: &PartitionClaimSubject,
        key: &BranchKey,
    ) -> Result<PartitionTransitionAnswer, RemoteOperationFailure> {
        let Some(partition) = subject.claiming_partition() else {
            return Err(RemoteOperationFailure::rejected(subject.operation()));
        };
        let not_ready = || RemoteOperationFailure::not_ready(subject_failure(&partition));
        let service = self
            .branch_partition_service(&partition)
            .map_err(|_| not_ready())?;
        let mut installed = match self.partition_owner_readiness(&service).await {
            OwnerReadiness::Decides(owner) => owner,
            OwnerReadiness::Rests => return Err(service.resting_refusal()),
            OwnerReadiness::NotOwner => return Err(not_ready()),
        };
        if self.is_domain_held_for_capture(&partition.domain) {
            return Ok(PartitionTransitionAnswer::Takeover(KeyTakeover::Pending));
        }
        let owner = &mut *installed;
        // A step that ended early is settled first. The answer counts only what is settled, and a
        // maintenance pass, which this question may wake, begins only from there.
        if !service.claim_steps_are_settled(owner, self) {
            let _backup_publication = self.backup_publication(&partition.domain);
            self.settle_claim_step(&service, owner, None).await?;
        }
        if owner.registry.contains_key(key) {
            return Ok(PartitionTransitionAnswer::Takeover(KeyTakeover::Settled));
        }
        if let Some(transition) = owner.transition.as_mut()
            && service.claims.try_lock().is_ok()
        {
            transition.catalog_done = false;
            service.takeovers.send_replace(());
        }
        Ok(PartitionTransitionAnswer::Takeover(KeyTakeover::Pending))
    }
}

#[cfg(test)]
#[path = "takeover_questions_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "takeover_questions_shuttle_tests.rs"]
mod shuttle_tests;
