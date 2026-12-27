//! The receiving unit's work on a saved materialized row offered by its holder.
//!
//! Layer: data plane.
//!
//! - **Owns.** Admission of a saved-row offer, confirmation of a row that stays in place, and the
//!   lifetime and cancellation of an accepted offer.
//! - **Depends on.** The branch tables that identify a row's claimant, the unit's row claim steps,
//!   and the work guard that keeps a drain or a capture from passing an accepted offer.
//! - **Must not know.** How a row travels, how a replica stores it, or when a transition retires.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(lifecycle, reason = "a row moves once in the partition change")
)]

use error_stack::Report;
use nervix_branches::EpochLifetimes;
use nervix_interconnect::PartitionKeyOfferEnd;
use nervix_primitives::sync::{CancellationToken, DropGuard, oneshot};
use nervix_recovery::NoReceiver as _;

use super::{
    super::{
        BranchKey, MaterializedRelayStateOriginator, NodeQuiesceWorkGuard, Runtime,
        StateAuthorityError,
        parametrizer_partition::{
            PartitionClaimStep,
            copy_home::{CopyHome, UsedBranch},
        },
        partition_claims::LocatedKey,
        partition_key_offers::OfferedKey,
    },
    MaterializedPartitionMoves, RowClaimProgress, SettledRows, UnofferedClaim,
};

/// One background claim accepted by this unit. Its response keeps the holder's offer turn
/// occupied while the claim runs. The work guard makes a hold or shutdown wait for its effect.
pub(super) struct AcceptedRowOffer {
    pub(super) key: BranchKey,
    pub(super) incarnation: u64,
    /// The holder has since told the unit that it keeps input of this key waiting.
    pub(super) demanded: bool,
    pub(super) end: oneshot::Sender<PartitionKeyOfferEnd>,
    pub(super) _work: NodeQuiesceWorkGuard,
}

impl AcceptedRowOffer {
    pub(super) fn keep(self) {
        self.end
            .send(PartitionKeyOfferEnd::Keep)
            .means_peer_left("holder that offered a materialized row");
    }
}

impl MaterializedPartitionMoves {
    /// Confirms a row that stays here, or starts one offered claim while there is room. A write
    /// for the same key can use that claim. Neither a pending write nor an existing claim is
    /// restarted by an offer.
    pub(in crate::runtime) async fn take_offer(
        &mut self,
        runtime: &Runtime,
        state: &mut MaterializedRelayStateOriginator,
        offered: OfferedKey,
        incarnation: u64,
        work: NodeQuiesceWorkGuard,
    ) -> Result<(), Report<StateAuthorityError>> {
        let OfferedKey {
            epoch,
            key,
            holder,
            end,
        } = offered;
        if epoch != self.transition.epoch
            || !self.transition.current.is_inherited()
            || !self.transition.is_current_unit()
            // A row being offered from the old layout does not belong to a branch begun here
            // during the change.
            || EpochLifetimes::of(epoch).include(incarnation)
            || self.accepted_offer.is_some()
            || self.claimant.claiming() >= self.claims_bound
            || self.claimant.is_moving(&key)
            || (holder != self.transition.unit && self.is_forgetting_offer())
            // Lookup can have a holder forget its older copy. Wait until the normal claim path
            // has stored the new row and offered that revision to the replicas.
            || self.unoffered.iter().any(|claim| claim.key == key)
            || self.is_held_back()
        {
            return Ok(());
        }
        // An in-place offer only confirms what this unit has. A key can have a separate row
        // in another partition, so confirming this one must not compare or delete either row.
        let unit = self.transition.unit;
        let used = UsedBranch { unit, incarnation };
        if !runtime.goes_on(&self.domain, &self.transition, &key, used) {
            return Ok(());
        }
        let branch = Some(key.clone());
        if holder == unit {
            if self.keeps_row(runtime, state, unit, &key, PartitionClaimStep::Release)?
                && !self.holdings.needs_confirmation(&branch)
            {
                end.send(PartitionKeyOfferEnd::Keep)
                    .means_peer_left("holder that offered a materialized row");
            }
            return Ok(());
        }
        if state.read().holds_row(&branch) && !self.holdings.needs_confirmation(&branch) {
            let revision = state.read().current_lsm();
            state.request_offer(revision);
            let claim = UnofferedClaim {
                key,
                copies: LocatedKey::only_in(holder),
                revision,
                offer_end: Some(self.reserve_offer_forget()),
            };
            self.record_takeover(runtime, state, claim).await;
            end.send(PartitionKeyOfferEnd::Keep)
                .means_peer_left("holder that offered a materialized row");
            return Ok(());
        }
        self.claimant.claim_offered(key.clone(), holder);
        self.accepted_offer = Some(AcceptedRowOffer {
            key: key.clone(),
            incarnation,
            demanded: false,
            end,
            _work: work,
        });
        self.publish();
        self.spawn_locate(runtime, key);
        Ok(())
    }

    /// Keeps fresh transfers from starting while an offered row's forget is in progress.
    pub(super) fn reserve_offer_forget(&mut self) -> DropGuard {
        let finished = CancellationToken::new();
        self.offer_forget = Some(finished.clone());
        finished.drop_guard()
    }

    pub(super) fn is_forgetting_offer(&self) -> bool {
        self.offer_forget
            .as_ref()
            .is_some_and(|finished| !finished.is_cancelled())
    }

    pub(super) fn is_offered(&self, key: &BranchKey) -> bool {
        self.accepted_offer
            .as_ref()
            .is_some_and(|offer| &offer.key == key)
    }

    /// Lets a demand for this key join its existing offer.
    pub(super) fn note_offer_demand(&mut self, key: &BranchKey) {
        if let Some(offer) = self
            .accepted_offer
            .as_mut()
            .filter(|offer| &offer.key == key)
        {
            offer.demanded = true;
        }
    }

    /// The accepted offer already counts its progress as work until it settles.
    pub(in crate::runtime) fn progress_for_offer(&self, progress: &RowClaimProgress) -> bool {
        match progress {
            RowClaimProgress::Located { key, .. } | RowClaimProgress::Claimed { key, .. } => {
                self.is_offered(key)
            }
            RowClaimProgress::CatalogRead(_)
            | RowClaimProgress::Forgotten { .. }
            | RowClaimProgress::HandedOver(_) => false,
        }
    }

    pub(super) fn take_accepted_offer(&mut self, key: &BranchKey) -> Option<AcceptedRowOffer> {
        if self.is_offered(key) {
            self.accepted_offer.take()
        } else {
            None
        }
    }

    /// An offered attempt can give up when the holder is unavailable. A write that arrived in the
    /// meantime starts the ordinary demand lookup immediately.
    pub(super) fn abandon_offer(&mut self, runtime: &Runtime, key: &BranchKey) -> bool {
        let Some(offer) = self.take_accepted_offer(key) else {
            return false;
        };
        self.claimant.abandon_offered(key);
        if self.claimant.is_parked(key) {
            self.spawn_locate(runtime, key.clone());
        }
        self.publish();
        drop(offer);
        true
    }

    /// A lookup or transfer can outlive the branch that caused the offer. Its row must never
    /// create state for a later branch that happens to use the same key.
    fn offer_lost_branch(&self, runtime: &Runtime, key: &BranchKey) -> bool {
        let Some(offer) = self
            .accepted_offer
            .as_ref()
            .filter(|offer| &offer.key == key)
        else {
            return false;
        };
        let used = UsedBranch {
            unit: self.transition.unit,
            incarnation: offer.incarnation,
        };
        !runtime.goes_on(&self.domain, &self.transition, key, used)
    }

    /// Confirms that a successful offer still belongs to the branch that caused it. When the row
    /// stayed in this unit, it adopts the new origin before the holding is confirmed.
    pub(in crate::runtime) fn settle_offer_progress(
        &mut self,
        runtime: &Runtime,
        state: &mut MaterializedRelayStateOriginator,
        progress: RowClaimProgress,
    ) -> error_stack::Result<SettledRows, StateAuthorityError> {
        let (key, confirms_here) = match &progress {
            RowClaimProgress::Located {
                key,
                result: Ok(None),
            }
            | RowClaimProgress::Claimed {
                key,
                result: Ok(None),
                ..
            } => {
                self.abandon_offer(runtime, key);
                return Ok(SettledRows::default());
            }
            RowClaimProgress::Located {
                key,
                result: Ok(Some(copies)),
            } => (key, copies.holder == self.transition.unit),
            RowClaimProgress::Claimed {
                key, result: Ok(_), ..
            } => (key, false),
            _ => return Ok(self.progress(runtime, state.read(), progress)),
        };
        if self.offer_lost_branch(runtime, key) {
            self.abandon_offer(runtime, key);
            return Ok(SettledRows::default());
        }
        if confirms_here {
            let branch = Some(key.clone());
            let holds_branch = self.held_copy(state.read(), key).is_some_and(|copy| {
                runtime.copy_home(&self.domain, &self.transition, key, copy) == CopyHome::Here
            });
            if !holds_branch {
                self.abandon_offer(runtime, key);
                return Ok(SettledRows::default());
            }
            if let Some(row) = state.read().published_record(&branch)
                && !BranchKey::same_origin(row.branch(), &branch)
            {
                state.rebind_key(&branch)?;
            }
            let Some(offer) = self.take_accepted_offer(key) else {
                return Ok(SettledRows::default());
            };
            let mut settled = SettledRows::default();
            self.locate(runtime, key.clone(), None, &mut settled);
            self.publish();
            offer.keep();
            return Ok(settled);
        }
        Ok(self.progress(runtime, state.read(), progress))
    }
}
