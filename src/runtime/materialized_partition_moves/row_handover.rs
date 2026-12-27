//! A materialized relay unit's part when a batch of a key arrives where the row of the key's former
//! branch still lies.
//!
//! Layer: data plane.
//!
//! - **Owns.** Whether batches of a key wait at this unit until the unit that the key's row belongs
//!   to has taken the row over; what this unit does when the holder of a row waits for it to take
//!   the row over; and whether a row stays here although another unit asks for it.
//! - **Depends on.** The unit's moves and their claim steps, its materialized state, where a copy of
//!   a key's state belongs, and the wait that materialized relays share with processors.
//! - **Must not know.** How a partition decides where a key goes on, how the holder's request
//!   travels, or Plexus text.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a key whose row lies in one unit and goes on in another is handed over once per \
                  partition transition"
    )
)]

use error_stack::Report;
use nervix_models::Unit;
use nervix_primitives::sync::Arc;
use nervix_recovery::NoReceiver as _;

use super::{
    super::{
        BranchKey, MaterializedRelayStateOriginator, MaterializedRelayStateRead, Runtime,
        StateAuthorityError,
        parametrizer_partition::{
            PartitionClaimStep,
            copy_home::{HeldCopy, HeldCopyDisposition},
        },
        partition_claims::LocatedKey,
        partition_holdings::HeldKeyClaim,
        partition_key_handover::{DemandedKey, KeyHandover},
        partition_key_offers::HeldBranchQuestion,
    },
    MaterializedPartitionMoves, RelayStateCommand, RowClaimProgress, UnofferedClaim,
};

impl MaterializedPartitionMoves {
    /// What the row this unit has for `key` tells about its branch, when the unit has one.
    pub(super) fn held_copy(
        &self,
        state: &MaterializedRelayStateRead,
        key: &BranchKey,
    ) -> Option<HeldCopy> {
        let published = state.published_record(&Some(key.clone()))?;
        let stored = published.branch().as_ref()?;
        Some(HeldCopy::under(stored, &self.transition))
    }

    /// Finds where the branch of a saved row goes on using the origin of the row we hold.
    pub(in crate::runtime) fn answer_held_row(
        &self,
        runtime: &Runtime,
        state: &MaterializedRelayStateRead,
        question: HeldBranchQuestion,
    ) {
        if let Some(copy) = self.held_copy(state, question.key()) {
            question.answer_copy(runtime, &self.domain, &self.transition, copy);
        }
    }

    /// The row this unit has for `key`, when it belongs to another unit, or may as far as this node
    /// can tell now.
    pub(super) fn copy_for_another(
        &self,
        runtime: &Runtime,
        state: &MaterializedRelayStateRead,
        key: &BranchKey,
    ) -> Option<HeldCopy> {
        if !self.transition.needs_key_lookup() {
            return None;
        }
        let copy = self.held_copy(state, key)?;
        let home = runtime.copy_home(&self.domain, &self.transition, key, copy);
        home.may_be_elsewhere().then_some(copy)
    }

    /// Leaves `copy`, this unit's row of `key`, to the unit it belongs to. The key's batches, which
    /// wait here, go on once that unit has the row.
    pub(super) fn hand_over(&self, runtime: &Runtime, key: BranchKey, copy: HeldCopy) {
        let handover = KeyHandover::new(runtime.clone(), Arc::clone(&self.handovers), key, copy);
        let commands = self.commands.clone();
        let wait = self
            .releases
            .child_token()
            .run_until_cancelled_owned(async move {
                let ended = handover.finished().await;
                commands
                    .send(RelayStateCommand::PartitionClaim(
                        RowClaimProgress::HandedOver(ended),
                    ))
                    .await
                    .means_shutdown("materialized relay unit awaiting the hand-over of a key");
            });
        nervix_primitives::task::spawn(wait);
    }

    /// Takes over the row of a key whose holder keeps the key's further batches waiting until this
    /// unit has it. The holder forgets its copy as soon as this unit's replicas were offered the
    /// row, which the unit then has them offered at once.
    pub(in crate::runtime) async fn take_demand(
        &mut self,
        runtime: &Runtime,
        state: &MaterializedRelayStateOriginator,
        demanded: DemandedKey,
    ) {
        let DemandedKey { epoch, key, holder } = demanded;
        if epoch != self.transition.epoch || holder == self.transition.unit {
            return;
        }
        let branch = Some(key.clone());
        let has_row = state.read().holds_row(&branch)
            && !self.holdings.needs_confirmation(&branch)
            && !self.claimant.is_moving(&key);
        if !has_row {
            self.note_offer_demand(&key);
            self.holder_waits = true;
            self.demand(runtime, &key);
            return;
        }
        // The row is here, and its holder has yet to hear of that, or missed it, or restored an
        // earlier copy since. Asking it to forget a key twice changes nothing.
        let revision = state.read().current_lsm();
        self.holder_waits = true;
        self.unoffered.push(UnofferedClaim {
            key,
            copies: LocatedKey::only_in(holder),
            revision,
            offer_end: None,
        });
        state.request_offer(revision);
        // A revision that was offered before, or that no node stores, is followed by no save that
        // would have the holder asked.
        self.saved(runtime, state.read()).await;
    }

    /// Whether the row this unit has for `key` stays here although `claimant` asks for `step`,
    /// because this unit's own partition or another partition besides `claimant` goes on with the
    /// row's branch.
    ///
    /// When this unit's own partition goes on with the branch, the unit has the row for good,
    /// without waiting for a record of the key to show it: under the origin that the key has in the
    /// partition's table, by which readers tell it from the row of another partition. When another
    /// partition besides `claimant` goes on with the branch, the row stays listed as misplaced so
    /// that partition can still locate and claim it. While the unit looks the key up itself, that
    /// lookup settles it.
    pub(super) fn keeps_row(
        &mut self,
        runtime: &Runtime,
        state: &mut MaterializedRelayStateOriginator,
        claimant: Unit,
        key: &BranchKey,
        step: PartitionClaimStep,
    ) -> Result<bool, Report<StateAuthorityError>> {
        let Some(copy) = self.held_copy(state.read(), key) else {
            return Ok(false);
        };
        let disposition = self.holdings.keeps(
            runtime,
            &self.domain,
            &self.transition,
            HeldKeyClaim {
                claimant,
                key,
                copy,
                step,
            },
        );
        if !disposition.is_kept() {
            return Ok(false);
        }
        if disposition == HeldCopyDisposition::KeptHere {
            let branch = Some(key.clone());
            let own = self.transition.unit;
            if self.holdings.needs_confirmation(&branch)
                && !self.claimant.is_moving(key)
                && let Some(in_use) = runtime.key_in_use(&self.domain, &self.transition, own, key)
            {
                state.rebind_key(&Some(in_use.key))?;
                self.holdings.confirmed_here(&branch);
                self.publish();
            }
        }
        Ok(true)
    }
}
