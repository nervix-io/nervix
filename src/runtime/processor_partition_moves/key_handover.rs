//! A processor unit's part when input of a key arrives where the key's former branch still lies.
//!
//! Layer: data plane.
//!
//! - **Owns.** Whether input of a key waits at this unit until the unit that the key's branch
//!   belongs to has taken the branch over; what this unit does when the holder of a key waits for
//!   it to take the key's branch over; and whether a branch stays here although another unit asks
//!   for it.
//! - **Depends on.** The unit's moves and their claim steps, the stored lifecycle an installed
//!   claim waits for, where a copy of a key's state belongs, and the wait that processors share
//!   with materialized relays.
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
        reason = "a key whose branch lies in one unit and goes on in another is handed over once \
                  per partition transition"
    )
)]

use std::collections::VecDeque;

use nervix_models::Unit;
use nervix_primitives::sync::Arc;
use nervix_recovery::NoReceiver as _;

use super::{
    super::{
        BranchKey, BranchTemplate, ProcessorNodeCommand, ProcessorRuntimeContext,
        parametrizer_partition::{
            PartitionClaimStep,
            copy_home::{HeldCopy, HeldCopyDisposition},
        },
        partition_claims::{ForgetAwaitedBy, LocatedKey},
        partition_holdings::HeldKeyClaim,
        partition_key_handover::{DemandedKey, KeyHandover},
        processor_parts::ProcessorParts,
    },
    ClaimProgress, InputWaits, ProcessorPartitionMoves, TakenOffer,
};

impl ProcessorPartitionMoves {
    /// The branch of `key` this unit has, when it belongs to another unit, or may as far as this
    /// node can tell now.
    pub(super) fn copy_for_another(
        &self,
        context: &ProcessorRuntimeContext,
        parts: &ProcessorParts,
        key: &BranchKey,
    ) -> Option<HeldCopy> {
        if !self.transition.needs_key_lookup() {
            return None;
        }
        let copy = HeldCopy::Branch(parts.incarnation_of(&Some(key.clone()))?);
        let home = context
            .runtime_handle
            .copy_home(&context.domain, &self.transition, key, copy);
        home.may_be_elsewhere().then_some(copy)
    }

    /// Leaves `copy`, this unit's branch of `key`, to the unit it belongs to. Input of the key that
    /// waits here goes on once that unit has the branch. Where none waits, only this unit's offer to
    /// itself looked for the key, and the branch stays until it is offered to the other unit.
    pub(super) fn hand_over(
        &mut self,
        context: &ProcessorRuntimeContext,
        key: BranchKey,
        copy: HeldCopy,
        offer: Option<TakenOffer>,
    ) {
        if offer.is_some() {
            // A taken offer holds up every further offer of the holder and counts as work of this
            // unit, so it ends before the wait begins.
            self.claimant.abandon_offered(&key);
            self.publish();
            TakenOffer::keep(offer);
        }
        if !self.claimant.is_parked(&key) {
            return;
        }
        let handover = KeyHandover::new(
            context.runtime_handle.clone(),
            Arc::clone(&self.handovers),
            key,
            copy,
        );
        let commands = self.commands.clone();
        let wait = self
            .builds
            .child_token()
            .run_until_cancelled_owned(async move {
                let ended = handover.finished().await;
                commands
                    .send(ProcessorNodeCommand::PartitionClaim(
                        ClaimProgress::HandedOver(ended),
                    ))
                    .await
                    .means_shutdown("processor unit awaiting the hand-over of a key");
            });
        nervix_primitives::task::spawn(wait);
    }

    /// Prompts the new partition's unit to claim a timed branch (`WindowProcessor` or
    /// `WasmProcessor`) as soon as this unit's own partition gives `key` away, without waiting for
    /// the next branch expiration scan or for another customer record. The caller deduplicates per
    /// branch via [`ProcessorBranchTask::try_begin_prompt_handover`].
    pub(in crate::runtime) fn prompt_handover_timed_branch(
        &mut self,
        context: &ProcessorRuntimeContext,
        key: BranchKey,
        incarnation: u64,
    ) {
        let handover = KeyHandover::new(
            context.runtime_handle.clone(),
            Arc::clone(&self.handovers),
            key.clone(),
            HeldCopy::Branch(incarnation),
        );
        let commands = self.commands.clone();
        let wait = self
            .builds
            .child_token()
            .run_until_cancelled_owned(async move {
                drop(handover.hand_over_moved_branch().await);
                commands
                    .send(ProcessorNodeCommand::PartitionClaim(
                        ClaimProgress::PromptHandoverEnded { key },
                    ))
                    .await
                    .means_shutdown("processor unit awaiting prompt hand-over of a timed branch");
            });
        nervix_primitives::task::spawn(wait);
    }

    /// Takes over a key whose holder keeps the key's further input waiting until this unit has the
    /// branch and the holder has forgotten its copy. The claim is one that input waits for, so it
    /// goes on until it settles, and the forget that follows it is one that input waits for too.
    pub(in crate::runtime) fn take_demand(
        &mut self,
        context: &ProcessorRuntimeContext,
        template: &BranchTemplate,
        parts: &ProcessorParts,
        demanded: DemandedKey,
    ) {
        let DemandedKey { epoch, key, holder } = demanded;
        if epoch != self.transition.epoch {
            return;
        }
        let runtime = &context.runtime_handle;
        let domain = &context.domain;
        if self.claimant.is_parked(&key) {
            // A claim that input or a statement waits for is under way already.
            self.holder_waits = true;
            return;
        }
        if !self.has_installed(parts, &key) {
            self.holder_waits = true;
            self.demand(runtime, domain, template, &key);
            return;
        }
        if let Some(claimed_from) = self.claimant.claim_holder(&key) {
            // The holder's offer brought the branch, and nothing here waited for it since. The
            // holder forgets its copy once a stored lifecycle names the key.
            self.holder_waits = true;
            self.claimant.await_claim(key.clone());
            let incarnation = parts.incarnation_of(&Some(key.clone()));
            self.spawn_recorded(
                key,
                parts.version(),
                incarnation,
                LocatedKey::only_in(claimed_from),
            );
            self.publish();
            return;
        }
        // The branch settled here, and its holder missed that or restored an earlier copy since, or
        // it has yet to take up the forget, which can wait behind others that no input waits for.
        let outdated = holder != self.transition.unit
            && !self.may_owe_forgets
            && self.runs_here(runtime, domain, parts, &key);
        if outdated {
            let copies = LocatedKey::only_in(holder);
            let incarnation = parts.incarnation_of(&Some(key.clone()));
            self.spawn_forgets(
                runtime,
                domain,
                key,
                parts.version(),
                incarnation,
                copies,
                ForgetAwaitedBy::HolderInput,
            );
        }
    }

    /// Whether `key` or any waiting key mark in `inputs` confirms an inherited key in this unit's
    /// current epoch.
    pub(super) fn confirms_located(&self, key: &BranchKey, inputs: &VecDeque<InputWaits>) -> bool {
        !self.transition.needs_key_lookup()
            || key.is_of_epoch(self.transition.epoch)
            || inputs.iter().any(|input| input.confirms_epoch)
    }

    /// Whether the branch of `key` in `slot` stays in this unit although `claimant` takes `step`
    /// for it. A branch that runs for this unit's own partition is confirmed here so no further
    /// claimant finds it; one kept for another partition stays listed so that partition can still
    /// locate and claim it; one the unit released earlier stays listed until input or an offer of
    /// the key resumes it.
    pub(super) fn keeps_branch(
        &mut self,
        context: &ProcessorRuntimeContext,
        parts: &mut ProcessorParts,
        claimant: Unit,
        key: &Option<BranchKey>,
        live: bool,
        step: PartitionClaimStep,
    ) -> bool {
        let (Some(branch), Some(incarnation)) = (key, parts.incarnation_of(key)) else {
            return false;
        };
        let disposition = self.holdings.keeps(
            &context.runtime_handle,
            &context.domain,
            &self.transition,
            HeldKeyClaim {
                claimant,
                key: branch,
                copy: HeldCopy::Branch(incarnation),
                step,
            },
        );
        // Input of the key that waits here confirms it once it is located. Only a branch that
        // belongs to this unit's own partition is confirmed here; one kept for another partition
        // remains misplaced for that partition to claim.
        let unconfirmed = self.holdings.needs_confirmation(key) && !self.claimant.is_moving(branch);
        if disposition == HeldCopyDisposition::KeptHere && unconfirmed && live {
            let own = self.transition.unit;
            if let Some(in_use) =
                context
                    .runtime_handle
                    .key_in_use(&context.domain, &self.transition, own, branch)
            {
                parts.follow_origin(&Some(in_use.key));
            }
            self.holdings.confirmed_here(key);
            self.publish();
        }
        disposition.is_kept()
    }
}
