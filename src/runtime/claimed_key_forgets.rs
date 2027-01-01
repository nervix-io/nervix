//! The forgets that end a processor unit's claims: the units a key came from drop their copies of
//! it once the unit that claimed it and that unit's replicas have the key.
//!
//! Layer: data plane.
//!
//! - **Owns.** In which order the units that have copies of a claimed key are told to forget it,
//!   which forgets share a request when a unit owes several at once, and that no request names a
//!   key which one of the claimant's replicas lacks.
//! - **Depends on.** The forget requests of a claimant and their pages, the wait for a unit's
//!   replicas, the placement of the claimant's branch lifecycle and the claimant's command channel.
//! - **Must not know.** How a key is located, released or installed, when a lifecycle is stored,
//!   what a holder does to forget a key, or Plexus text.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::collections::VecDeque;

use nervix_interconnect::PartitionClaimSubject;
use nervix_models::{DomainName, NodeRef, PartitionEpochNumber, Unit};
use nervix_primitives::sync::CancellationToken;
use nervix_recovery::NoReceiver as _;

use super::{
    BranchKey, ProcessorNodeCommand, Runtime, RuntimeStatePlacement,
    partition_claims::{
        CatalogedKey, ForgetAwaitedBy, ForgetOutcome, ForgetPage, ForgetPages, PartitionClaimError,
        ReadCatalog, UnitPartitionTransition,
    },
    processor_partition_moves::ClaimProgress,
    state_replication::{HeldBy, TakenOver, WhileMissing},
};

/// The forgets one unit asks for, for the keys it claimed from other units.
///
/// Until the claimant's replicas have a key, a copy of it in another unit can be the only one on
/// another server. So each forget waits for them, while the key's input has long gone on. The end
/// of the claimant's moves ends the waits, and the copies stay for whoever claims for the unit next.
#[derive(Clone)]
pub(super) struct ClaimedKeyForgets {
    pub(super) runtime: Runtime,
    pub(super) domain: DomainName,
    pub(super) entity: NodeRef,
    pub(super) epoch: PartitionEpochNumber,
    pub(super) claimant: Unit,
    /// The transition of this claimant unit, used to verify when a locally-forgotten branch has
    /// ended across every partition view.
    pub(super) transition: UnitPartitionTransition,
    /// Places the claimant's branch lifecycle, which names the keys it claimed.
    pub(super) lifecycle: RuntimeStatePlacement,
    /// How the claimant learns what came of a forget.
    pub(super) commands: nervix_primitives::sync::mpsc::Sender<ProcessorNodeCommand>,
    /// The end of the claimant's moves.
    pub(super) ended: CancellationToken,
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "each key a unit claimed is forgotten once by every other unit that has a copy"
    )
)]
impl ClaimedKeyForgets {
    /// Has each of `holders`, one after another, forget `key`, which the claimant's lifecycle names
    /// from revision `since` on. One that fails for good keeps the ones after it from being asked:
    /// their copies are newer than the one that stays.
    pub(super) async fn forget(
        self,
        key: BranchKey,
        since: u64,
        incarnation: Option<u64>,
        holders: Vec<Unit>,
        awaited_by: ForgetAwaitedBy,
    ) {
        let taken = self.taken(&key, since);
        for holder in holders {
            nervix_primitives::task::consume_budget().await;
            let page = ForgetPage::of(&key, holder);
            let Some(result) = self
                .runtime
                .forget_claimed_keys(
                    &self.claim_from(holder),
                    &page,
                    &taken,
                    awaited_by,
                    &self.ended,
                )
                .await
            else {
                return;
            };
            let failed = result.is_err();
            self.report(page, result).await;
            if failed {
                return;
            }
            if awaited_by == ForgetAwaitedBy::HolderInput {
                // The older input may continue after this holder's local save. Its replicas still
                // need the removal: keep the transition forget running separately so waiting for
                // them never holds up local forgets of the other holders.
                let followup = self.clone();
                let key = key.clone();
                nervix_primitives::task::spawn(async move {
                    followup
                        .confirm_after_local_forget(key, since, incarnation, holder)
                        .await;
                });
            }
        }
    }

    /// Confirms the removal on a holder's replicas after its local save released older input.
    /// The claimant's replicas must have the branch before the holder offers that removal, unless
    /// the branch has already ended everywhere (with no partition view still naming it).
    async fn confirm_after_local_forget(
        &self,
        key: BranchKey,
        since: u64,
        incarnation: Option<u64>,
        holder: Unit,
    ) {
        let page = ForgetPage::of(&key, holder);
        let taken = self.taken(&key, since);
        let result = self
            .runtime
            .forget_claimed_keys_after_local_forget(
                &self.claim_from(holder),
                &page,
                &taken,
                &self.transition,
                &key,
                incarnation,
                &self.ended,
            )
            .await;
        if let Some(Err(error)) = result {
            self.report(page, Err(error)).await;
        }
    }

    /// Has the holders of `owed` forget the keys the claimant took from them, all of which its
    /// lifecycle names from revision `since` on.
    ///
    /// The keys that the replicas have share as few requests as their size allows. A key that they
    /// lack holds back the ones behind it, and never one before it. Only a forget that fails for
    /// good is reported.
    pub(super) async fn forget_owed(self, owed: ReadCatalog, since: u64) {
        for key in owed.keys() {
            nervix_primitives::task::consume_budget().await;
            self.runtime.ask_replicas_about(&self.taken(key, since));
        }
        let mut unasked = VecDeque::new();
        let owed = owed.into_keys().into_iter();
        let Some(()) = self.forget_in_turn(owed, since, &mut unasked).await else {
            return;
        };
        while let Some(page) = unasked.pop_front() {
            nervix_primitives::task::consume_budget().await;
            // The claimant has got another replica, which has to confirm the page's keys as well.
            for key in page.keys().flatten() {
                nervix_primitives::task::consume_budget().await;
                self.runtime.ask_replicas_about(&self.taken(&key, since));
            }
            let holder = page.holder;
            let keys = page
                .keys()
                .flatten()
                .map(|key| CatalogedKey { key, holder });
            let Some(()) = self.forget_in_turn(keys, since, &mut unasked).await else {
                return;
            };
        }
    }

    /// Has the holders of `offered` forget the keys the claimant took over by their offers, all of
    /// which its lifecycle names from revision `since` on, once the claimant's replicas have them.
    ///
    /// A key that needs no such wait stays with its holder. That one offers it again and is told to
    /// forget it then, which asks no holder twice for the same key.
    pub(super) async fn forget_offered(self, offered: ReadCatalog, since: u64) {
        let mut owed = ReadCatalog::default();
        for CatalogedKey { key, holder } in offered.into_keys() {
            nervix_primitives::task::consume_budget().await;
            let held = self.runtime.replicas_holding(&self.taken(&key, since));
            if held.is_none() {
                owed.insert(key.fingerprint(), CatalogedKey { key, holder });
            }
        }
        self.forget_owed(owed, since).await;
    }

    /// Has the holders of `keys` forget them as the replicas confirm one after another, and adds
    /// each request that a changed schedule held back to `unasked`. Returns nothing once the
    /// claimant's moves ended.
    async fn forget_in_turn(
        &self,
        keys: impl Iterator<Item = CatalogedKey>,
        since: u64,
        unasked: &mut VecDeque<ForgetPage>,
    ) -> Option<()> {
        let mut pages = ForgetPages::new(self.runtime.executor());
        let mut held = HeldBy::Nobody;
        for CatalogedKey { key, holder } in keys {
            nervix_primitives::task::consume_budget().await;
            let taken = self.taken(&key, since);
            let confirmed = match self.runtime.replicas_holding(&taken) {
                Some(confirmed) => confirmed,
                None => {
                    // The keys collected so far need not wait for this one. While their holders
                    // answer, the replicas confirm further keys, which then share requests again.
                    let ready =
                        std::mem::replace(&mut pages, ForgetPages::new(self.runtime.executor()));
                    let ready_held = std::mem::replace(&mut held, HeldBy::Nobody);
                    self.forget_pages(ready, &ready_held, unasked).await?;
                    let waited = self
                        .runtime
                        .until_replicas_hold(&taken, WhileMissing::GiveUp, &self.ended)
                        .await;
                    match waited {
                        Some(confirmed) => confirmed,
                        None if self.ended.is_cancelled() => return None,
                        None => {
                            // The branch ended here, or a step of the unit is replacing its state.
                            // Only in the second case is there a forget to ask for, some time
                            // later, so the key waits beside the others.
                            nervix_primitives::task::spawn(self.clone().forget(
                                key,
                                since,
                                None,
                                vec![holder],
                                ForgetAwaitedBy::Transition,
                            ));
                            continue;
                        }
                    }
                }
            };
            held = held.along_with(confirmed);
            pages.add(&key, holder);
        }
        self.forget_pages(pages, &held, unasked).await
    }

    /// Has the holders of `pages` forget their keys, which `held` have, and adds each page to
    /// `unasked` whose holder was not asked. Returns nothing once the claimant's moves ended.
    async fn forget_pages(
        &self,
        pages: ForgetPages,
        held: &HeldBy,
        unasked: &mut VecDeque<ForgetPage>,
    ) -> Option<()> {
        for page in pages.into_pages() {
            nervix_primitives::task::consume_budget().await;
            let subject = self.claim_from(page.holder);
            let asked = self
                .runtime
                .forget_held_keys(
                    &subject,
                    &page,
                    held,
                    ForgetAwaitedBy::Transition,
                    &self.ended,
                )
                .await?;
            match asked {
                Ok(ForgetOutcome::Forgotten) => {}
                Ok(ForgetOutcome::NotAsked) => unasked.push_back(page),
                Err(error) => self.report(page, Err(error)).await,
            }
        }
        Some(())
    }

    /// The branch of `key`, which the claimant's lifecycle names from revision `since` on, as its
    /// replicas have to have it.
    fn taken(&self, key: &BranchKey, since: u64) -> TakenOver {
        TakenOver::branch(self.lifecycle.clone(), since, key.clone())
    }

    /// The subject of what the claimant asks `holder` for.
    fn claim_from(&self, holder: Unit) -> PartitionClaimSubject {
        PartitionClaimSubject {
            domain: self.domain.clone(),
            entity: self.entity.clone(),
            epoch: self.epoch,
            holder,
            claimant: self.claimant,
        }
    }

    async fn report(&self, page: ForgetPage, result: error_stack::Result<(), PartitionClaimError>) {
        self.commands
            .send(ProcessorNodeCommand::PartitionClaim(
                ClaimProgress::Forgotten { page, result },
            ))
            .await
            .means_shutdown("processor unit awaiting a partition forget");
    }
}
