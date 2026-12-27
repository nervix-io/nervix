//! The claims a processor unit begins because a key's holder offered it.
//!
//! Layer: data plane.
//!
//! - **Owns.** Whether the unit takes an offered key, what the holder is told to do with its copy,
//!   giving such a claim up without delaying any input, and settling the claims that no input
//!   waited for.
//! - **Depends on.** The unit's moves and their claim steps, the stored lifecycle they wait for,
//!   what the unit's replicas have and the forgets that wait for them, the end of a backup's copy
//!   of this node, the branch table the unit's partition publishes and the unit's quiesce
//!   accounting.
//! - **Must not know.** Why a holder offers a key, how it paces its offers, or how an offer travels.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a holder offers a key it holds outside its partition at most twice per expiry \
                  scan, and only while the key's parametrizer is in a partition transition"
    )
)]

use meticulous::OptionExt as _;
use nervix_interconnect::PartitionKeyOfferEnd;
use nervix_models::{DomainName, NodeRef, PartitionEpochNumber, Unit};
use nervix_primitives::sync::{CancellationToken, oneshot};
use nervix_recovery::NoReceiver as _;
use tracing::debug;

use super::{
    super::{
        BranchKey, BranchTemplate, ProcessorRuntimeContext, Runtime,
        entity_gate::NodeQuiesceWorkGuard, partition_claims::PartitionClaimError,
        state_replication::TakenOver,
    },
    ClaimProgress, ClaimedKey, InstallSettlement, KeyClaim, OwnCopy, ProcessorBranchSlot,
    ProcessorBranches, ProcessorPartitionMoves, is_installed,
};

/// A key that its holder offers the unit it belongs to now, because the key is in use and no record
/// of it reaches that unit.
pub(in crate::runtime) struct OfferedKey {
    /// The epoch the holder offers in.
    pub(in crate::runtime) epoch: PartitionEpochNumber,
    pub(in crate::runtime) key: BranchKey,
    pub(in crate::runtime) holder: Unit,
    /// Told what the holder does with its copy. Dropped when the unit takes no key now.
    pub(in crate::runtime) end: oneshot::Sender<PartitionKeyOfferEnd>,
}

/// An offer this unit took. It travels with the claim it began, whose holder waits until the claim
/// installed the key or was given up.
pub(in crate::runtime) struct TakenOffer {
    end: oneshot::Sender<PartitionKeyOfferEnd>,
    number: u64,
    /// The claim counts as work of the unit, so a planned hold or a backup's cut waits for its end.
    _work: NodeQuiesceWorkGuard,
}

impl TakenOffer {
    /// Ends the offer a claim may carry: the holder keeps its copy, and offers the key again.
    pub(super) fn keep(offer: Option<Self>) {
        if let Some(offer) = offer {
            answer(offer.end, PartitionKeyOfferEnd::Keep);
        }
    }
}

/// Takes one step of a key's claim with `attempt`. A claim that input waits for takes the step again
/// whenever what can end its failure arrives. An `offered` claim takes it once: its holder keeps the
/// key and offers it again, and until the claim ends that holder offers no other key and the unit
/// counts it as work. Absent once `ended`, the end of the unit's moves, ends the wait.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "each step of a key's claim is begun once per claim"
    )
)]
pub(super) async fn claim_step<T, F, Fut>(
    runtime: &Runtime,
    domain: &DomainName,
    entity: &NodeRef,
    ended: &CancellationToken,
    offered: bool,
    mut attempt: F,
) -> Option<error_stack::Result<T, PartitionClaimError>>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = error_stack::Result<T, PartitionClaimError>>,
{
    if offered {
        return Some(attempt().await);
    }
    runtime
        .until_partition_step(domain, entity, ended, attempt)
        .await
}

fn answer(offer: oneshot::Sender<PartitionKeyOfferEnd>, end: PartitionKeyOfferEnd) {
    offer
        .send(end)
        .means_peer_left("holder that offered a partition key");
}

/// The offers one unit took, numbered in the order it took them.
#[derive(Default)]
pub(super) struct OfferedClaims {
    taken: u64,
    /// The claims of the offers before this number are given up as soon as they report.
    given_up: u64,
}

impl OfferedClaims {
    fn take(
        &mut self,
        end: oneshot::Sender<PartitionKeyOfferEnd>,
        work: NodeQuiesceWorkGuard,
    ) -> TakenOffer {
        let number = self.taken;
        self.taken = number
            .checked_add(1)
            .assured("a unit takes fewer than 2^64 offers over its lifetime");
        TakenOffer {
            end,
            number,
            _work: work,
        }
    }

    fn gave_up(&self, offer: &TakenOffer) -> bool {
        offer.number < self.given_up
    }
}

impl ClaimProgress {
    /// The offer and the key of a report on an offered claim that is not installed yet.
    fn offered(&self) -> Option<(&TakenOffer, &BranchKey)> {
        match self {
            Self::Located { key, offer, .. } | Self::Claimed { key, offer, .. } => {
                offer.as_ref().map(|offer| (offer, key))
            }
            Self::Built { install, .. } => {
                install.offer.as_ref().map(|offer| (offer, &install.key))
            }
            Self::CatalogRead(_)
            | Self::Recorded { .. }
            | Self::Forgotten { .. }
            | Self::HandedOver(_) => None,
        }
    }
}

impl ProcessorPartitionMoves {
    /// Takes up `offered`, a key its holder still holds, as the unit's own work, which `work`
    /// counts. The key is claimed with the ordinary steps, unless this unit holds it already or
    /// its claim is in flight.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a holder offers a key it holds outside its partition at most twice per \
                      expiry scan"
        )
    )]
    pub(in crate::runtime) fn take_offer(
        &mut self,
        context: &ProcessorRuntimeContext,
        template: &BranchTemplate,
        instances: &ProcessorBranches,
        offered: OfferedKey,
        work: NodeQuiesceWorkGuard,
    ) {
        let OfferedKey {
            epoch,
            key,
            holder,
            end,
        } = offered;
        if epoch != self.transition.epoch {
            return;
        }
        let runtime = &context.runtime_handle;
        let domain = &context.domain;
        let claimed = self.claimant.claim_holder(&key).is_some();
        let installed = self.has_installed(instances, &key);
        if claimed && installed && holder != self.transition.unit {
            // The holder may forget its copy only once a stored lifecycle names the key. The unit
            // saves one for the first such offer, which covers every key it installed until then.
            let stored = self.lifecycle.await_claim(instances.version());
            let answer = self.answer_about_copy(context, key, end);
            nervix_primitives::task::spawn(async move {
                if stored.reached().await {
                    answer.await;
                }
            });
            return;
        }
        if claimed || self.claimant.is_parked(&key) {
            answer(end, PartitionKeyOfferEnd::Keep);
            return;
        }
        if installed {
            let outdated = holder != self.transition.unit
                && !self.may_owe_forgets
                && self.runs_here(runtime, domain, instances, &key);
            if outdated {
                nervix_primitives::task::spawn(self.answer_about_copy(context, key, end));
            } else {
                answer(end, PartitionKeyOfferEnd::Keep);
            }
            return;
        }
        let offer = self.offers.take(end, work);
        self.claimant.claim_offered(key.clone(), holder);
        self.publish();
        if self.transition.needs_key_lookup() {
            self.spawn_locate(runtime, domain, key, Some(offer));
        } else {
            let claim = KeyClaim::from_only_holder(key, holder, Some(offer));
            self.spawn_claim(runtime, domain, template, claim);
        }
    }

    /// Answers the offer of `key`, whose branch runs here and which a stored lifecycle of this unit
    /// names, once no capture of this node holds the domain: a key this node's part of a backup may
    /// miss has to be in its holder's part. When these moves end during that wait, the holder is
    /// told nothing and keeps the key.
    ///
    /// The holder forgets its copy when every replica of this unit has the key. The offer does not
    /// wait for them, since the holder's node offers no other key of the domain meanwhile. The
    /// holder keeps its copy then. The unit has it forgotten once they have the key, as
    /// [`Self::settle_unawaited`] says, or answers a later offer of it.
    fn answer_about_copy(
        &self,
        context: &ProcessorRuntimeContext,
        key: BranchKey,
        end: oneshot::Sender<PartitionKeyOfferEnd>,
    ) -> impl Future<Output = ()> + Send + 'static {
        let runtime = context.runtime_handle.clone();
        let domain = context.domain.clone();
        let ended = self.builds.child_token();
        let taken = self
            .lifecycle_placement(&runtime, &domain)
            .map(|lifecycle| TakenOver::branch(lifecycle, self.named_since, key));
        async move {
            let Some(()) = runtime.until_holders_may_forget(&domain, &ended).await else {
                return;
            };
            let Some(taken) = taken else {
                answer(end, PartitionKeyOfferEnd::Keep);
                return;
            };
            if runtime.replicas_holding(&taken).is_some() {
                answer(end, PartitionKeyOfferEnd::Forget);
            } else {
                runtime.ask_replicas_about(&taken);
                answer(end, PartitionKeyOfferEnd::Keep);
            }
        }
    }

    /// Whether the key's branch runs here in the lifetime its partition's table names.
    pub(super) fn runs_here(
        &self,
        runtime: &Runtime,
        domain: &DomainName,
        instances: &ProcessorBranches,
        key: &BranchKey,
    ) -> bool {
        let live = match instances.get(&Some(key.clone())) {
            Some(slot) => match slot.as_ref() {
                ProcessorBranchSlot::Live(_) => true,
                ProcessorBranchSlot::Released(_) | ProcessorBranchSlot::Changing { .. } => false,
            },
            None => false,
        };
        live && self.table_names(runtime, domain, instances, key)
    }

    /// Gives up every offered claim in flight as a WASM state reset begins to replace guest state in
    /// the unit. The keys stay in their holders, where their own resets cover them, and are offered
    /// again.
    pub(super) fn give_up_offered_claims(&mut self) {
        self.offers.given_up = self.offers.taken;
    }

    /// Ends the offered claim that `claim` reports on when a running step of the unit would hold the
    /// report, and all the unit's input behind it, and no input waits for the claim. Returns every
    /// other report, which waits for the step.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "an offered claim gives way to the unit's step once"
        )
    )]
    pub(in crate::runtime) fn give_way(
        &mut self,
        context: &ProcessorRuntimeContext,
        template: &BranchTemplate,
        instances: &ProcessorBranches,
        claim: ClaimProgress,
    ) -> Option<ClaimProgress> {
        match claim.offered() {
            Some((_, key)) if !self.claimant.is_parked(key) => {
                self.give_up_offer(context, template, instances, claim)
            }
            Some(_) | None => Some(claim),
        }
    }

    /// Ends the offered claim that `claim` reports on when the report cannot be used, and returns
    /// every other report.
    pub(super) fn end_unusable_offer(
        &mut self,
        context: &ProcessorRuntimeContext,
        template: &BranchTemplate,
        instances: &ProcessorBranches,
        claim: ClaimProgress,
    ) -> Option<ClaimProgress> {
        let Some((offer, key)) = claim.offered() else {
            return Some(claim);
        };
        let processor = template.owner.node.identifier.as_str();
        let usable = match &claim {
            _ if self.offers.gave_up(offer) => false,
            ClaimProgress::Located {
                result: Err(error), ..
            }
            | ClaimProgress::Claimed {
                result: Err(error), ..
            } => {
                debug!(processor, error = %format_args!("{error:#}"), "an offered key was not claimed; it stays in its holder");
                false
            }
            ClaimProgress::Claimed {
                result: Ok(ClaimedKey::Installed { incarnation, .. }),
                ..
            } => {
                // The table can have ended the lifetime since the holder looked. Input that waits
                // decides about it as it does for every other claim.
                let named = context.runtime_handle.transition_branch_incarnation(
                    &context.domain,
                    &self.transition,
                    key,
                );
                self.claimant.is_parked(key)
                    || matches!(named, Ok(Some(named)) if named == *incarnation)
            }
            ClaimProgress::Built { built, .. } => match built.as_ref() {
                Ok(_) => true,
                Err(error) => {
                    debug!(processor, error = %format_args!("{error:#}"), "an offered key's branch was not built; the key stays in its holder");
                    false
                }
            },
            _ => true,
        };
        if usable {
            Some(claim)
        } else {
            self.give_up_offer(context, template, instances, claim)
        }
    }

    /// Ends the offered claim that `claim` reports on and leaves the key in its holder. Input of
    /// the key that parked meanwhile claims it at once, as it would have without the offer.
    fn give_up_offer(
        &mut self,
        context: &ProcessorRuntimeContext,
        template: &BranchTemplate,
        instances: &ProcessorBranches,
        claim: ClaimProgress,
    ) -> Option<ClaimProgress> {
        let runtime = &context.runtime_handle;
        let domain = &context.domain;
        let (key, copies, offer) = match claim {
            ClaimProgress::Located { key, offer, .. } => (key, None, offer),
            ClaimProgress::Claimed {
                key, copies, offer, ..
            } => (key, Some(copies), offer),
            ClaimProgress::Built { install, .. } => {
                let copies = match install.settlement {
                    InstallSettlement::Located { .. } => None,
                    InstallSettlement::Claimed { copies, .. } => Some(copies),
                };
                (install.key, copies, install.offer)
            }
            ClaimProgress::CatalogRead(_)
            | ClaimProgress::Recorded { .. }
            | ClaimProgress::Forgotten { .. }
            | ClaimProgress::HandedOver(_) => return Some(claim),
        };
        if !self.claimant.is_parked(&key) {
            self.claimant.abandon_offered(&key);
            self.publish();
        } else if let Some(copies) = copies {
            let own = OwnCopy::of(&key, instances);
            let claim = KeyClaim {
                key,
                copies,
                own,
                offer: None,
            };
            self.spawn_claim(runtime, domain, template, claim);
        } else {
            self.spawn_locate(runtime, domain, key, None);
        }
        TakenOffer::keep(offer);
        None
    }

    /// Settles every installed claim that no input waits for, now that a stored lifecycle names
    /// their keys. A unit without replicas has nobody to wait for: the holders offer the keys once
    /// more, and are told to forget them then. A unit with replicas has the holders forget the keys
    /// itself, all of them together, as soon as its replicas have them. Another unit that has an
    /// older copy of such a key offers that copy itself.
    pub(super) fn settle_unawaited(
        &mut self,
        runtime: &Runtime,
        domain: &DomainName,
        instances: &ProcessorBranches,
    ) {
        let holdings = &self.holdings;
        let settled = self
            .claimant
            .settle_unawaited(|key| is_installed(holdings, instances, key));
        if settled.is_empty() {
            return;
        }
        self.holdings.claimed(settled.len());
        self.publish();
        let Some(forgets) = self.forgets_of_claimed_keys(runtime, domain) else {
            return;
        };
        let since = self.named_since;
        nervix_primitives::task::spawn(async move {
            nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "a unit has the holders of the keys it took over by their offers forget them once",
                forgets.forget_offered(settled, since)
            )
            .await;
        });
    }
}
