//! The offers of a unit that holds keys outside its partition: it offers each key that is
//! still in use to the unit the current partition count places it in.
//!
//! A unit claims a key for the first record of it that arrives. A key whose records stop on the way,
//! at a filter for example, is claimed by nobody, and while it is in use it does not expire either.
//! Its holder offers it, so that it moves and the partition transition can end.
//!
//! Layer: data plane.
//!
//! - **Owns.** Which held keys are in use and when their holder offers them, one offer at a time per
//!   node and domain, and none before every node knows the key's new partition; the question to the
//!   holder's own loop which partition goes on with a branch it holds; what the holder does with its
//!   copy at an offer's end; and handing an offer to the unit it names.
//! - **Depends on.** The unit's published holdings, where a copy of a key's state belongs by the
//!   branch tables of the partitions, the claim exchange, and the expiry scans of the unit, which
//!   pace its offers.
//! - **Must not know.** How the unit that takes an offer claims the key, or when a transition
//!   retires.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a unit offers the keys it holds outside its partition after an expiry scan, and \
                  only while its parametrizer is in a partition transition"
    )
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use error_stack::{Report, ResultExt as _};
use nervix_interconnect::{
    PartitionClaimSubject, PartitionKeyOfferEnd, PartitionKeyOfferRequest, RemoteOperationFailure,
    RemoteOperationSubject, RequestError,
};
use nervix_models::{
    BranchKeyFingerprint, DomainName, DomainNodeUnitRef, ModelKind, NodeRef, NodeUnitRef,
    PartitionEpochNumber, Timestamp, Unit,
};
use nervix_primitives::{
    sync::{Arc, Mutex, oneshot, watch},
    task::AbortOnDropHandle,
};
use nervix_recovery::NoReceiver as _;
use tracing::debug;

use super::{
    BranchKey, ProcessorNodeCommand, Runtime,
    materialized_partition_moves::RelayStateCommand,
    parametrizer_partition::{
        AnnouncedTable, BranchOwnershipError,
        copy_home::{HeldCopy, KeyInUse},
    },
    partition_claims::{
        ForgetAwaitedBy, ForgetPages, PartitionClaimError, UnitPartitionTransition,
    },
    processor_branch_task::ProcessorUnitRead,
    processor_partition_moves::ProcessorBranches,
};

/// A key that its holder offers the unit it belongs to now, because the key is in use and the
/// claimant has received no input that requires moving it.
pub(in crate::runtime) struct OfferedKey {
    pub(in crate::runtime) epoch: PartitionEpochNumber,
    pub(in crate::runtime) key: BranchKey,
    pub(in crate::runtime) holder: Unit,
    /// Dropped when the unit takes no key now.
    pub(in crate::runtime) end: oneshot::Sender<PartitionKeyOfferEnd>,
}

/// The offers of one unit while its parametrizer is in a partition transition. Dropping them ends
/// the offer that is under way.
pub(super) struct PartitionKeyOffers {
    idle: IdleKeys,
    ttl: Option<Duration>,
    /// Announces that a scan passed after which the unit offers. Scans during a pass count once.
    scans: watch::Sender<()>,
    _offering: AbortOnDropHandle<()>,
}

/// Whether the keys nobody uses any more have left the unit. They expire where they lie and are
/// not moved, so the unit offers no key before every idle one had the time to go.
enum IdleKeys {
    /// They leave their partitions' tables within one `TTL` from the unit's first scan.
    Expiring { since: Option<Timestamp> },
    /// They left the tables, and the unit's next scan finds that out.
    Leaving,
    /// Whatever the unit still holds and a table still names is in use.
    Gone,
}

impl IdleKeys {
    /// Takes one expiry scan at `now` into account, and returns whether the unit offers after it.
    fn scanned(&mut self, now: Timestamp, ttl: Option<Duration>) -> bool {
        match self {
            Self::Expiring { since } => {
                let since = *since.get_or_insert(now);
                let lived = match (now.duration_since(since), ttl) {
                    (Some(passed), Some(ttl)) => passed >= ttl,
                    (_, None) => true,
                    (None, Some(_)) => false,
                };
                if lived {
                    *self = Self::Leaving;
                }
                false
            }
            Self::Leaving => {
                *self = Self::Gone;
                true
            }
            Self::Gone => true,
        }
    }
}

impl PartitionKeyOffers {
    /// Begins the offers of the unit of `entity` that `transition` names, whose keys live for `ttl`
    /// after their last record.
    ///
    /// Under an inherited count nobody knows the partition of a key before a record shows it, and a
    /// table that names the key under the current count proves such a record. No idle key looks like
    /// that, so the unit offers from its first scan on.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a unit in a partition transition begins its offers once and offers after \
                      expiry scans only"
        )
    )]
    pub(super) fn begin(
        runtime: &Runtime,
        domain: &DomainName,
        entity: NodeRef,
        transition: UnitPartitionTransition,
        ttl: Option<Duration>,
    ) -> Self {
        let idle = if transition.current.is_inherited() {
            IdleKeys::Gone
        } else {
            IdleKeys::Expiring { since: None }
        };
        let (scans, mut scanned) = watch::channel(());
        let offering = OfferingUnit {
            runtime: runtime.clone(),
            domain: domain.clone(),
            entity,
            transition,
        };
        let offering = nervix_primitives::task::spawn(async move {
            while scanned.changed().await.is_ok() {
                offering.offer_held_keys().await;
            }
        });
        Self {
            idle,
            ttl,
            scans,
            _offering: AbortOnDropHandle::new(offering),
        }
    }

    /// Notes that the unit's expiry scan at `now` passed.
    pub(super) fn scanned(&mut self, now: Timestamp) {
        if self.idle.scanned(now, self.ttl) {
            self.offer_after_scan();
        }
    }

    /// Wakes the offering task after a scan that allows offers. An inherited count can offer from
    /// its first scan because a current branch table already proves that its key is in use.
    pub(super) fn offer_after_scan(&self) {
        self.scans.send_replace(());
    }
}

/// Asks the loop of a unit which partition goes on with the branch the unit holds of a key.
///
/// Under an inherited count several partitions can have a branch of one key, and only one of them
/// goes on with the branch this unit holds. The lifetime tells them apart, and the loop alone knows
/// the lifetime of the branch it holds.
pub(super) struct HeldBranchQuestion {
    /// The epoch the unit offers in.
    epoch: PartitionEpochNumber,
    key: BranchKey,
    /// Told the partition. Dropped when the unit holds no branch of the key any more, or no table
    /// its node knows goes on with that branch.
    answer: oneshot::Sender<KeyInUse>,
}

impl HeldBranchQuestion {
    pub(super) fn key(&self) -> &BranchKey {
        &self.key
    }

    /// Answers for the unit of `transition`, whose branches are `instances`.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a unit asks about each key it holds outside its partition at most twice per \
                      expiry scan, and only while its parametrizer is in a partition transition"
        )
    )]
    pub(super) fn answer(
        self,
        runtime: &Runtime,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        instances: &ProcessorBranches,
    ) {
        let Some(incarnation) = instances.incarnation_of(&Some(self.key.clone())) else {
            return;
        };
        self.answer_copy(runtime, domain, transition, HeldCopy::Branch(incarnation));
    }

    /// Answers from a copy of the key's state that the unit still holds.
    pub(super) fn answer_copy(
        self,
        runtime: &Runtime,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        copy: HeldCopy,
    ) {
        if self.epoch != transition.epoch {
            return;
        }
        if let Some(used) = runtime.partition_using(domain, transition, &self.key, copy) {
            self.answer
                .send(used)
                .means_peer_left("offers of the unit that holds the key");
        }
    }
}

/// What the offering task of one unit knows of it.
struct OfferingUnit {
    runtime: Runtime,
    domain: DomainName,
    entity: NodeRef,
    transition: UnitPartitionTransition,
}

/// How one offer ended for its holder.
enum OfferOutcome {
    /// The holder keeps the key for now.
    Kept,
    /// The other unit stored this key, so the holder forgets it.
    Moved(BranchKey),
    /// The holder no longer held the key.
    Left,
    /// The other unit takes no key now.
    Unready,
    /// This one key cannot be offered.
    Impossible,
}

impl OfferingUnit {
    /// Offers every key the unit holds that is in use. A unit that took keys over stores them only
    /// when it is asked about one again, once for all of them, so one more round follows at once.
    async fn offer_held_keys(&self) {
        let mut announced = BTreeMap::new();
        if self.offer_round(&mut announced).await {
            self.offer_round(&mut announced).await;
        }
    }

    /// Offers each held key once, in fingerprint order, and returns whether the unit kept one. The
    /// unit then forgets every key that moved, in as few requests as their size allows: it stores its
    /// lifecycle for each request, and that grows with the keys it holds.
    ///
    /// `announced` keeps what this scan's rounds found out about each partition.
    async fn offer_round(&self, announced: &mut BTreeMap<Unit, AnnouncedTable>) -> bool {
        let unit = DomainNodeUnitRef::new(
            self.entity.clone().in_domain(&self.domain),
            self.transition.unit,
        );
        let mut kept = false;
        let mut unready = BTreeSet::new();
        let mut moved = BTreeMap::new();
        let mut after = None;
        while let Some((fingerprint, key)) = self.runtime.inner.partition_holdings.next_misplaced(
            &unit,
            self.transition.epoch,
            after,
        ) {
            nervix_primitives::task::consume_budget().await;
            after = Some(fingerprint);
            let Some(using) = self.partition_using(key).await else {
                continue;
            };
            if unready.contains(&using.unit) {
                continue;
            }
            match self.is_known_everywhere(announced, &using).await {
                Ok(true) => {}
                Ok(false) => continue,
                Err(error) => {
                    debug!(
                        domain = self.domain.as_str(),
                        entity = self.entity.identifier.as_str(),
                        error = %format_args!("{error:#}"),
                        "the owner of a held key's partition did not answer; the key is offered \
                         after a later scan"
                    );
                    unready.insert(using.unit);
                    continue;
                }
            }
            match self.offer(&unit, fingerprint, using.unit, using.key).await {
                OfferOutcome::Kept => kept = true,
                OfferOutcome::Moved(key) => moved
                    .entry(using.unit)
                    .or_insert_with(|| ForgetPages::new(self.runtime.executor()))
                    .add(&key, self.transition.unit),
                OfferOutcome::Left | OfferOutcome::Impossible => {}
                OfferOutcome::Unready => {
                    unready.insert(using.unit);
                }
            }
        }
        for (claimant, pages) in moved {
            nervix_primitives::task::consume_budget().await;
            self.forget(claimant, pages).await;
        }
        kept
    }

    /// The partition that goes on with the branch this unit holds of `key`. The unit's loop is asked
    /// only while some partition uses the key, so a key that nobody uses any more costs it nothing.
    async fn partition_using(&self, key: BranchKey) -> Option<KeyInUse> {
        if !self
            .runtime
            .key_goes_on(&self.domain, &self.transition, &key)
        {
            return None;
        }
        let (answer, answered) = oneshot::channel();
        let question = HeldBranchQuestion {
            epoch: self.transition.epoch,
            key,
            answer,
        };
        // A unit that ended drops the question with its reads, which the answer below reports.
        if self.entity.kind == ModelKind::Relay {
            let unit = self.transition.unit;
            let commands = self
                .runtime
                .materialized_unit_commands(&self.subject(unit), unit)
                .ok()?;
            commands
                .send(RelayStateCommand::PartitionOfHeldRow(question))
                .await
                .means_shutdown("materialized relay unit asked about a row it holds");
        } else {
            let unit = NodeUnitRef::new(self.entity.clone(), self.transition.unit);
            let reads = {
                let execution = self.runtime.inner.executions.get(&self.domain)?;
                execution.node_tasks.get(&unit)?.reads.clone()
            };
            reads
                .send(ProcessorUnitRead::PartitionOfBranch(question))
                .await
                .means_shutdown("processor unit asked about a branch it holds");
        }
        answered.await.ok()
    }

    /// Whether every node knows that the partition of `used` has the key. The unit that takes the
    /// key over goes by the list its own node knows, and may run on any other node next. The key's
    /// new partition can have given it a lifetime that no other list names. A node that has yet to
    /// hear of it would then have the unit end the branch it took over.
    ///
    /// One answer of the partition's owner covers every key this node's table named when it asked,
    /// so a scan asks again only for a key that came in since. A lifetime that ended meanwhile is
    /// not offered.
    async fn is_known_everywhere(
        &self,
        announced: &mut BTreeMap<Unit, AnnouncedTable>,
        used: &KeyInUse,
    ) -> error_stack::Result<bool, BranchOwnershipError> {
        if let Some(table) = announced.get(&used.unit)
            && table.names(used)
        {
            return Ok(true);
        }
        let table = self
            .runtime
            .announced_table(&self.domain, &self.transition, used.unit)
            .await?;
        let named = table.names(used);
        announced.insert(used.unit, table);
        Ok(named)
    }

    /// Has the unit forget the keys of `pages`, which `claimant` stored, and waits until the unit's
    /// node has stored that. A key the unit does not forget now is offered again after a later scan.
    async fn forget(&self, claimant: Unit, pages: ForgetPages) {
        let subject = self.subject(claimant);
        for page in pages.into_pages() {
            nervix_primitives::task::consume_budget().await;
            let forgotten = self
                .runtime
                .request_partition_forget(&subject, &page, ForgetAwaitedBy::Transition)
                .await;
            if let Err(error) = forgotten {
                debug!(
                    domain = self.domain.as_str(),
                    entity = self.entity.identifier.as_str(),
                    page = %page,
                    error = %format_args!("{error:#}"),
                    "moved keys were not forgotten; they are offered again"
                );
            }
        }
    }

    /// The subject of what the unit and `claimant` ask of each other.
    fn subject(&self, claimant: Unit) -> PartitionClaimSubject {
        PartitionClaimSubject {
            domain: self.domain.clone(),
            entity: self.entity.clone(),
            epoch: self.transition.epoch,
            holder: self.transition.unit,
            claimant,
        }
    }

    /// Offers `key` to `claimant` and returns what the unit does with its copy. The units of
    /// one node and domain take turns, so the claims a transition starts by offers are bounded by
    /// the nodes that hold keys, however many keys move.
    async fn offer(
        &self,
        unit: &DomainNodeUnitRef,
        fingerprint: BranchKeyFingerprint,
        claimant: Unit,
        key: BranchKey,
    ) -> OfferOutcome {
        let turn = {
            let Some(domain) = self.runtime.inner.domains.get(&self.domain) else {
                return OfferOutcome::Unready;
            };
            Arc::clone(&domain.partition_offer_turn)
        };
        let _turn = turn.lock().await;
        let holdings = &self.runtime.inner.partition_holdings;
        if !holdings.misplaces(unit, self.transition.epoch, &fingerprint) {
            return OfferOutcome::Left;
        }
        let subject = self.subject(claimant);
        let end = match self.runtime.offer_partition_key(&subject, &key).await {
            Ok(end) => end,
            Err(error) => {
                debug!(
                    domain = self.domain.as_str(),
                    entity = self.entity.identifier.as_str(),
                    error = %format_args!("{error:#}"),
                    "a held key could not be offered to the unit it belongs to"
                );
                let too_large = error
                    .downcast_ref::<RequestError>()
                    .is_some_and(|error| matches!(error, RequestError::Encode { .. }));
                return if too_large {
                    OfferOutcome::Impossible
                } else {
                    OfferOutcome::Unready
                };
            }
        };
        match end {
            PartitionKeyOfferEnd::Forget if claimant != self.transition.unit => {
                OfferOutcome::Moved(key)
            }
            PartitionKeyOfferEnd::Forget | PartitionKeyOfferEnd::Keep => OfferOutcome::Kept,
        }
    }
}

impl Runtime {
    /// Offers `key` to the claimant `subject` names, and waits until it took the key over or gave
    /// the claim up.
    async fn offer_partition_key(
        &self,
        subject: &PartitionClaimSubject,
        key: &BranchKey,
    ) -> error_stack::Result<PartitionKeyOfferEnd, PartitionClaimError> {
        let unanswered = || PartitionClaimError::Request {
            entity: subject.entity.clone(),
            unit: subject.claimant,
        };
        let owner =
            self.partition_unit_owner(&subject.domain, &subject.entity, subject.claimant)?;
        let dispatcher = self
            .inner
            .remote_dispatcher
            .load_full()
            .ok_or_else(|| Report::new(unanswered()))?;
        let request = PartitionKeyOfferRequest {
            subject: subject.clone(),
            key: BranchKey::to_remote_key(&Some(key.clone())),
        };
        let answer = if &owner == dispatcher.local_node_id() {
            self.answer_partition_key_offer(request).await
        } else {
            dispatcher
                .request(&owner, request)
                .await
                .change_context_lazy(unanswered)?
                .result
        };
        answer.map_err(|failure| {
            Report::new(PartitionClaimError::Refused {
                entity: subject.entity.clone(),
                unit: subject.claimant,
                failure,
            })
        })
    }

    /// Hands a key its holder offers to the unit it belongs to, and answers once that unit took it
    /// over or gave the claim up. A unit that takes no key now is not ready.
    pub(crate) async fn answer_partition_key_offer(
        &self,
        request: PartitionKeyOfferRequest,
    ) -> Result<PartitionKeyOfferEnd, RemoteOperationFailure> {
        let PartitionKeyOfferRequest { subject, key } = request;
        let entity_subject = || RemoteOperationSubject::Entity {
            domain: subject.domain.clone(),
            entity: subject.entity.clone(),
        };
        let key = match BranchKey::from_remote_key(key) {
            Ok(Some(key)) => key,
            Ok(None) => {
                let reason = "an offer names no branch key".to_string();
                return Err(RemoteOperationFailure::failed(entity_subject(), reason));
            }
            Err(error) => {
                let reason = format!("{error:#}");
                return Err(RemoteOperationFailure::failed(entity_subject(), reason));
            }
        };
        let (end, ended) = oneshot::channel();
        let offered = OfferedKey {
            epoch: subject.epoch,
            key,
            holder: subject.holder,
            end,
        };
        // A unit that ended drops the offer with its command, which the answer below reports.
        if subject.entity.kind == ModelKind::Relay {
            let commands = self.materialized_unit_commands(&subject, subject.claimant)?;
            commands
                .send(RelayStateCommand::PartitionOffer(offered))
                .await
                .means_shutdown("materialized relay unit offered a partition key");
        } else {
            let commands = self.processor_unit_commands(&subject, subject.claimant)?;
            commands
                .send(ProcessorNodeCommand::PartitionOffer(offered))
                .await
                .means_shutdown("processor unit offered a partition key");
        }
        ended
            .await
            .map_err(|_| RemoteOperationFailure::not_ready(entity_subject()))
    }
}

/// The turn the units of one node and domain take to offer a key.
pub(super) type PartitionOfferTurn = Arc<Mutex<()>>;

#[cfg(all(test, not(any(feature = "shuttle", feature = "turmoil"))))]
#[path = "partition_key_offers_tests.rs"]
mod tests;
