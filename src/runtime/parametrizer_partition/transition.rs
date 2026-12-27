//! What a partition owner keeps only while its parametrizer's partition count changes.
//!
//! Layer: data plane.
//!
//! - **Owns.** An owner's part in one partition transition, as one value that ends as a whole: where
//!   both counts place a key, the keys the owner holds outside their partition and publishes for
//!   claimants, which claimant it gave one to, whether they may leave once they are idle, and
//!   whether it took over every key its claim catalog named. What of that goes on in the next
//!   transition when it begins before this one ended. How the partition services of a node leave a
//!   retired transition, and whether an owner left the one a claimant still asks it about. Whether
//!   every node knows the branches that a partition's table names.
//! - **Depends on.** The installed partition services and the tables they show, the question to a
//!   partition's owner, the transition a unit's plan carries and the holdings a unit publishes.
//! - **Must not know.** How the leader finds a transition settled, how a claimed key's lifetime moves
//!   between partitions, or Plexus text.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::collections::BTreeMap;

use nervix_branches::EpochLifetimes;

use super::{copy_home::KeyInUse, *};
use crate::runtime::partition_claims::{GivenKey, KeyPartitionTarget};

/// An owner's part in its parametrizer's partition transition. Every field serves only the
/// transition, so they begin together and end together.
pub(super) struct OwnerTransition {
    pub(super) unit: UnitPartitionTransition,
    holdings: HoldingsTracker,
    /// Whether this owner took over every key its claim catalog named, or has no catalog to read.
    pub(super) catalog_done: bool,
    /// When this owner first scanned for idle branches in the transition.
    first_scan: Option<Timestamp>,
    /// Whether a claimant took a key over from this partition since its last expiry scan.
    gave_since_scan: bool,
}

/// A partition's table as this node held it when it asked the partition's owner, which has answered
/// since.
///
/// An owner tells its followers of a branch in one round, which can reach this node before another
/// one, and it answers no question during a round. So every node that round got to knows each branch
/// this table names. One it did not get to, because the node was out of reach or the round ended
/// early, gets the complete table before the owner answers that node's next question.
pub(in crate::runtime) struct AnnouncedTable {
    table: StdArc<BranchTableView>,
}

impl AnnouncedTable {
    /// Whether the table names the lifetime in which `used` is in use.
    pub(in crate::runtime) fn names(&self, used: &KeyInUse) -> bool {
        match self.table.entry(&used.key) {
            Some(entry) => entry.incarnation == used.incarnation,
            None => false,
        }
    }
}

impl OwnerTransition {
    /// Begins the part partition `subject` has in the transition of `unit`, and publishes which of
    /// the branches in `registry` it holds outside their partition.
    #[cfg(test)]
    pub(super) fn begin(
        runtime: &Runtime,
        subject: &BranchPartitionSubject,
        unit: UnitPartitionTransition,
        registry: &BranchRegistry<BranchKey, ()>,
    ) -> Self {
        Self::begin_with_given(runtime, subject, unit, registry, std::iter::empty())
    }

    /// Begins the part partition `subject` has in the transition of `unit`, preserving any branches
    /// that a previous run of this partition already gave away (`given`) and still keeps draining
    /// until their claimant forgets them.
    pub(super) fn begin_with_given(
        runtime: &Runtime,
        subject: &BranchPartitionSubject,
        unit: UnitPartitionTransition,
        registry: &BranchRegistry<BranchKey, ()>,
        given: impl IntoIterator<Item = (BranchKey, GivenKey)>,
    ) -> Self {
        let holdings = HoldingsTracker::begin_with_given(
            runtime,
            partition_key(subject),
            &unit,
            registry.branches().map(|(key, _)| Some(key.clone())),
            given,
        );
        // A partition only the previous count has takes over no key. An inherited key is taken over
        // once its producer shows where it lies. So a catalog names one only when it was given to
        // this partition before, and this owner has yet to learn of that.
        let catalog_done = !unit.is_current_unit();
        Self {
            unit,
            holdings,
            catalog_done,
            first_scan: None,
            gave_since_scan: false,
        }
    }

    /// Which start of the partition's part in the transition this is. Every key the partition gives
    /// away names it.
    pub(super) fn start(&self) -> HolderStart {
        self.holdings.start()
    }

    /// Whether this partition counts `key` among those it holds outside their place.
    pub(super) fn holds_outside_place(&self, key: &BranchKey) -> bool {
        self.holdings.needs_confirmation(&Some(key.clone()))
    }

    /// Input of the current epoch reached this partition with `key`. A key held since before the
    /// change therefore stays here, and is no longer pending. Under inherited partitioning, a
    /// report carrying an earlier epoch's origin (such as timer output from a branch that has not
    /// seen new input yet) leaves the key pending for claimants.
    pub(super) fn confirm(&mut self, key: &BranchKey) {
        if self.unit.needs_key_lookup() && !key.is_of_epoch(self.unit.epoch) {
            return;
        }
        let key = Some(key.clone());
        if self.holdings.needs_confirmation(&key) {
            self.holdings.confirmed_here(&key);
            self.holdings.publish(0, 0);
        }
    }

    /// Numbers the lifetime that begins next in `registry`, this owner's, above every lifetime given
    /// before the change. While records of a key can reach several partitions, another one of them may
    /// go on with the branch the key had before, and the two are told apart by their numbers.
    pub(super) fn number_next_branch(&self, registry: &mut BranchRegistry<BranchKey, ()>) {
        if self.unit.needs_key_lookup() {
            registry.number_from(EpochLifetimes::of(self.unit.epoch).first());
        }
    }

    /// Notes that a claimant takes a key over from this partition.
    pub(super) fn gave_one(&mut self) {
        self.gave_since_scan = true;
    }

    /// Notes that the partition `claimant` asked for `key` with the handle `asked_with`, and that
    /// the key goes there. Its catalog names the key from now on. Returns whether what this
    /// partition remembers about the handover changed.
    pub(super) fn give_to(&mut self, claimant: Unit, asked_with: &BranchKey) -> bool {
        let given = GivenKey {
            claimant,
            asked_for: asked_with.inherited_origin(),
        };
        if self.holdings.gave(asked_with, given) {
            self.holdings.publish(0, 0);
            true
        } else {
            false
        }
    }

    /// How this partition gave `key` away, while it keeps the key only until the claimant has it
    /// forgotten. Only an inherited key can still be asked for here then: the external partition it
    /// left may hold older records of it. Where the count computes a key's place, nobody else asks.
    fn given(&self, key: &BranchKey) -> Option<GivenKey> {
        match self.holdings.target_of(key) {
            Some(KeyPartitionTarget::Given(given)) => Some(given),
            Some(KeyPartitionTarget::Known(_) | KeyPartitionTarget::Unknown) | None => None,
        }
    }

    /// How this partition gave `key` away, for a checkpoint of its registry while the key drains.
    pub(super) fn given_for_checkpoint(&self, key: &BranchKey) -> Option<GivenKey> {
        match self.holdings.target_of(key) {
            Some(KeyPartitionTarget::Given(given)) => Some(given),
            Some(KeyPartitionTarget::Known(claimant)) => Some(GivenKey {
                claimant,
                asked_for: None,
            }),
            Some(KeyPartitionTarget::Unknown) | None => None,
        }
    }

    /// Begins the scan at `now` for branches idle longer than `ttl`. Returns whether it passes over
    /// the ones this partition holds outside their place.
    ///
    /// Their records go to another partition now, so they look idle here however active they are.
    /// Where the count decides a key's place, that partition takes all of them over, and expires
    /// the idle ones itself. An inherited key is taken over only for a record of it, and one without
    /// records has to leave here, or the transition would never end. Two things show that a record
    /// may still be on its way:
    ///
    /// - The change began less than one TTL ago. The reader of a new external partition may only be
    ///   starting, so the key's idle time counts from no earlier than the change.
    /// - Keys still leave this partition. An entry point places one key after another, and each may
    ///   have to be taken over first, so a record of another key may wait behind them. Every key
    ///   leaves once, so that ends.
    pub(super) fn begin_expiry_scan(&mut self, now: Timestamp, ttl: std::time::Duration) -> bool {
        let keys_are_leaving = std::mem::take(&mut self.gave_since_scan);
        let first_scan = *self.first_scan.get_or_insert(now);
        // A domain clock set back to before the first scan is no sign of idleness either.
        let just_began = match now.duration_since(first_scan) {
            Some(elapsed) => elapsed < ttl,
            None => true,
        };
        keys_are_leaving || just_began || !self.unit.needs_key_lookup()
    }

    /// Whether a claimant took a key over from this partition since its last expiry scan began.
    pub(super) fn gave_since_scan(&self) -> bool {
        self.gave_since_scan
    }

    /// Counts one key this owner took over from another partition.
    pub(super) fn claimed_one(&mut self) {
        self.holdings.claimed_one();
        self.holdings.publish(0, 0);
    }

    /// Notes that this owner took over `key`, as a catalog named it. The catalog names the record
    /// that the key was given for. Where that is one of this epoch, or the count computes the key's
    /// place, the key is where it belongs. Otherwise only its next record shows that, so the key
    /// counts as held outside its place until then, and the partition the record comes to still
    /// finds the branch here.
    pub(super) fn claimed_from_catalog(&mut self, key: &BranchKey) {
        if !self.unit.shows_place_here(key) {
            self.holdings.hold_unplaced(key);
            self.holdings.publish(0, 0);
        }
    }

    /// Withdraws every published key `registry` no longer holds.
    pub(super) fn withdraw_removed(&mut self, registry: &BranchRegistry<BranchKey, ()>) {
        if self.holdings.retain(|key| registry.contains_key(key)) {
            self.holdings.publish(0, 0);
        }
    }
}

impl ParametrizerPartition {
    /// The partition that this one gave the branch of `key` to, while the branch only waits here to
    /// be forgotten and a record can still ask for it, here or in a third partition.
    pub(super) fn given_to(&self, key: &BranchKey) -> Option<Unit> {
        self.given(key).map(|given| given.claimant)
    }

    /// How this partition gave the branch of `key` away, while [`Self::given_to`] names one.
    fn given(&self, key: &BranchKey) -> Option<GivenKey> {
        if !self.table.is_released(key) {
            return None;
        }
        self.transition.as_ref()?.given(key)
    }

    /// Whether the partition `claimant` may take the branch of `key` over from this one, or have it
    /// forgotten here. Where the count decides a key's place, only the partition it names may.
    ///
    /// Where a key lies otherwise shows only with the records the claimant got. The key's own origin
    /// does not tell: a claimant that learned of the key from a catalog, or took it over before the
    /// count changed again, names an external partition the key has left since.
    pub(super) fn may_give(&self, key: &BranchKey, claimant: Unit) -> bool {
        let Some(transition) = &self.transition else {
            return false;
        };
        transition.unit.needs_key_lookup()
            || transition.unit.current.unit_of(&Some(key.clone())).ok() == Some(claimant)
    }

    /// Goes on with what `former`, this node's owner of the same partition in the epoch before, had
    /// under way: the keys it gave away and still keeps, the forgets it still owes, and whether
    /// another partition may have a key for it that it has yet to learn of.
    ///
    /// Only an inherited count can change again before its last change has ended. Without this, an
    /// older record would find a key it gave away as one that lives here, and nobody would have the
    /// copies forgotten that it took keys over from. A key given to a partition that the new count
    /// lacks counts as held here again: that one takes over nothing any more, and no record may wait
    /// for it.
    pub(super) fn continue_claims(&mut self, former: &Self) {
        let Some(transition) = self.transition.as_mut() else {
            return;
        };
        if !transition.unit.needs_key_lookup() {
            return;
        }
        let Some(former_transition) = &former.transition else {
            // Every key had its place before this change, so none was given to this partition.
            transition.catalog_done = true;
            return;
        };
        if former_transition.catalog_done {
            transition.catalog_done = true;
        }
        let current_units = transition.unit.current.units();
        let mut gave = false;
        for (key, entry) in former.table.branches.iter() {
            let given = former
                .given(key)
                .filter(|given| current_units.contains(&given.claimant));
            if given.is_none() && entry.pending_forget.is_none() {
                continue;
            }
            if self.table.entry(key).is_none() {
                continue;
            }
            self.table.owe_forget(key, entry.pending_forget.clone());
            if let Some(given) = given {
                self.table.release(key);
                gave |= transition.holdings.gave(key, given);
            }
        }
        if gave {
            transition.holdings.publish(0, 0);
        }
    }
}

impl Runtime {
    /// This node's table of the partition `unit` under the current count of `transition`, once every
    /// node knows what it names. It asks the partition's owner once, and fails when that owner does
    /// not answer.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a unit that offers the keys it holds outside their partition asks once per \
                      partition and expiry scan, and again only for a key that came in since"
        )
    )]
    pub(in crate::runtime) async fn announced_table(
        &self,
        domain: &DomainName,
        transition: &UnitPartitionTransition,
        unit: Unit,
    ) -> error_stack::Result<AnnouncedTable, BranchOwnershipError> {
        let service = self.branch_partition_service(&BranchPartitionSubject {
            domain: domain.clone(),
            parametrizer: transition.parametrizer.clone(),
            unit,
            epoch: transition.epoch,
        })?;
        let table = service.view.load_full();
        if service.decides_here {
            // A round keeps the owner locked until it ends.
            let owner = self.installed_partition_owner(&service).await;
            if owner.is_none() {
                return Err(Report::new(BranchOwnershipError::Unavailable));
            }
        } else {
            self.request_table_confirmation(&service).await?;
        }
        Ok(AnnouncedTable { table })
    }

    /// Takes the partitions of `parametrizer` out of its retired transition on this node, where
    /// `kept` are the partitions the retired schedule still holds.
    ///
    /// The leader retires a transition only once no partition holds a key outside its place, so a
    /// kept owner has nothing left to give or to take. It goes on with its registry, table and
    /// maintenance as an owner that never was in one. A partition only the previous count had
    /// leaves the installed services, and answers the nodes that have yet to retire the transition
    /// until the cluster activates the revision.
    ///
    /// A key can be waiting for the planned move of a partition that may hold it. It asks again once
    /// the owners kept here left the transition, because its own partition then needs no other one.
    ///
    /// Repeating a retirement changes nothing: a kept owner has no transition left to end, and a
    /// dropped partition is no longer installed.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a parametrizer's partition transition retires once per partition epoch"
        )
    )]
    pub(in crate::runtime) async fn retire_partition_owner_transitions(
        &self,
        domain: &DomainName,
        parametrizer: &NodeRef,
        kept: &BTreeSet<Unit>,
    ) {
        let entity = parametrizer.in_domain(domain);
        let mut installed = BTreeMap::new();
        for (key, service) in self.inner.parametrizer_partitions.all().iter() {
            if key.entity == entity {
                installed.insert(key.unit, service.clone());
            }
        }
        let mut left_transition = false;
        for (unit, service) in installed {
            nervix_primitives::task::consume_budget().await;
            if !kept.contains(&unit) {
                self.set_partition_service_aside(&partition_key(&service.subject));
                continue;
            }
            if let Some(owner) = service.owner.lock().await.as_mut()
                && owner.transition.take().is_some()
            {
                // The checkpoints of its registry named the transition.
                owner.renew_registry();
                left_transition = true;
            }
        }
        if left_transition {
            self.announce_partition_services();
        }
    }

    /// Moves an installed partition's service to the ones that only answer nodes still running the
    /// revision before. It is found in one place or the other throughout.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a partition's service is set aside once, by the revision that no longer \
                      schedules it"
        )
    )]
    pub(super) fn set_partition_service_aside(&self, partition: &DomainNodeUnitRef) {
        let Some(service) = self.inner.parametrizer_partitions.get(partition) else {
            return;
        };
        self.inner
            .previous_parametrizer_partitions
            .insert((partition.clone(), service.subject.epoch), service);
        self.withdraw_partition_service(partition);
    }

    /// Whether the partition `claim` asks is owned here and already left the transition of the
    /// claimant's epoch, so that it holds nothing for the claimant. Nodes retire a transition one
    /// after another, and a claimant still in it goes on asking.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a claimant asks a partition that already retired their transition"
        )
    )]
    pub(in crate::runtime) async fn partition_owner_left_transition(
        &self,
        claim: &PartitionClaimSubject,
    ) -> bool {
        let Some(partition) = claim.held_partition() else {
            return false;
        };
        let Ok(service) = self.branch_partition_service(&partition) else {
            return false;
        };
        let owner = service.owner.lock().await;
        owner
            .as_ref()
            .is_some_and(|owner| owner.transition.is_none())
    }

    /// Installs the branch of `key` that another partition released, stores it and tells the
    /// partition's followers, after which its holder may forget it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a moved key is claimed once per repartition epoch"
        )
    )]
    pub(super) async fn admit_released_branch(
        &self,
        service: &ParametrizerPartitionService,
        owner: &mut ParametrizerPartition,
        ordered: &OrderedBranchKey,
        released: ReleasedFromPartition,
        accepted_at: Option<Timestamp>,
    ) -> Result<(), RemoteOperationFailure> {
        let _backup_publication = self.backup_publication(&owner.subject.domain);
        let last_activity = match accepted_at {
            Some(accepted_at) => released.branch.last_activity.max(accepted_at),
            None => released.branch.last_activity,
        };
        let publication = owner.admit_claimed(
            ordered.clone(),
            last_activity,
            released.branch.incarnation,
            released.copies.into_forget_order(service.subject.unit),
        );
        if accepted_at.is_none()
            && let Some(transition) = owner.transition.as_mut()
        {
            transition.claimed_from_catalog(ordered.key());
        }
        for change in &publication.changes {
            let Some(changed_key) = BranchKey::from_remote_key(change.key.clone())
                .ok()
                .flatten()
            else {
                continue;
            };
            match change.kind {
                BranchDecisionKind::Create => self.observe_owned_branch_created(
                    &owner.subject.domain,
                    &owner.subject.parametrizer,
                    &changed_key,
                ),
                BranchDecisionKind::Remove => self.observe_owned_branch_removed(
                    &owner.subject.domain,
                    &owner.subject.parametrizer,
                    &changed_key,
                    Some(BranchEvictionReason::Lru),
                ),
                BranchDecisionKind::Keep
                | BranchDecisionKind::Release
                | BranchDecisionKind::Drain => {}
            }
        }
        self.settle_claim_step(service, owner, Some(&publication))
            .await
    }

    /// Stores what one step of a claim changed in this partition, and tells every running
    /// follower.
    ///
    /// That can fail on the way, or end early together with the request it belongs to, as when an
    /// entry point stops. A follower that has not confirmed the step by then stays behind, and the
    /// next step or the owner's maintenance sends it the complete table.
    ///
    /// Where the store keeps the registry of a later owner, the step is refused: the branch stays
    /// with the partition that holds it, and the other side asks the later owner.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a claimant takes over, releases or forgets one moved branch key"
        )
    )]
    pub(super) async fn settle_claim_step(
        &self,
        service: &ParametrizerPartitionService,
        owner: &mut ParametrizerPartition,
        change: Option<&BranchTablePublication>,
    ) -> Result<(), RemoteOperationFailure> {
        let registry = self.persist_partition_registry(owner).map_err(|error| {
            RemoteOperationFailure::failed(subject_failure(&owner.subject), format!("{error:#}"))
        })?;
        if registry == RegistrySave::Superseded {
            return Err(RemoteOperationFailure::not_ready(subject_failure(
                &owner.subject,
            )));
        }
        service
            .publish_table(owner, change, &self.former_views(service), self)
            .await
    }

    /// Keep a moved key durable at its old owner until the claimant and its replicas have stored
    /// their lifecycle checkpoints. Repeated release and forget requests have the same answer.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a claimant releases or forgets one moved branch key"
        )
    )]
    pub(in crate::runtime) async fn answer_parametrizer_partition_claim(
        &self,
        subject: &PartitionClaimSubject,
        key: Option<BranchKey>,
        step: PartitionClaimStep,
    ) -> Result<PartitionTransitionAnswer, RemoteOperationFailure> {
        let failure_subject = RemoteOperationSubject::Entity {
            domain: subject.domain.clone(),
            entity: subject.entity.clone(),
        };
        let (Some(key), Some(partition)) = (key, subject.held_partition()) else {
            return Err(RemoteOperationFailure::rejected(failure_subject));
        };
        let service = self
            .branch_partition_service(&partition)
            .map_err(|_| RemoteOperationFailure::not_ready(failure_subject.clone()))?;
        let mut installed = match self.partition_owner_readiness(&service).await {
            OwnerReadiness::Decides(owner) => owner,
            OwnerReadiness::Rests => return Err(service.resting_refusal()),
            OwnerReadiness::NotOwner => {
                return Err(RemoteOperationFailure::not_ready(failure_subject));
            }
        };
        let owner = &mut *installed;
        if subject.holder == subject.claimant {
            return Err(RemoteOperationFailure::not_ready(failure_subject));
        }
        let Some(transition) = &owner.transition else {
            // This owner left the transition the claimant is still in, so it holds nothing outside
            // its partition. Refusing would hold back the claimant's record until its node retires
            // the transition too.
            return Ok(match step {
                PartitionClaimStep::Release => {
                    PartitionTransitionAnswer::Claim(PartitionClaimOutcome::NotHeld)
                }
                PartitionClaimStep::Forget => PartitionTransitionAnswer::Forgotten,
            });
        };
        if transition.unit.epoch != subject.epoch || !owner.may_give(&key, subject.claimant) {
            return Err(RemoteOperationFailure::not_ready(failure_subject));
        }
        match step {
            PartitionClaimStep::Release => {
                let _backup_publication = self.backup_publication_after_cuts(&subject.domain).await;
                let (outcome, change) = owner.release(&key, subject.claimant);
                // A released branch is stored even when this release changes nothing, since the one
                // that did may have failed to store it.
                if matches!(outcome, PartitionClaimOutcome::Released { .. })
                    || !service.claim_steps_are_settled(owner, self)
                {
                    self.settle_claim_step(&service, owner, change.as_ref())
                        .await?;
                }
                Ok(PartitionTransitionAnswer::Claim(outcome))
            }
            PartitionClaimStep::Forget => {
                self.forget_moved_key(&service, owner, &key).await?;
                Ok(PartitionTransitionAnswer::Forgotten)
            }
        }
    }
}
