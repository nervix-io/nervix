//! The copies of branches that a partition took over and still has to have forgotten.
//!
//! Layer: data plane.
//!
//! - **Owns.** Which partitions still have a copy of a branch an owner took over, in the order they
//!   are asked to forget it; that none of them is asked while a replica of the owner's partition
//!   lacks the branch or this node's capture holds the domain; how an owner that does not know any
//!   more what it owes learns it from a catalog; and when the partition's maintenance goes on with
//!   what the replicas held back.
//! - **Depends on.** The partition's registry and table, the store-then-offer path of the registry,
//!   what the partition's replicas confirmed and the forget request of a claimant.
//! - **Must not know.** How a key is located or released, how a registry reaches a replica, or
//!   Plexus text.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;
use crate::runtime::{
    partition_claims::{CatalogedKey, ForgetAwaitedBy, ForgetPage},
    state_replication::{TakenOver, WhileMissing},
};

/// The copies of one branch that its partition took over and still has to have forgotten.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct OwedForget {
    /// The partitions that have a copy, in the order they are asked. The one the branch was taken
    /// over from comes last: its copy is the newest.
    pub(super) holders: Vec<Unit>,
    /// The first revision of this partition's registry that names the branch.
    pub(super) since: u64,
}

/// What became of the copies of a branch that its partition owes the forget of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FormerPartitionForget {
    /// Every partition that had a copy forgot the branch.
    Confirmed,
    /// Whoever still has a copy keeps it for now and was not asked: a replica of this partition
    /// lacks the branch, or this node's capture holds the domain.
    Withheld,
}

/// Where the pending forget is remembered after its worker ends.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ForgetOrigin {
    /// The claimant's branch table keeps the request until confirmation.
    TrackedKey,
    /// Only the former holder's catalog still names this ended key.
    CatalogedEndedKey,
}

/// The one final forget this partition has in flight. The worker holds no service reference while
/// it waits for a former holder, so retiring the service can abort it.
pub(super) struct ForgetRequest {
    pub(super) identity: Arc<()>,
    pub(super) key: BranchKey,
    pub(super) origin: ForgetOrigin,
    pub(super) task: AbortOnDropHandle<FormerPartitionForget>,
}

impl ForgetRequest {
    /// A worker can publish its signal just before it returns, or end before maintenance sees the
    /// signal. Either case lets maintenance take its one pending result.
    fn completion_ready(&self, announced: Option<&Arc<()>>) -> bool {
        let signaled = match announced {
            Some(identity) => Arc::ptr_eq(&self.identity, identity),
            None => false,
        };
        signaled || self.task.is_finished()
    }
}

/// What an owner does about a key that the catalog of another partition names for it.
enum CatalogedStep {
    /// The owner lacks the key, so it takes the key over.
    TakeOver,
    /// The owner has the key, so the other partition is to forget it.
    Forget(Arc<OwedForget>),
    /// The owner still has a copy of the key that it gave to yet another partition. That one has it
    /// forgotten, and only then does the owner lack the key.
    AwaitForget,
}

/// What came of a key that the catalog of another partition named.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CatalogedOutcome {
    /// This partition took the key over, and knows every copy it has to have forgotten.
    TakenOver,
    /// This partition had the key before. A further partition may have a copy of it as well, which
    /// only another read of the catalogs shows.
    HeldBefore,
}

impl ParametrizerPartition {
    /// What to do about `cataloged`, a key that another partition holds for this one. Remembers that
    /// the other partition has to forget a key this owner has, in case the owner did not know.
    ///
    /// The owner can be waiting for that partition's answer about the key already. The partition may
    /// have got its next owner since the request, with an older copy that names the key again, and
    /// the last one's answer says nothing about that copy. So the owner owes a new forget each time.
    ///
    /// An owner that restarted knows which branches it has, and not where they came from. Nor did
    /// its replicas confirm anything to it. So it stores the registry it restored once more, as a
    /// new revision that they can confirm.
    fn step_for(&mut self, cataloged: &CatalogedKey) -> CatalogedStep {
        let CatalogedKey { key, holder } = cataloged;
        if !self.registry.contains_key(key) {
            return CatalogedStep::TakeOver;
        }
        if self.table.is_released(key) {
            return CatalogedStep::AwaitForget;
        }
        let owed = match self.table.owed_forget(key) {
            Some(owed) => {
                let mut holders = owed.holders.clone();
                if !holders.contains(holder) {
                    holders.insert(0, *holder);
                }
                OwedForget {
                    holders,
                    since: owed.since,
                }
            }
            None => {
                if self.last_save.is_none() && self.registry.version() <= self.last_persisted_lsm {
                    self.renew_registry();
                }
                OwedForget {
                    holders: vec![*holder],
                    since: self.registry.version(),
                }
            }
        };
        let owed = Arc::new(owed);
        self.table.owe_forget(key, Some(owed.clone()));
        CatalogedStep::Forget(owed)
    }

    /// Notes that the partition `claimant` asks for the branch of `key`. Whoever asks for a branch
    /// has no copy of it, so this owner no longer has to have an older one forgotten there. What
    /// the claimant gets now is the newest copy, which must stay.
    pub(super) fn owes_no_forget_to(&mut self, claimant: Unit, key: &BranchKey) {
        let Some(owed) = self.table.owed_forget(key) else {
            return;
        };
        let mut holders = owed.holders.clone();
        holders.retain(|holder| *holder != claimant);
        if holders.len() == owed.holders.len() {
            return;
        }
        let since = owed.since;
        let still_owed = if holders.is_empty() {
            None
        } else {
            Some(Arc::new(OwedForget { holders, since }))
        };
        self.table.owe_forget(key, still_owed);
    }
}

impl ParametrizerPartitionService {
    /// Has the partition's maintenance go on with the forgets it owes once every replica of the
    /// partition confirmed revision `since` of the registry.
    pub(super) fn await_replicas(&self, since: u64) {
        self.withheld
            .send_modify(|awaited| *awaited = since.max(*awaited));
    }

    /// A replacement maintenance task consumes a worker that finished while none was listening.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a replacement maintenance task checks its one pending forget worker once at \
                      startup"
        )
    )]
    pub(super) fn has_completed_forget(&self) -> bool {
        let completed = self.forget_finished.borrow().clone();
        let pending = self.forget_request.lock();
        let Some(request) = pending.as_ref() else {
            return false;
        };
        request.completion_ready(completed.as_ref())
    }

    /// Takes only a finished worker. Its watch identity signals ordinary completion; a task that
    /// ended before publishing the signal can also be taken and reported by maintenance.
    pub(super) fn take_completed_forget(&self) -> Option<ForgetRequest> {
        let completed = self.forget_finished.borrow().clone();
        let mut pending = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one maintenance wake takes the partition's completed forget worker",
            self.forget_request.lock(),
        );
        let request = pending.as_ref()?;
        if request.completion_ready(completed.as_ref()) {
            pending.take()
        } else {
            None
        }
    }
}

impl Runtime {
    /// Has the partitions `owed` names forget `key`, which this partition took over, one after
    /// another, and then withdraws the owner's mark that they still have to.
    ///
    /// Until each replica of this partition has stored a registry that names the key, a copy in
    /// another partition can be the only one on another server. And while this node's capture holds
    /// the domain, the other partition keeps its copy for its own capture. It is not asked then,
    /// and the owner keeps its mark, so its maintenance asks as soon as nothing speaks against it.
    /// The worker waits outside the partition's claim turn. It looks up the service afresh around
    /// every remote request, so the service can be retired while a former holder waits for replicas.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "repartition forgets a moved key after its new owner and that owner's \
                      replicas persisted it"
        )
    )]
    pub(super) async fn forget_claimed_partition_key(
        &self,
        subject: &BranchPartitionSubject,
        generation: u64,
        key: &BranchKey,
        owed: &Arc<OwedForget>,
    ) -> error_stack::Result<FormerPartitionForget, PartitionClaimError> {
        for holder in owed.holders.iter().copied() {
            nervix_primitives::task::consume_budget().await;
            let Ok(service) = self.branch_partition_service(subject) else {
                return Ok(FormerPartitionForget::Withheld);
            };
            if service.generation != generation {
                return Ok(FormerPartitionForget::Withheld);
            }
            if self.is_domain_held_for_capture(&subject.domain) {
                return Ok(FormerPartitionForget::Withheld);
            }
            // The schedule can give the partition another replica while a holder answers, so each
            // holder is asked on a look of its own.
            if self
                .registry_replicas_holding(subject, owed.since)
                .is_none()
            {
                service.await_replicas(owed.since);
                return Ok(FormerPartitionForget::Withheld);
            }
            let may_forget = match service.owner.lock().await.as_ref() {
                Some(owner) => service.former_partition_may_forget(owner, holder, self),
                None => false,
            };
            if !may_forget {
                return Ok(FormerPartitionForget::Withheld);
            }
            let claim = service.claim_from(holder);
            let page = ForgetPage::of(key, holder);
            drop(service);
            self.request_partition_forget(&claim, &page, ForgetAwaitedBy::Transition)
                .await?;
        }
        let Ok(service) = self.branch_partition_service(subject) else {
            return Ok(FormerPartitionForget::Withheld);
        };
        if service.generation != generation {
            return Ok(FormerPartitionForget::Withheld);
        }
        let mut installed = service.owner.lock().await;
        let Some(owner) = installed.as_mut() else {
            return Ok(FormerPartitionForget::Withheld);
        };
        owner.confirm_forgotten(key, owed);
        Ok(FormerPartitionForget::Confirmed)
    }

    /// Starts at most one final forget per partition. A completed worker wakes maintenance to take
    /// its result before another is started; a withheld or failed attempt retries on the next
    /// relevant wake or maintenance tick.
    pub(super) fn queue_claimed_partition_forget(
        &self,
        service: &ParametrizerPartitionService,
        key: &BranchKey,
        owed: &Arc<OwedForget>,
        origin: ForgetOrigin,
    ) {
        let mut request = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one partition maintenance pass starts at most one forget worker",
            service.forget_request.lock(),
        );
        if request.is_some() {
            return;
        }
        let runtime = self.clone();
        let subject = service.subject.clone();
        let generation = service.generation;
        let key = key.clone();
        let request_key = key.clone();
        let owed = owed.clone();
        let identity = Arc::new(());
        let finished = service.forget_finished.clone();
        let worker_identity = identity.clone();
        let task = nervix_primitives::task::spawn(async move {
            let result = nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "one worker forgets one moved key after the claimant and its replicas save it",
                runtime.forget_claimed_partition_key(&subject, generation, &key, &owed),
            )
            .await;
            let outcome = match result {
                Ok(outcome) => outcome,
                Err(error) => {
                    Err::<(), _>(error).reported("have a claimed key's former partition forget it");
                    FormerPartitionForget::Withheld
                }
            };
            finished.send_replace(Some(worker_identity));
            outcome
        });
        *request = Some(ForgetRequest {
            identity,
            key: request_key,
            origin,
            task: AbortOnDropHandle::new(task),
        });
    }

    /// Settles what the catalog of another partition says about one key: claims the key, or has the
    /// other partition forget it where this one has it already.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a moved key is claimed once per repartition epoch"
        )
    )]
    pub(super) async fn settle_cataloged_key(
        &self,
        service: &ParametrizerPartitionService,
        turn: &MutexGuard<'_, ()>,
        cataloged: &CatalogedKey,
    ) -> Result<CatalogedOutcome, RemoteOperationFailure> {
        let key = &cataloged.key;
        let step = {
            let mut guard = service.owner.lock().await;
            let owner = guard.as_mut().ok_or_else(|| {
                RemoteOperationFailure::not_ready(subject_failure(&service.subject))
            })?;
            let step = owner.step_for(cataloged);
            if let CatalogedStep::Forget(_) = &step {
                let _backup_publication = self.backup_publication(&service.subject.domain);
                self.settle_claim_step(service, owner, None).await?;
            }
            step
        };
        let (owed, outcome) = match step {
            CatalogedStep::AwaitForget => return Ok(CatalogedOutcome::HeldBefore),
            CatalogedStep::Forget(owed) => (Some(owed), CatalogedOutcome::HeldBefore),
            CatalogedStep::TakeOver => {
                let Some(ordered) = service.ordered(key.clone()) else {
                    // The other partition still runs the schedule of another key schema, and
                    // lists only keys of this one once it does not.
                    return Err(RemoteOperationFailure::not_ready(subject_failure(
                        &service.subject,
                    )));
                };
                let owed = self
                    .claim_partition_key(service, turn, &ordered, None)
                    .await?;
                (owed, CatalogedOutcome::TakenOver)
            }
        };
        if let Some(owed) = owed {
            // The owner keeps its mark until every copy is gone, so the maintenance asks again.
            self.queue_claimed_partition_forget(service, key, &owed, ForgetOrigin::TrackedKey);
        }
        Ok(outcome)
    }

    /// Has the former partition forget `cataloged`, which reappeared in its catalog after this
    /// partition already had every key from it. A branch that still lives here keeps its mark so
    /// maintenance retries if withheld; one that ended since is forgotten without beginning again,
    /// and keeps the catalog due until confirmed.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a key that reappeared in a restarted former partition's catalog is \
                      forgotten there without being taken over again"
        )
    )]
    pub(super) async fn forget_reappeared_cataloged_key(
        &self,
        service: &ParametrizerPartitionService,
        _turn: &MutexGuard<'_, ()>,
        cataloged: &CatalogedKey,
    ) -> bool {
        let key = &cataloged.key;
        let (held_here, owed) = {
            let mut guard = service.owner.lock().await;
            let Some(owner) = guard.as_mut() else {
                return false;
            };
            match owner.step_for(cataloged) {
                CatalogedStep::AwaitForget => return false,
                CatalogedStep::Forget(owed) => {
                    let _backup_publication = self.backup_publication(&service.subject.domain);
                    if self.settle_claim_step(service, owner, None).await.is_err() {
                        return false;
                    }
                    (true, owed)
                }
                CatalogedStep::TakeOver => {
                    if owner.last_save.is_none()
                        && owner.registry.version() <= owner.last_persisted_lsm
                    {
                        owner.renew_registry();
                    }
                    let _backup_publication = self.backup_publication(&service.subject.domain);
                    if self.settle_claim_step(service, owner, None).await.is_err() {
                        return false;
                    }
                    let owed = Arc::new(OwedForget {
                        holders: vec![cataloged.holder],
                        since: owner.registry.version(),
                    });
                    (false, owed)
                }
            }
        };
        let origin = if held_here {
            ForgetOrigin::TrackedKey
        } else {
            ForgetOrigin::CatalogedEndedKey
        };
        self.queue_claimed_partition_forget(service, key, &owed, origin);
        // The owner's own mark has the request repeated for a branch that it has. For one that
        // ended, only the catalog tells the next pass to.
        held_here
    }

    /// Which assigned replicas of partition `subject` confirmed revision `since` of its registry.
    /// A partition without replicas has none left to wait for.
    pub(super) fn registry_replicas_holding(
        &self,
        subject: &BranchPartitionSubject,
        since: u64,
    ) -> Option<crate::runtime::state_replication::HeldBy> {
        // Nobody knows the partition's replicas while the identity of its registry is unpublished.
        let registry = self.partition_registry_placement(subject).ok()?;
        self.replicas_holding(&TakenOver::within(registry, since))
    }
}

/// When a partition's maintenance goes on with the forgets that its replicas held back.
pub(super) struct WithheldForgets {
    runtime: Runtime,
    subject: BranchPartitionSubject,
    /// The newest registry revision that a withheld forget needs.
    asked: watch::Receiver<u64>,
    /// The revision the replicas are waited for, as long as they are.
    awaited: Option<u64>,
    /// The wait has no end of its own: it ends with the maintenance task that polls it.
    unended: CancellationToken,
}

impl WithheldForgets {
    /// The withheld forgets of the partition that `service` holds.
    pub(super) fn of(runtime: &Runtime, service: &ParametrizerPartitionService) -> Self {
        Self {
            runtime: runtime.clone(),
            subject: service.subject.clone(),
            asked: service.withheld.subscribe(),
            awaited: None,
            unended: CancellationToken::new(),
        }
    }

    /// Waits until every replica of the partition confirmed the registry that a forget was withheld
    /// for. A wait that was cut off goes on with the next call.
    ///
    /// One wait serves every key the registry named by then. A forget withheld since needs a later
    /// revision, which the next wait is for. So keys that keep being taken over never hold back
    /// the forget of an earlier one.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "each wake of a partition's maintenance goes on with one wait for the \
                      partition's replicas"
        )
    )]
    pub(super) async fn released(&mut self) -> u64 {
        loop {
            nervix_primitives::task::consume_budget().await;
            let since = match self.awaited {
                Some(since) => since,
                None => {
                    if self.asked.changed().await.is_err() {
                        // The partition's service is gone, and nobody withholds anything for it.
                        std::future::pending::<()>().await;
                    }
                    *self.awaited.insert(*self.asked.borrow_and_update())
                }
            };
            let Ok(registry) = self.runtime.partition_registry_placement(&self.subject) else {
                // The next maintenance tick looks at the owed forgets again.
                self.awaited = None;
                continue;
            };
            let taken = TakenOver::within(registry, since);
            let confirmed = self
                .runtime
                .until_replicas_hold(&taken, WhileMissing::Wait, &self.unended)
                .await;
            let Some(confirmed) = confirmed else {
                // The runtime publishes no schedule any more.
                return std::future::pending::<u64>().await;
            };
            if !self.runtime.is_still_held(&confirmed) {
                continue;
            }
            self.awaited = None;
            return since;
        }
    }
}

#[cfg(test)]
#[path = "owed_forgets_tests.rs"]
mod tests;
