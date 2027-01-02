//! One part of the scheduled parametrizer partition's branch ownership.
//!
//! Layer: data plane.
//!
//! - **Owns.** The partition owner's registry and published branch table.
//! - **Depends on.** Committed placement, persisted branch state and typed interconnect reports.
//! - **Must not know.** Plexus text, message payloads or another partition's registry.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

#[cfg(test)]
use meticulous::ResultExt as _;
use nervix_interconnect::MemberReturns;

use super::{
    owed_forgets::{CatalogedOutcome, FormerPartitionForget, WithheldForgets},
    transition::DueCatalog,
    *,
};
use crate::runtime::{DomainClockLifecycle, partition_claims::ReadCatalog};

/// What woke the maintenance of a partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MaintenanceWake {
    /// An expiry scan or a snapshot is due, or the node's own save moved on.
    Look,
    /// Something happened that the maintenance answers at once.
    Event(MaintenanceEvent),
}

#[cfg(test)]
impl Runtime {
    /// Drives the same completion event as installed maintenance after a test calls one takeover
    /// pass directly. These fixtures install partition services without maintenance tasks.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a test drives each final-forget worker started by its takeover pass"
        )
    )]
    pub(super) async fn finish_queued_partition_forgets_for_test(
        &self,
        service: &Arc<ParametrizerPartitionService>,
        clock: &DomainClockLifecycle,
    ) {
        let mut finished = service.forget_finished.subscribe();
        loop {
            let pending = service.forget_request.lock().is_some();
            if !pending {
                return;
            }
            if !service.has_completed_forget() {
                finished
                    .changed()
                    .await
                    .assured("the test keeps the partition's completion sender");
            }
            self.answer_maintenance_event(service, clock, MaintenanceEvent::ForgetFinished)
                .await;
        }
    }
}

/// What the maintenance of a partition answers as soon as it hears of it, whenever its next tick is
/// due.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MaintenanceEvent {
    /// A node finished the last it had of a draining branch.
    BranchFinished,
    /// Keys are left to take over: this node's capture held them back until now, or another
    /// partition still has one that this partition's owner lost on its way here.
    TakeOver,
    /// The partition's replicas have the saved registry revision a forget needed.
    Forget(u64),
    /// A former partition answered one final forget, or the attempt was withheld or failed.
    ForgetFinished,
    /// Membership lists nodes again that it did not list before. Followers may be among them.
    MembersReturned,
}

/// Resolves once a member returned after `returns` was subscribed or last resolved. A node without
/// an interconnect has no members.
async fn members_returned(returns: &mut Option<MemberReturns>) {
    match returns {
        Some(returns) => returns.returned().await,
        None => std::future::pending::<()>().await,
    }
}

/// One turn of a partition's owner to end the claims of its transition.
struct TakeoverPass<'service> {
    turn: MutexGuard<'service, ()>,
    /// The owner's table. All it names was stored and known to every running follower as the pass
    /// began. No key is taken over beside this turn, so that holds for each of its keys during the
    /// whole pass, and no move copies the owner before the pass ends. A schedule can add a follower
    /// meanwhile, which asks this owner about a key that its own view does not name yet.
    table: BranchTable,
}

impl Runtime {
    /// Start what an installed service does by itself: the maintenance of the partition its owner
    /// decides, or this node's reports to the owner on another node.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "installation or rollback starts the tasks of one partition service once"
        )
    )]
    pub(super) fn start_parametrizer_partition_tasks(
        &self,
        service: &Arc<ParametrizerPartitionService>,
        has_owner: bool,
    ) {
        if has_owner {
            self.start_parametrizer_partition_maintenance(service);
        } else {
            self.start_finished_branch_reports(service);
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "each expiry or limit scan persists one partition removal before its \
                      followers see it"
        )
    )]
    pub(super) async fn publish_partition_removals(
        &self,
        service: &Arc<ParametrizerPartitionService>,
        owner: &mut ParametrizerPartition,
        publication: BranchTablePublication,
        reason: BranchEvictionReason,
    ) -> bool {
        for change in &publication.changes {
            if change.kind == BranchDecisionKind::Remove
                && let Ok(Some(key)) = BranchKey::from_remote_key(change.key.clone())
            {
                self.observe_owned_branch_removed(
                    &owner.subject.domain,
                    &owner.subject.parametrizer,
                    &key,
                    Some(reason),
                );
            }
        }
        if let Err(error) = self.persist_partition_registry(owner) {
            // Nobody was told of the removal, this node's view included. All of them are behind
            // the owner's table now, and get it whole once the registry is stored.
            self.events().report_error(format!(
                "failed to persist parametrizer partition removal: {error:#}"
            ));
            return false;
        }
        let former = self.former_views(service);
        if let Err(error) = nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "each persisted partition removal is sent once to this partition's followers, and one \
             that did not take it gets the complete table later",
            service.publish_table(owner, Some(&publication), &former, self),
        )
        .await
        {
            self.events().report_error(format!(
                "failed to publish parametrizer partition removal: {error}"
            ));
        }
        true
    }

    /// Send the owner's whole table to every follower within reach that missed a decision, began to
    /// follow or ran no graph when it was told last. Returns whether each of them that runs graphs
    /// has the table now.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "each maintenance tick looks for a follower that is behind the owner's table"
        )
    )]
    async fn resynchronize_partition_followers(
        &self,
        service: &Arc<ParametrizerPartitionService>,
        owner: &mut ParametrizerPartition,
    ) -> bool {
        let published = nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "a follower that missed a branch-table revision, was out of reach for it or ran no \
             graph when it was told last gets the complete table on the next maintenance tick",
            service.tell_followers_behind(owner, || self.former_views(service), self),
        )
        .await;
        match published {
            Ok(()) => true,
            Err(error) => {
                if matches!(
                    error,
                    RemoteOperationFailure::Unavailable { .. }
                        | RemoteOperationFailure::NotReady { .. }
                ) {
                    tracing::debug!(
                        domain = owner.subject.domain.as_str(),
                        parametrizer = owner.subject.parametrizer.as_str(),
                        %error,
                        "parametrizer partition follower is not ready for resynchronization \
                         yet; will retry"
                    );
                } else {
                    self.events().report_error(format!(
                        "failed to resynchronize parametrizer partition followers: {error}"
                    ));
                }
                false
            }
        }
    }

    /// Takes over what the partitions of the previous count still hold for this one, in one turn:
    /// has them forget the branches this owner already took over, then claims every key their
    /// catalogs name. An owner outside a transition has nothing to take over.
    ///
    /// While this node's capture holds the domain of `clock`, no pass begins, and one under way
    /// takes over at most the key in hand. The capture can read the registry while the pass waits
    /// for another partition.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "each maintenance tick of a transition takes over what other partitions \
                      still hold for this one"
        )
    )]
    pub(super) async fn claim_moved_keys(
        &self,
        service: &Arc<ParametrizerPartitionService>,
        clock: &DomainClockLifecycle,
    ) {
        #[cfg(feature = "testing")]
        self.inner
            .fault_injection
            .hold_partition_takeover_if_armed(
                &service.subject.domain,
                &partition_key(&service.subject).entity.node,
            )
            .await;
        let Some(TakeoverPass { turn, table }) = self.begin_takeover_pass(service, clock).await
        else {
            return;
        };
        self.retry_claimed_key_forgets(service, &turn, &table).await;
        if clock.is_held_for_capture() {
            return;
        }
        self.reconcile_claim_catalogs(service, &turn, clock).await;
    }

    /// Has the former partitions of the keys this owner took over forget them, where the replicas
    /// of this partition and every node that keeps state of them have the keys by now.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "each time a partition's replicas confirmed keys it took over, or a member \
                      returned, their former partitions are asked to forget them"
        )
    )]
    async fn forget_confirmed_keys(
        &self,
        service: &Arc<ParametrizerPartitionService>,
        clock: &DomainClockLifecycle,
    ) {
        if let Some(TakeoverPass { turn, table }) = self.begin_takeover_pass(service, clock).await {
            self.retry_claimed_key_forgets(service, &turn, &table).await;
        }
    }

    /// Takes the turn of the partition `service` holds to end the claims of its transition. Nothing
    /// outside a transition, while this node's capture holds the domain of `clock`, while the owner
    /// rests for a move, and while a former partition may not rely on what this owner took over yet.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "each maintenance pass of a transition begins with one turn"
        )
    )]
    async fn begin_takeover_pass<'service>(
        &self,
        service: &'service ParametrizerPartitionService,
        clock: &DomainClockLifecycle,
    ) -> Option<TakeoverPass<'service>> {
        if clock.is_held_for_capture() {
            return None;
        }
        let turn = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one turn per maintenance pass of a transition covers the whole pass, so whoever \
             copies or replaces the owner finds it complete",
            service.claims.lock().await,
        );
        match self.partition_owner_readiness(service).await {
            // The old holder keeps a moved key until the new owner has stored it and its complete
            // table is visible to every running follower.
            OwnerReadiness::Decides(owner)
                if owner.transition.is_some() && service.claim_steps_are_settled(&owner, self) =>
            {
                Some(TakeoverPass {
                    turn,
                    table: owner.table.clone(),
                })
            }
            OwnerReadiness::Decides(_) | OwnerReadiness::Rests | OwnerReadiness::NotOwner => None,
        }
    }

    /// Asks the partitions this owner took the branches of `table` over from to forget them, where
    /// they have yet to confirm it and the replicas of this partition have the branch.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "each maintenance pass of a transition retries the forgets a claim left \
                      behind"
        )
    )]
    async fn retry_claimed_key_forgets(
        &self,
        service: &ParametrizerPartitionService,
        _turn: &MutexGuard<'_, ()>,
        table: &BranchTable,
    ) {
        for key in table.branches.keys() {
            nervix_primitives::task::consume_budget().await;
            let Some(entry) = table.branches.get(key) else {
                continue;
            };
            let Some(owed) = &entry.pending_forget else {
                continue;
            };
            self.queue_claimed_partition_forget(service, key, owed, ForgetOrigin::TrackedKey);
        }
    }

    /// Claims every key other partitions hold for this one, as their catalogs name them. While a
    /// key cannot be claimed, each tick reads the catalog that names it again.
    ///
    /// Where the count decides a key's place, the partitions are asked one after another, and one
    /// whose catalog cannot be read keeps no key of the others from being claimed.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "each maintenance tick retries claims from the previous partition"
        )
    )]
    async fn reconcile_claim_catalogs(
        &self,
        service: &Arc<ParametrizerPartitionService>,
        turn: &MutexGuard<'_, ()>,
        clock: &DomainClockLifecycle,
    ) {
        let (transition, due, inherited_pass) = {
            let owner = nervix_primitives::expect_lint!(
                nervix::sync_acquisition,
                "one short owner lock per maintenance tick of a transition reads which catalogs \
                 this owner has to read",
                service.owner.lock().await,
            );
            let Some(owner) = owner.as_ref() else {
                return;
            };
            let Some(transition) = &owner.transition else {
                return;
            };
            if transition.unit.needs_key_lookup() {
                (
                    transition.unit.clone(),
                    Vec::new(),
                    transition.due_inherited_catalog_pass(),
                )
            } else {
                let due = transition.due_catalogs(self, &service.subject.domain);
                (transition.unit.clone(), due, None)
            }
        };
        if let Some(pass) = inherited_pass {
            self.reconcile_inherited_claim_catalogs(service, turn, clock, &transition, pass)
                .await;
            return;
        }
        if due.is_empty() {
            return;
        }
        let mut first_failure = None;
        for catalog in &due {
            nervix_primitives::task::consume_budget().await;
            let settled = self
                .settle_claim_catalog(service, turn, clock, &transition, catalog)
                .await;
            if let Err(error) = settled
                && first_failure.is_none()
            {
                first_failure = Some(error);
            }
        }
        let mut owner = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one short owner lock per catalog pass puts back the branches it settled, and tells a \
             failure from the end of the transition the catalogs belong to",
            service.owner.lock().await,
        );
        let Some(owner) = owner.as_mut() else {
            return;
        };
        // A partition only the previous count had ends with the transition, and nothing is left to
        // read by then.
        if owner.transition.is_none() {
            return;
        }
        // The owner knows now which branches the partitions it asked have yet to forget.
        owner.unpin_settled();
        if let Some(error) = first_failure {
            self.events().report_error(format!(
                "failed to read parametrizer partition claim catalog: {error:#}"
            ));
        }
    }

    /// Claims every inherited key other partitions already gave to this one, as their catalogs name
    /// them. The catalogs are read again on each tick until they name nothing but keys that this
    /// pass took over.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "each maintenance tick retries claims of inherited keys already given to \
                      this partition"
        )
    )]
    async fn reconcile_inherited_claim_catalogs(
        &self,
        service: &Arc<ParametrizerPartitionService>,
        turn: &MutexGuard<'_, ()>,
        clock: &DomainClockLifecycle,
        transition: &UnitPartitionTransition,
        pass: u64,
    ) {
        if clock.is_held_for_capture() {
            return;
        }
        let entity = partition_key(&service.subject).entity.node;
        let catalog = match nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "one repartition catalog read is retried after failure until this owner reconciles \
             all inherited keys",
            self.read_partition_catalog(&service.subject.domain, &entity, transition),
        )
        .await
        {
            Ok(catalog) => catalog,
            Err(error) => {
                let in_transition = nervix_primitives::expect_lint!(
                    nervix::sync_acquisition,
                    "one short owner lock tells a catalog read failure from the end of the \
                     transition the catalog belongs to",
                    service.owner.lock().await,
                )
                .as_ref()
                .is_some_and(|owner| owner.transition.is_some());
                if in_transition {
                    self.events().report_error(format!(
                        "failed to read parametrizer partition claim catalog: {error:#}"
                    ));
                }
                return;
            }
        };
        let mut complete = true;
        for cataloged in catalog.into_keys() {
            nervix_primitives::task::consume_budget().await;
            if clock.is_held_for_capture() {
                return;
            }
            let outcome = nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "one catalog key is claimed from its previous partition, or forgotten there once \
                 this owner has it, during this repartition epoch",
                self.settle_cataloged_key(service, turn, &cataloged),
            )
            .await;
            match outcome {
                Ok(CatalogedOutcome::TakenOver) => {}
                Ok(CatalogedOutcome::HeldBefore) | Err(_) => complete = false,
            }
        }
        let mut owner = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one short owner lock per catalog pass records completion and puts back settled \
             branches",
            service.owner.lock().await,
        );
        let Some(owner) = owner.as_mut() else {
            return;
        };
        if complete && let Some(transition) = owner.transition.as_mut() {
            transition.finish_inherited_catalog_pass(pass);
        }
        owner.unpin_settled();
    }

    /// Claims every key that the catalog `due` names and `service`'s owner has yet to have, and has
    /// the partition of the catalog forget the others. While a capture holds the domain it claims
    /// none, and the catalog is still due after that.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "each maintenance tick retries claims from the previous partition"
        )
    )]
    async fn settle_claim_catalog(
        &self,
        service: &Arc<ParametrizerPartitionService>,
        turn: &MutexGuard<'_, ()>,
        clock: &DomainClockLifecycle,
        transition: &UnitPartitionTransition,
        due: &DueCatalog,
    ) -> error_stack::Result<(), PartitionClaimError> {
        if clock.is_held_for_capture() {
            return Ok(());
        }
        let entity = partition_key(&service.subject).entity.node;
        let mut catalog = ReadCatalog::default();
        nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "one repartition catalog read is retried after failure until this owner reconciles \
             all inherited keys",
            self.read_catalog_of(
                &service.subject.domain,
                &entity,
                transition,
                due.holder,
                &mut catalog,
            ),
        )
        .await?;
        let mut every_key_settled = true;
        for cataloged in catalog.into_keys() {
            nervix_primitives::task::consume_budget().await;
            if clock.is_held_for_capture() {
                return Ok(());
            }
            if due.had_every_key {
                let settled = nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "one catalog key that this owner has, or had, is forgotten from its previous \
                     partition",
                    self.forget_reappeared_cataloged_key(service, turn, &cataloged),
                )
                .await;
                if !settled {
                    every_key_settled = false;
                }
                continue;
            }
            let outcome = nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "one catalog key is claimed from its previous partition, or forgotten there once \
                 this owner has it, during this repartition epoch",
                self.settle_cataloged_key(service, turn, &cataloged),
            )
            .await;
            if outcome.is_err() {
                every_key_settled = false;
            }
        }
        let mut owner = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one short owner lock per catalog read records that this owner went through the keys \
             the catalog named, and whether it has all of them",
            service.owner.lock().await,
        );
        if let Some(owner) = owner.as_mut()
            && let Some(transition) = owner.transition.as_mut()
        {
            transition.went_through_catalog(due, every_key_settled);
        }
        Ok(())
    }

    /// Brings the followers that are back to the table of `service`'s owner. What the owner decided
    /// while a follower was out of reach passed it over, and such a follower may be the next one to
    /// run what the partition divides.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "one round for each time membership lists a node again"
        )
    )]
    pub(super) async fn tell_returned_followers(&self, service: &ParametrizerPartitionService) {
        // The table stays as it is while its followers learn it. An owner that rests tells them as
        // well, because it decides nothing here.
        let Some(mut installed) = self.installed_partition_owner(service).await else {
            return;
        };
        let owner = &mut *installed;
        let _backup_publication = self.backup_publication(&owner.subject.domain);
        if let Err(error) = nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "a follower that was out of reach for a branch-table revision gets the complete table \
             once, as soon as it is back",
            service.tell_followers_behind(owner, || self.former_views(service), self),
        )
        .await
        {
            self.events().report_error(format!(
                "failed to bring a returned follower of a parametrizer partition to its branch \
                 table: {error}"
            ));
        }
    }

    /// Does what `event` asks of the maintenance of the partition `service` holds. Its tick stays
    /// due when it was.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "one answer to each event that wakes a partition's maintenance between ticks"
        )
    )]
    async fn answer_maintenance_event(
        &self,
        service: &Arc<ParametrizerPartitionService>,
        clock: &DomainClockLifecycle,
        event: MaintenanceEvent,
    ) {
        match event {
            MaintenanceEvent::BranchFinished => {
                // Input for the key of a draining branch waits until the branch is removed, so a
                // branch a node just finished is looked at before the next scan, unless the
                // domain's units rest for a rebuild.
                if !clock.units_rest() {
                    self.expire_branches(service, None).await;
                }
            }
            MaintenanceEvent::TakeOver => self.claim_moved_keys(service, clock).await,
            MaintenanceEvent::Forget(since) => {
                let held = self.registry_replicas_holding(&service.subject, since);
                let mut installed = nervix_primitives::expect_lint!(
                    nervix::sync_acquisition,
                    "one replica-confirmation event checks the partition's saved removals",
                    service.owner.lock().await,
                );
                match held {
                    Some(held) if self.is_still_held(&held) => {
                        if let Some(owner) = installed.as_mut()
                            && let Some(transition) = owner.transition.as_mut()
                        {
                            transition.confirmed_forgets(since);
                        }
                    }
                    Some(_) | None => service.await_replicas(since),
                }
                drop(installed);
                self.forget_confirmed_keys(service, clock).await;
            }
            MaintenanceEvent::MembersReturned => {
                self.tell_returned_followers(service).await;
                // A former partition may keep a key until such a node knows where it is.
                self.forget_confirmed_keys(service, clock).await;
            }
            MaintenanceEvent::ForgetFinished => {
                let Some(request) = service.take_completed_forget() else {
                    return;
                };
                match request.task.await {
                    Ok(FormerPartitionForget::Confirmed) => {
                        if request.origin == ForgetOrigin::CatalogedEndedKey {
                            self.claim_moved_keys(service, clock).await;
                            return;
                        }
                        let next = {
                            let installed = nervix_primitives::expect_lint!(
                                nervix::sync_acquisition,
                                "one completed forget reads the partition owner to choose the \
                                 next owed key",
                                service.owner.lock().await,
                            );
                            let Some(owner) = installed.as_ref() else {
                                return;
                            };
                            if let Some(owed) = owner.table.owed_forget(&request.key) {
                                Some((request.key.clone(), owed.clone()))
                            } else {
                                owner.table.next_owed_forget_after(&request.key)
                            }
                        };
                        if let Some((key, owed)) = next {
                            self.queue_claimed_partition_forget(
                                service,
                                &key,
                                &owed,
                                ForgetOrigin::TrackedKey,
                            );
                        } else {
                            self.claim_moved_keys(service, clock).await;
                        }
                    }
                    Ok(FormerPartitionForget::Withheld) => {
                        // A replica or capture can hold back this key without holding back the
                        // others. The next maintenance tick starts at the first key again.
                        let next = {
                            let installed = nervix_primitives::expect_lint!(
                                nervix::sync_acquisition,
                                "one withheld forget reads the partition owner to choose the next \
                                 owed key",
                                service.owner.lock().await,
                            );
                            let Some(owner) = installed.as_ref() else {
                                return;
                            };
                            owner.table.next_owed_forget_after(&request.key)
                        };
                        if let Some((key, owed)) = next {
                            self.queue_claimed_partition_forget(
                                service,
                                &key,
                                &owed,
                                ForgetOrigin::TrackedKey,
                            );
                        }
                    }
                    Err(error) => {
                        tracing::debug!(
                            ?error,
                            "partition forget worker ended before confirmation"
                        );
                    }
                }
            }
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "installation starts one maintenance task for the owner"
        )
    )]
    pub(super) fn start_parametrizer_partition_maintenance(
        &self,
        service: &Arc<ParametrizerPartitionService>,
    ) {
        let runtime = self.clone();
        let domain = service.subject.domain.clone();
        let subject = service.subject.clone();
        let generation = service.generation;
        let scan_interval = self.inner.branch_expiration_scan_interval;
        let snapshot_interval = self.state_snapshot_interval();
        let maintenance_interval = scan_interval.min(snapshot_interval);
        // The notices to the nodes whose sessions read the partition's branches end with this task,
        // as its offers do.
        let notices = self.start_reader_notices(service);
        let clock = match self.bind_domain_clock(&domain) {
            Ok(clock) => clock,
            Err(error) => {
                self.events().report_error(format!(
                    "failed to bind parametrizer partition clock in domain '{}': {error:#}",
                    domain.as_str(),
                ));
                // No branch expires without a clock, but the limit goes on evicting.
                *service.maintenance.lock() = Some(notices);
                return;
            }
        };
        let lifecycle = clock.lifecycle();
        let mut capture_ends = lifecycle.subscribe_capture_ends();
        let mut member_returns = self
            .inner
            .remote_dispatcher
            .load_full()
            .map(|dispatcher| dispatcher.subscribe_member_returns());
        // The offers of the registry as branches are created end with this task, so whatever stops
        // or replaces the maintenance ends them too.
        let offers = self.start_partition_lifecycle_offers(service);
        let finished = service.finished.clone();
        let mut withheld = WithheldForgets::of(self, service);
        let mut takeovers = service.takeovers.subscribe();
        let mut forget_finished = service.forget_finished.subscribe();
        // A worker publishes its identity just before it returns. A maintenance restart can
        // subscribe in that gap, after the notification but before the task is finished.
        let resume_forget = service.has_completed_forget();
        #[cfg_attr(
            nervix_lint,
            nervix::context(
                recurring,
                reason = "one partition maintenance tick at the shorter declared expiry scan or \
                          snapshot cadence, and one look at the draining branches a node finished"
            )
        )]
        let task = nervix_primitives::task::spawn(async move {
            let _offers = offers;
            let _notices = notices;
            let mut resume_forget = resume_forget;
            let mut node_save = runtime.inner.node_save.subscribe();
            let mut next_expiration_scan = Instant::now() + scan_interval;
            let mut next_snapshot = Instant::now() + snapshot_interval;
            let mut next_tick = None::<Instant>;
            loop {
                nervix_primitives::task::consume_budget().await;
                if node_save.borrow().is_saving() {
                    break;
                }
                nervix_primitives::task::consume_budget().await;
                // A tick is due one interval after the last one ended. Any other wake leaves it due
                // when it was.
                let due = *next_tick.get_or_insert_with(|| Instant::now() + maintenance_interval);
                let wake = if resume_forget {
                    resume_forget = false;
                    MaintenanceWake::Event(MaintenanceEvent::ForgetFinished)
                } else {
                    nervix_primitives::select! {
                    () = nervix_primitives::declare_timer!(
                        cadence,
                        "Wake for the partition's branch expiry scan or state snapshot",
                        nervix_primitives::time::sleep_until(due)
                    ) => {
                        next_tick = None;
                        MaintenanceWake::Look
                    },
                    _ = node_save.changed() => MaintenanceWake::Look,
                    () = finished.notified() => {
                        MaintenanceWake::Event(MaintenanceEvent::BranchFinished)
                    },
                    _ = capture_ends.changed() => {
                        MaintenanceWake::Event(MaintenanceEvent::TakeOver)
                    },
                    _ = takeovers.changed() => MaintenanceWake::Event(MaintenanceEvent::TakeOver),
                    _ = forget_finished.changed() => {
                        MaintenanceWake::Event(MaintenanceEvent::ForgetFinished)
                    },
                    since = withheld.released() => {
                        MaintenanceWake::Event(MaintenanceEvent::Forget(since))
                    },
                    () = members_returned(&mut member_returns) => {
                        MaintenanceWake::Event(MaintenanceEvent::MembersReturned)
                    },
                    }
                };
                if node_save.borrow().is_saving() {
                    break;
                }
                let Ok(service) = runtime.branch_partition_service(&subject) else {
                    break;
                };
                if service.generation != generation {
                    break;
                }
                if let MaintenanceWake::Event(event) = wake {
                    runtime
                        .answer_maintenance_event(&service, &lifecycle, event)
                        .await;
                    continue;
                }
                let scan_due = Instant::now() >= next_expiration_scan;
                let now = if scan_due {
                    match clock.snapshot() {
                        Ok(snapshot) => Some(snapshot.now()),
                        Err(_) => break,
                    }
                } else {
                    None
                };
                {
                    let mut installed = match runtime.partition_owner_readiness(&service).await {
                        OwnerReadiness::Decides(owner) => owner,
                        // Nothing is decided while a move holds a copy of the registry, and nobody
                        // asks a replaced owner. The next tick finds out where this one stands.
                        OwnerReadiness::Rests | OwnerReadiness::NotOwner => continue,
                    };
                    let owner = &mut *installed;
                    let _backup_publication = runtime.backup_publication(&owner.subject.domain);
                    runtime
                        .resynchronize_partition_followers(&service, owner)
                        .await;
                }
                // A branch whose unit rests can hold a result that fell due, for whoever goes on
                // from its state. So none is removed until the units run on, and a scan that is due
                // waits until then.
                let removes_branches = !lifecycle.units_rest();
                if removes_branches {
                    runtime.expire_branches(&service, now).await;
                }
                let mut installed = match runtime.partition_owner_readiness(&service).await {
                    OwnerReadiness::Decides(owner) => owner,
                    OwnerReadiness::Rests | OwnerReadiness::NotOwner => continue,
                };
                let owner = &mut *installed;
                let backup_publication = runtime.backup_publication(&owner.subject.domain);
                if removes_branches
                    && let Some(publication) = owner.trim_to_limit(None)
                    && !runtime
                        .publish_partition_removals(
                            &service,
                            owner,
                            publication,
                            BranchEvictionReason::Lru,
                        )
                        .await
                {
                    continue;
                }
                if scan_due && removes_branches {
                    next_expiration_scan = Instant::now() + scan_interval;
                }
                if owner.transition.is_some()
                    && let Err(error) = runtime.persist_partition_registry(owner)
                {
                    runtime.events().report_error(format!(
                        "failed to persist parametrizer partition before handoff: {error:#}"
                    ));
                    continue;
                }
                if !runtime
                    .resynchronize_partition_followers(&service, owner)
                    .await
                {
                    // This owner takes no key over while a follower within reach lacks its table.
                    continue;
                }
                if Instant::now() >= next_snapshot {
                    if let Err(error) = runtime.persist_partition_registry(owner) {
                        runtime.events().report_error(format!(
                            "failed to persist parametrizer partition activity: {error:#}"
                        ));
                    }
                    next_snapshot = Instant::now() + snapshot_interval;
                }
                let in_transition = owner.transition.is_some();
                drop(backup_publication);
                drop(installed);
                if in_transition {
                    runtime.claim_moved_keys(&service, &lifecycle).await;
                }
            }
        });
        *service.maintenance.lock() = Some(AbortOnDropHandle::new(task));
    }
}
