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

use nervix_interconnect::MemberReturns;

use super::{
    owed_forgets::{CatalogedOutcome, WithheldForgets},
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

/// What the maintenance of a partition answers as soon as it hears of it, whenever its next tick is
/// due.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MaintenanceEvent {
    /// Keys are left to take over: this node's capture held them back until now, or another
    /// partition still has one that this partition's owner lost on its way here.
    TakeOver,
    /// The partition's replicas have the saved registry revision a forget needed.
    Forget(u64),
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
        if let Err(error) = nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "each persisted partition removal is sent once to this partition's followers, and one \
             that did not take it gets the complete table later",
            service.publish_table(owner, Some(&publication), self),
        )
        .await
        {
            self.events().report_error(format!(
                "failed to publish parametrizer partition removal: {error}"
            ));
        }
        true
    }

    /// Takes over what the partitions of the previous count still hold for this one, in one turn:
    /// has them forget the branches this owner already took over, then claims every key their
    /// catalogs name. An owner outside a transition has nothing to take over.
    ///
    /// While this node's capture holds the domain of `clock`, no pass begins, and one under way
    /// ends with the key in hand: the capture waits for the turn, and the domain's pause for the
    /// capture.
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
        turn: &MutexGuard<'_, ()>,
        table: &BranchTable,
    ) {
        for (key, entry) in table.branches.iter() {
            nervix_primitives::task::consume_budget().await;
            let Some(owed) = &entry.pending_forget else {
                continue;
            };
            let forgotten = nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "a moved key is forgotten only after its claimant and the claimant's replicas \
                 have the branch lifetime; a failed attempt retries on the next maintenance tick",
                self.forget_claimed_partition_key(service, turn, key, owed),
            )
            .await;
            forgotten.reported("have a claimed key's former partition forget it again");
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
        let (transition, due, inherited_due) = {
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
                    !transition.catalog_done,
                )
            } else {
                let due = transition.due_catalogs(self, &service.subject.domain);
                (transition.unit.clone(), due, false)
            }
        };
        if inherited_due {
            self.reconcile_inherited_claim_catalogs(service, turn, clock, &transition)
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
            transition.catalog_done = true;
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
    async fn tell_returned_followers(&self, service: &ParametrizerPartitionService) {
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
            service.tell_followers_behind(owner, self),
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
        }
    }

    /// Computes any TTL expiry publication due for `owner` at `now`, deferring expiry while
    /// cluster activation is pending and for one full TTL grace window after activation.
    fn expire_owner_if_due(
        owner: &mut ParametrizerPartition,
        now: Option<Timestamp>,
    ) -> Option<BranchTablePublication> {
        if owner.awaiting_activation {
            return None;
        }
        let now = now?;
        if let Some(floor) = owner.activation_floor {
            if now
                .duration_since(floor)
                .is_none_or(|elapsed| elapsed < owner.ttl)
            {
                return None;
            }
            owner.activation_floor = None;
        }
        owner.expire(now)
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
        let clock = match self.bind_domain_clock(&domain) {
            Ok(clock) => clock,
            Err(error) => {
                self.events().report_error(format!(
                    "failed to bind parametrizer partition clock in domain '{}': {error:#}",
                    domain.as_str(),
                ));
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
        let mut withheld = WithheldForgets::of(self, service);
        let mut takeovers = service.takeovers.subscribe();
        #[cfg_attr(
            nervix_lint,
            nervix::context(
                recurring,
                reason = "one partition maintenance tick at the shorter declared expiry scan or \
                          snapshot cadence"
            )
        )]
        let task = nervix_primitives::task::spawn(async move {
            let _offers = offers;
            let mut node_save = runtime.inner.node_save.subscribe();
            let mut next_expiration_scan = Instant::now() + scan_interval;
            let mut next_snapshot = Instant::now() + snapshot_interval;
            let mut next_tick = None::<Instant>;
            loop {
                nervix_primitives::task::consume_budget().await;
                if node_save.borrow().is_saving() {
                    break;
                }
                // A tick is due one interval after the last one ended. Any other wake leaves it due
                // when it was.
                let due = *next_tick.get_or_insert_with(|| Instant::now() + maintenance_interval);
                let wake = nervix_primitives::select! {
                    () = nervix_primitives::declare_timer!(
                        cadence,
                        "Wake for the partition's branch expiry scan or state snapshot",
                        nervix_primitives::time::sleep_until(due)
                    ) => {
                        next_tick = None;
                        MaintenanceWake::Look
                    },
                    _ = node_save.changed() => MaintenanceWake::Look,
                    _ = capture_ends.changed() => {
                        MaintenanceWake::Event(MaintenanceEvent::TakeOver)
                    },
                    _ = takeovers.changed() => MaintenanceWake::Event(MaintenanceEvent::TakeOver),
                    since = withheld.released() => {
                        MaintenanceWake::Event(MaintenanceEvent::Forget(since))
                    },
                    () = members_returned(&mut member_returns) => {
                        MaintenanceWake::Event(MaintenanceEvent::MembersReturned)
                    },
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
                let snapshot = if scan_due {
                    match clock.snapshot() {
                        Ok(snapshot) => Some(snapshot),
                        Err(_) => break,
                    }
                } else {
                    None
                };
                let mut installed = match runtime.partition_owner_readiness(&service).await {
                    OwnerReadiness::Decides(owner) => owner,
                    OwnerReadiness::Rests => {
                        // Activity waits with everything else while the owner rests. It is reported
                        // as soon as the move ends, so no branch may expire before that is recorded.
                        next_expiration_scan = Instant::now() + scan_interval;
                        continue;
                    }
                    // The next tick finds out whether this maintenance is still wanted.
                    OwnerReadiness::NotOwner => continue,
                };
                let owner = &mut *installed;
                let backup_publication = runtime.backup_publication(&owner.subject.domain);
                // A branch whose unit rests can hold a result that fell due, for whoever goes on
                // from its state. So none is removed until the units run on, and a scan that is due
                // waits until then.
                let removes_branches = !lifecycle.units_rest();
                let now = snapshot.map(|snapshot| snapshot.now());
                if removes_branches
                    && let Some(publication) = Self::expire_owner_if_due(owner, now)
                    && !runtime
                        .publish_partition_removals(
                            &service,
                            owner,
                            publication,
                            BranchEvictionReason::Ttl,
                        )
                        .await
                {
                    continue;
                }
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
                if let Err(error) = runtime.persist_partition_registry(owner) {
                    runtime.events().report_error(format!(
                        "failed to persist parametrizer partition before handoff: {error:#}"
                    ));
                    continue;
                }
                if let Err(error) = nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "a follower that missed a branch-table revision, or ran no graph when it was \
                     told last, gets the complete table on the next maintenance tick",
                    service.tell_followers_behind(owner, &runtime),
                )
                .await
                {
                    runtime.events().report_error(format!(
                        "failed to resynchronize parametrizer partition followers: {error}"
                    ));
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
