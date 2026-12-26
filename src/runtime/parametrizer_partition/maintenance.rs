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

use super::{transition::DueCatalog, *};
use crate::runtime::{DomainClockLifecycle, partition_claims::ReadCatalog};

/// What woke the maintenance of a partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MaintenanceWake {
    /// An expiry scan or a snapshot is due, or the node's own save moved on.
    Look,
    /// A capture of this node's state ended.
    CaptureEnded,
    /// Membership lists nodes again that it did not list before. Followers may be among them.
    MembersReturned,
}

/// An owner's turn to take branches over from the partitions of the previous count. Whoever copies
/// or replaces the owner waits until it ends.
struct TakeoverTurn<'service> {
    turn: MutexGuard<'service, ()>,
    /// The owner's table as the turn began.
    table: BranchTable,
}

/// Resolves once a member returned after `returns` was subscribed or last resolved. A node without
/// an interconnect has no members.
async fn members_returned(returns: &mut Option<MemberReturns>) {
    match returns {
        Some(returns) => returns.returned().await,
        None => std::future::pending::<()>().await,
    }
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
        let Some(TakeoverTurn { turn, table }) = self.begin_takeover(service, clock).await else {
            return;
        };
        self.retry_claimed_key_forgets(service, &turn, &table).await;
        if clock.is_held_for_capture() {
            return;
        }
        self.reconcile_claim_catalogs(service, &turn, clock).await;
    }

    /// Has the partitions of the previous count forget the branches this owner already took over, as
    /// [`Self::claim_moved_keys`] does first. It takes over none.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "each return of a node during a transition ends the wait of the branches \
                      that were not forgotten for its sake"
        )
    )]
    async fn forget_moved_keys(
        &self,
        service: &Arc<ParametrizerPartitionService>,
        clock: &DomainClockLifecycle,
    ) {
        if let Some(TakeoverTurn { turn, table }) = self.begin_takeover(service, clock).await {
            self.retry_claimed_key_forgets(service, &turn, &table).await;
        }
    }

    /// The turn of the partition's owner to take branches over, if it is in a transition and ready
    /// for that, and no capture of this node holds the domain of `clock`.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "each pass over the keys that other partitions still hold for this one \
                      begins with the turn"
        )
    )]
    async fn begin_takeover<'service>(
        &self,
        service: &'service Arc<ParametrizerPartitionService>,
        clock: &DomainClockLifecycle,
    ) -> Option<TakeoverTurn<'service>> {
        #[cfg(feature = "testing")]
        self.inner
            .fault_injection
            .hold_partition_takeover_if_armed(
                &service.subject.domain,
                &partition_key(&service.subject).entity.node,
            )
            .await;
        if clock.is_held_for_capture() {
            return None;
        }
        let turn = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one turn per maintenance tick of a transition covers the whole pass, so whoever \
             copies or replaces the owner finds it complete",
            service.claims.lock().await,
        );
        match self.partition_owner_readiness(service).await {
            // No key is taken over before the ones this owner has are stored and every follower
            // within reach has its table. No key is taken over beside this turn, and no move
            // copies the owner before the pass ends, so that stays so for the whole pass. A
            // schedule can add a follower meanwhile, which asks this owner about a key that its
            // own view does not name yet.
            OwnerReadiness::Decides(owner)
                if owner.transition.is_some() && service.claim_steps_are_settled(&owner, self) =>
            {
                let table = owner.table.clone();
                Some(TakeoverTurn { turn, table })
            }
            OwnerReadiness::Decides(_) | OwnerReadiness::Rests | OwnerReadiness::NotOwner => None,
        }
    }

    /// Asks the partitions this owner took the branches of `table` over from to forget them, where
    /// they have yet to confirm it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "each maintenance tick of a transition retries the forgets a claim left \
                      behind"
        )
    )]
    async fn retry_claimed_key_forgets(
        &self,
        service: &ParametrizerPartitionService,
        turn: &MutexGuard<'_, ()>,
        table: &BranchTable,
    ) {
        // What holds back the forget of one key holds back every key of the same former partition.
        let mut withholding = BTreeSet::new();
        for (key, entry) in table.branches.iter() {
            nervix_primitives::task::consume_budget().await;
            let Some(holder) = entry.pending_forget else {
                continue;
            };
            if withholding.contains(&holder) {
                continue;
            }
            let forgotten = nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "a moved key is forgotten only after its claimant has the branch lifetime; a \
                 failed attempt retries on the next maintenance tick",
                self.forget_claimed_partition_key(service, turn, key, holder),
            )
            .await;
            if matches!(forgotten, Ok(FormerPartitionForget::Withheld)) {
                withholding.insert(holder);
            }
            forgotten.reported("have a claimed key's former partition forget it again");
        }
    }

    /// Claims every key the partitions of the previous count hold for this one, as their catalogs
    /// name them. While a key cannot be claimed, each tick reads the catalog that names it again.
    ///
    /// The partitions are asked one after another, and one whose catalog cannot be read keeps no key
    /// of the others from being claimed.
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
        let (transition, due) = {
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
            let due = transition.due_catalogs(self, &service.subject.domain);
            (transition.unit.clone(), due)
        };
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
        // What holds back the forget of one key holds back every key of the same former partition.
        let mut withheld = false;
        for cataloged in catalog.into_keys() {
            nervix_primitives::task::consume_budget().await;
            if clock.is_held_for_capture() {
                return Ok(());
            }
            let held_here = {
                let mut owner = nervix_primitives::expect_lint!(
                    nervix::sync_acquisition,
                    "one short owner lock per cataloged key finds a key this owner already holds",
                    service.owner.lock().await,
                );
                match owner.as_mut() {
                    Some(owner) => owner.note_former_holder(&cataloged),
                    None => false,
                }
            };
            if !held_here && !due.had_every_key {
                let claimed = nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "one catalog key is claimed from its previous partition during this \
                     repartition epoch",
                    self.take_over_cataloged_key(service, turn, cataloged.key),
                )
                .await;
                if claimed.is_err() {
                    every_key_settled = false;
                }
                continue;
            }
            if !withheld {
                let forgotten = nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "one catalog key that this owner has, or had, is forgotten from its previous \
                     partition",
                    self.forget_claimed_partition_key(
                        service,
                        turn,
                        &cataloged.key,
                        cataloged.holder,
                    ),
                )
                .await;
                if matches!(forgotten, Ok(FormerPartitionForget::Confirmed)) {
                    continue;
                }
                withheld = matches!(forgotten, Ok(FormerPartitionForget::Withheld));
                forgotten.reported("have a cataloged key's former partition forget it");
            }
            // The owner's own mark has the request repeated for a branch that it has. For one that
            // ended, only the catalog tells the next pass to.
            if !held_here {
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

    /// Claims `key`, which the catalog of another partition named, and has that partition forget it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a moved key is claimed once per repartition epoch"
        )
    )]
    async fn take_over_cataloged_key(
        &self,
        service: &Arc<ParametrizerPartitionService>,
        turn: &MutexGuard<'_, ()>,
        key: BranchKey,
    ) -> Result<(), RemoteOperationFailure> {
        let Some(key) = service.ordered(key) else {
            // The other partition still runs the schedule of another key schema, and lists only
            // keys of this one once it does not.
            return Err(RemoteOperationFailure::not_ready(subject_failure(
                &service.subject,
            )));
        };
        if let Some(former) = self.claim_partition_key(service, turn, &key, None).await? {
            // The owner keeps its mark until the former partition confirms, so the next pass asks
            // again.
            self.forget_claimed_partition_key(service, turn, key.key(), former)
                .await
                .reported("have a claimed key's former partition forget it");
        }
        Ok(())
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
                    _ = capture_ends.changed() => MaintenanceWake::CaptureEnded,
                    () = members_returned(&mut member_returns) => MaintenanceWake::MembersReturned,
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
                match wake {
                    MaintenanceWake::Look => {}
                    MaintenanceWake::CaptureEnded => {
                        // The keys that this node's capture held back wait for no tick.
                        runtime.claim_moved_keys(&service, &lifecycle).await;
                        continue;
                    }
                    MaintenanceWake::MembersReturned => {
                        runtime.tell_returned_followers(&service).await;
                        // A former partition may keep a key until such a node knows where it is.
                        runtime.forget_moved_keys(&service, &lifecycle).await;
                        continue;
                    }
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
