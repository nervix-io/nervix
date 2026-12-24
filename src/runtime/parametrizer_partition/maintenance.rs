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

use super::*;
use crate::runtime::{DomainClockLifecycle, DomainRoutingSnapshot, SubscriptionInterestIndex};

/// The nodes with a session that reads a relay of the partition's branches, by the relays `routing`
/// knows and the `interests` the cluster announced.
pub(super) fn nodes_with_readers<'interests>(
    subject: &BranchPartitionSubject,
    routing: &DomainRoutingSnapshot,
    interests: &'interests SubscriptionInterestIndex,
) -> BTreeSet<&'interests ClusterNodeName> {
    let mut nodes = BTreeSet::new();
    for (relay, parametrization) in &routing.relay_parametrizations {
        if parametrization.parametrizer() != Some(&subject.parametrizer) {
            continue;
        }
        if let Some(interested) = interests.nodes(subject.domain.as_str(), relay.as_str()) {
            nodes.extend(interested.keys());
        }
    }
    nodes
}

/// What woke the maintenance of a partition.
enum MaintenanceWake {
    /// A tick is due, or this node began to save what it holds.
    Tick,
    /// A node finished the last it had of a draining branch.
    BranchFinished,
    /// This node's capture of the paused domain ended.
    CaptureEnded,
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
            if let Some(key) = BranchKey::from_remote_key(change.key.clone())
                .ok()
                .flatten()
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

    /// Have the nodes whose sessions read the partition's branches follow it. Such a node can run no
    /// part of the domain's graph, so neither the schedule nor a request of its own names it. It has
    /// to hear all the same when a branch drains, because a session that stopped reading holds back
    /// the branch's relay until then.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "each maintenance tick looks once at the domain's relays for nodes whose \
                      sessions began to read the partition's branches"
        )
    )]
    pub(super) fn follow_readers(
        &self,
        service: &ParametrizerPartitionService,
        owner: &mut ParametrizerPartition,
    ) {
        let Some(dispatcher) = self.inner.remote_dispatcher.load_full() else {
            return;
        };
        // A domain that starts has its partitions before its routing, and a later tick finds it.
        let Some(routing) = self.domain_routing(&service.subject.domain) else {
            return;
        };
        let interests = dispatcher.subscription_interests();
        for node in nodes_with_readers(&service.subject, &routing.load(), &interests) {
            if *node != service.scheduled_owner {
                owner.followers.follow(node);
            }
        }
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
        if !service.owes_news(owner, self) {
            return true;
        }
        let former = self.former_views(service);
        let published = nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "a follower that missed a branch-table revision, was out of reach for it or ran no \
             graph when it was told last gets the complete table on the next maintenance tick",
            service.publish_table(owner, None, &former, self),
        )
        .await;
        match published {
            Ok(()) => true,
            Err(error) => {
                self.events().report_error(format!(
                    "failed to resynchronize parametrizer partition followers: {error}"
                ));
                false
            }
        }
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
        if clock.is_held_for_capture() {
            return;
        }
        let turn = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one turn per maintenance tick of a transition covers the whole pass, so whoever \
             copies or replaces the owner finds it complete",
            service.claims.lock().await,
        );
        let table = {
            let owner = nervix_primitives::expect_lint!(
                nervix::sync_acquisition,
                "one short owner lock per maintenance tick of a transition reads what this owner \
                 took over and whether that is stored and every follower has seen it",
                service.owner.lock().await,
            );
            match owner.as_ref() {
                // The old holder keeps a moved key until the new owner has stored it and its
                // complete table is visible to every running follower. No key is taken over beside
                // this turn, so what is visible now stays so for the whole pass.
                Some(owner)
                    if owner.transition.is_some()
                        && service.claim_steps_are_settled(owner, self) =>
                {
                    owner.table.clone()
                }
                _ => return,
            }
        };
        self.retry_claimed_key_forgets(service, &turn, &table).await;
        if clock.is_held_for_capture() {
            return;
        }
        self.reconcile_claim_catalog(service, &turn, clock).await;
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
        for (key, entry) in table.branches.iter() {
            nervix_primitives::task::consume_budget().await;
            let Some(holder) = entry.pending_forget else {
                continue;
            };
            nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "a moved key is forgotten only after its claimant has the branch lifetime; a \
                 failed attempt retries on the next maintenance tick",
                self.forget_claimed_partition_key(service, turn, key, holder),
            )
            .await
            .reported("have a claimed key's former partition forget it again");
        }
    }

    /// Claims every key the partitions of the previous count hold for this one, as their catalogs
    /// name them. While a key cannot be claimed, each tick reads the catalogs again.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "each maintenance tick retries claims from the previous partition"
        )
    )]
    async fn reconcile_claim_catalog(
        &self,
        service: &Arc<ParametrizerPartitionService>,
        turn: &MutexGuard<'_, ()>,
        clock: &DomainClockLifecycle,
    ) {
        let transition = {
            let owner = nervix_primitives::expect_lint!(
                nervix::sync_acquisition,
                "one short owner lock per maintenance tick of a transition reads whether this \
                 owner's catalog is still unread",
                service.owner.lock().await,
            );
            match owner.as_ref().and_then(|owner| owner.transition.as_ref()) {
                Some(transition) if !transition.catalog_done => transition.unit.clone(),
                _ => return,
            }
        };
        let entity = partition_key(&service.subject).entity.node;
        let catalog = match nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "one repartition catalog read is retried after failure until this owner reconciles \
             all inherited keys",
            self.read_partition_catalog(&service.subject.domain, &entity, &transition),
        )
        .await
        {
            Ok(catalog) => catalog,
            Err(error) => {
                let owner = nervix_primitives::expect_lint!(
                    nervix::sync_acquisition,
                    "one short owner lock per failed catalog read tells a failure from the end of \
                     the transition the catalog belongs to",
                    service.owner.lock().await,
                );
                // A partition only the previous count had ends with the transition, and nothing is
                // left to read by then.
                if owner
                    .as_ref()
                    .is_some_and(|owner| owner.transition.is_some())
                {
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
                complete = false;
                break;
            }
            let held_here = {
                let owner = nervix_primitives::expect_lint!(
                    nervix::sync_acquisition,
                    "one short owner lock per cataloged key finds a key this owner already holds",
                    service.owner.lock().await,
                );
                owner
                    .as_ref()
                    .is_some_and(|owner| owner.registry.contains_key(&cataloged.key))
            };
            let moved = if held_here {
                // The owner may have no mark that the holder still has to forget this key. Then
                // only the next read of the catalog repeats a request that failed or was withheld.
                let forgotten = nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "one already held catalog key is forgotten from its previous partition after \
                     this owner has it",
                    self.forget_claimed_partition_key(
                        service,
                        turn,
                        &cataloged.key,
                        cataloged.holder,
                    ),
                )
                .await;
                matches!(forgotten, Ok(FormerPartitionForget::Confirmed))
            } else {
                nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "one catalog key is claimed from its previous partition during this \
                     repartition epoch",
                    self.take_over_cataloged_key(service, turn, &cataloged.key),
                )
                .await
                .is_ok()
            };
            if !moved {
                complete = false;
            }
        }
        let mut owner = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one short owner lock per catalog read records whether this owner claimed every key \
             the catalog named",
            service.owner.lock().await,
        );
        if let Some(owner) = owner.as_mut()
            && let Some(transition) = owner.transition.as_mut()
        {
            transition.catalog_done = complete;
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
        key: &BranchKey,
    ) -> Result<(), RemoteOperationFailure> {
        if let Some(former) = self.claim_partition_key(service, turn, key, None).await? {
            // The owner keeps its mark until the former partition confirms, so the next pass asks
            // again.
            self.forget_claimed_partition_key(service, turn, key, former)
                .await
                .reported("have a claimed key's former partition forget it");
        }
        Ok(())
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
        // The offers of the registry as branches are created end with this task, so whatever stops
        // or replaces the maintenance ends them too.
        let offers = self.start_partition_lifecycle_offers(service);
        let finished = service.finished.clone();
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
            let mut node_save = runtime.inner.node_save.subscribe();
            let mut next_expiration_scan = Instant::now() + scan_interval;
            let mut next_snapshot = Instant::now() + snapshot_interval;
            let mut next_tick = None::<Instant>;
            loop {
                nervix_primitives::task::consume_budget().await;
                if *node_save.borrow() == NodeSave::Saving {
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
                        MaintenanceWake::Tick
                    },
                    _ = node_save.changed() => MaintenanceWake::Tick,
                    () = finished.notified() => MaintenanceWake::BranchFinished,
                    _ = capture_ends.changed() => MaintenanceWake::CaptureEnded,
                };
                if *node_save.borrow() == NodeSave::Saving {
                    break;
                }
                let Ok(service) = runtime.branch_partition_service(&subject) else {
                    break;
                };
                if service.generation != generation {
                    break;
                }
                match wake {
                    MaintenanceWake::Tick => {}
                    MaintenanceWake::BranchFinished => {
                        // Input for the key of a draining branch waits until the branch is
                        // removed, so a branch a node just finished is looked at before the next
                        // scan.
                        runtime.expire_branches(&service, None).await;
                        continue;
                    }
                    MaintenanceWake::CaptureEnded => {
                        // The keys that this node's capture held back wait for no tick.
                        runtime.claim_moved_keys(&service, &lifecycle).await;
                        continue;
                    }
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
                    let mut guard = nervix_primitives::expect_lint!(
                        nervix::sync_acquisition,
                        "one partition owner lock per maintenance tick brings every follower up \
                         to date before it is asked about its branches",
                        service.owner.lock().await,
                    );
                    let Some(owner) = guard.as_mut() else {
                        break;
                    };
                    let _backup_publication = runtime.backup_publication(&owner.subject.domain);
                    runtime.follow_readers(&service, owner);
                    runtime
                        .resynchronize_partition_followers(&service, owner)
                        .await;
                }
                runtime.expire_branches(&service, now).await;
                if scan_due {
                    next_expiration_scan = Instant::now() + scan_interval;
                }
                let mut guard = nervix_primitives::expect_lint!(
                    nervix::sync_acquisition,
                    "one partition owner lock per declared scan or snapshot tick serializes \
                     limits and checkpoints with placement and reports",
                    service.owner.lock().await,
                );
                let Some(owner) = guard.as_mut() else {
                    break;
                };
                let backup_publication = runtime.backup_publication(&owner.subject.domain);
                if owner.limit_needs_trim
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
                if let Err(error) = runtime.persist_partition_registry(owner) {
                    runtime.events().report_error(format!(
                        "failed to persist parametrizer partition before handoff: {error:#}"
                    ));
                    continue;
                }
                if !runtime
                    .resynchronize_partition_followers(&service, owner)
                    .await
                {
                    // The old holder keeps a moved key until the new owner's complete
                    // table is visible to every running follower.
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
                drop(guard);
                if in_transition {
                    runtime.claim_moved_keys(&service, &lifecycle).await;
                }
            }
        });
        *service.maintenance.lock() = Some(AbortOnDropHandle::new(task));
    }
}
