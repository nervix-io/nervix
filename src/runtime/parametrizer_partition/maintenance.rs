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
            owner.needs_resync = true;
            self.events().report_error(format!(
                "failed to persist parametrizer partition removal: {error:#}"
            ));
            return false;
        }
        self.follow_publication(service, &publication);
        if let Err(error) = nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "each persisted partition removal reaches its scheduled followers or triggers a \
             full-table retry",
            self.send_partition_publication(owner, publication),
        )
        .await
        {
            owner.needs_resync = true;
            self.events().report_error(format!(
                "failed to publish parametrizer partition removal: {error}"
            ));
        }
        true
    }

    /// Send the owner's decisions to the nodes that read its table since the last maintenance tick.
    fn follow_new_readers(
        service: &ParametrizerPartitionService,
        owner: &mut ParametrizerPartition,
    ) {
        for reader in std::mem::take(&mut *service.readers.lock()) {
            if reader != service.scheduled_owner && !owner.peers.contains(&reader) {
                owner.peers.push(reader);
                owner.needs_resync = true;
            }
        }
    }

    /// Store the owner's registry and send its whole table to every follower, when one of them
    /// missed a decision or began to follow. Returns whether every follower has the table.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "each maintenance tick retries one full follower snapshot until every \
                      follower has the owner's table"
        )
    )]
    async fn resynchronize_partition_followers(
        &self,
        service: &Arc<ParametrizerPartitionService>,
        owner: &mut ParametrizerPartition,
    ) -> bool {
        if !owner.needs_resync {
            return true;
        }
        if let Err(error) = self.persist_partition_registry(owner) {
            self.events().report_error(format!(
                "failed to persist parametrizer partition before handoff: {error:#}"
            ));
            return false;
        }
        service.replace_from_owner(owner, &self.former_views(service));
        match nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "a missed expiry publication makes this owner retry one full follower snapshot on the \
             next maintenance tick",
            self.send_partition_table_snapshot(owner),
        )
        .await
        {
            Ok(()) => owner.needs_resync = false,
            Err(error) => self.events().report_error(format!(
                "failed to resynchronize parametrizer partition followers: {error}"
            )),
        }
        !owner.needs_resync
    }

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
        owner: &mut ParametrizerPartition,
    ) {
        if !owner.catalog_done {
            if let Some(transition) = owner.transition.clone() {
                if transition.is_current_unit() && !transition.needs_key_lookup() {
                    let entity = NodeRef::new(
                        ModelKind::Parametrizer,
                        ModelName::from(&owner.subject.parametrizer),
                    );
                    match nervix_primitives::expect_lint!(
                        nervix::lifecycle_call,
                        "one repartition catalog read is retried after failure until this owner \
                         reconciles all inherited keys",
                        self.read_partition_catalog(&owner.subject.domain, &entity, &transition,),
                    )
                    .await
                    {
                        Ok(catalog) => {
                            let mut complete = true;
                            for cataloged in catalog.into_keys() {
                                if owner.registry.contains_key(&cataloged.key) {
                                    if nervix_primitives::expect_lint!(
                                        nervix::lifecycle_call,
                                        "one already held catalog key is forgotten from its \
                                         previous partition after this owner has it",
                                        self.forget_claimed_partition_key(
                                            owner,
                                            &cataloged.key,
                                            cataloged.holder,
                                        ),
                                    )
                                    .await
                                    .is_err()
                                    {
                                        complete = false;
                                    }
                                } else if nervix_primitives::expect_lint!(
                                    nervix::lifecycle_call,
                                    "one catalog key is claimed from its previous partition \
                                     during this repartition epoch",
                                    self.claim_partition_key(service, owner, &cataloged.key,),
                                )
                                .await
                                .is_err()
                                {
                                    complete = false;
                                }
                            }
                            owner.catalog_done = complete;
                        }
                        Err(error) => self.events().report_error(format!(
                            "failed to read parametrizer partition claim catalog: {error:#}"
                        )),
                    }
                } else {
                    owner.catalog_done = true;
                }
            } else {
                owner.catalog_done = true;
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
            let mut next_tick = Instant::now() + maintenance_interval;
            loop {
                nervix_primitives::task::consume_budget().await;
                if *node_save.borrow() == NodeSave::Saving {
                    break;
                }
                let ticked = nervix_primitives::select! {
                    () = nervix_primitives::declare_timer!(
                        cadence,
                        "Wake for the partition's branch expiry scan or state snapshot",
                        nervix_primitives::time::sleep_until(next_tick)
                    ) => true,
                    _ = node_save.changed() => true,
                    () = finished.notified() => false,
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
                if !ticked {
                    // Input for the key of a draining branch waits until the branch is removed, so
                    // a branch a node just finished is looked at before the next scan.
                    runtime.expire_branches(&service, None).await;
                    continue;
                }
                next_tick = Instant::now() + maintenance_interval;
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
                    Self::follow_new_readers(&service, owner);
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
                let _backup_publication = runtime.backup_publication(&owner.subject.domain);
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
                // The table is persistent: clone one immutable view for this pass while the
                // owner clears successful forgets in its current table.
                for (key, entry) in owner.table.clone().branches.iter() {
                    let Some(holder) = entry.pending_forget else {
                        continue;
                    };
                    if nervix_primitives::expect_lint!(
                        nervix::lifecycle_call,
                        "a moved key is forgotten only after its claimant has the branch \
                         lifetime; a failed attempt retries on the next maintenance tick",
                        runtime.forget_claimed_partition_key(owner, key, holder),
                    )
                    .await
                    .is_ok()
                        && let Some(entry) = owner.table.branches.get_mut(key)
                    {
                        entry.pending_forget = None;
                    }
                }
                runtime.reconcile_claim_catalog(&service, owner).await;
                if Instant::now() >= next_snapshot {
                    if let Err(error) = runtime.persist_partition_registry(owner) {
                        runtime.events().report_error(format!(
                            "failed to persist parametrizer partition activity: {error:#}"
                        ));
                    }
                    next_snapshot = Instant::now() + snapshot_interval;
                }
            }
        });
        *service.maintenance.lock() = Some(AbortOnDropHandle::new(task));
    }
}
