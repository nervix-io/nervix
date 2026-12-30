//! Layer: data plane.
//! Owns: lifecycle invalidation and persisted-state removal for runtime state, and which branch
//! lifecycles this node publishes and announces as readable.
//! May depend on: runtime state carriers, the state store, and vocabulary models.
//! Must not know: control-plane transactions, Plexus parsing, or edge protocols.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "state and branch generation registration installs retained lifecycle owners"
    )
)]

use super::*;

impl Runtime {
    /// Unload the native copies of a stopped graph once its final writes have finished.
    pub(in crate::runtime) fn release_stopped_graph_state(&self, domain: &DomainName) {
        self.release_durable_graph_state(domain, None);
    }

    /// Unload native copies this server no longer owns or replicates after applying a schedule.
    pub(in crate::runtime) fn release_unassigned_graph_state(
        &self,
        domain: &DomainName,
        local: &ClusterNodeName,
    ) {
        self.release_durable_graph_state(domain, Some(local));
    }

    fn release_durable_graph_state(&self, domain: &DomainName, local: Option<&ClusterNodeName>) {
        let Some(store) = &self.inner.state_store else {
            return;
        };
        let routing = &self.inner.state_replication_routing;
        for route in routing.unused_graph_states(domain, local) {
            let Some(state) = route.state() else {
                continue;
            };
            let placement = route.placement();
            match state.graph_state_release() {
                GraphStateRelease::Kept => continue,
                GraphStateRelease::AtOnce => {}
                GraphStateRelease::OnceStored(published) => {
                    // A former owner keeps its original placement history after a successor takes
                    // the unit. Compare with the history of these actual bytes, not the route's
                    // newly committed assignment. The store can replace a checkpoint independently
                    // of the live publication, so read its selected revision before retiring the
                    // copy.
                    let durable = store
                        .latest_checkpoint_revision(placement)
                        .is_ok_and(|stored| stored.is_some_and(|revision| revision >= published));
                    if !durable {
                        continue;
                    }
                }
            }
            routing.retire_unused_graph_state(&route);
            match state.as_ref() {
                ReplicatedState::Deduplicator(expected) => {
                    self.inner
                        .replicated_deduplicator_states
                        .remove_if(placement, |_, current| Arc::ptr_eq(current, expected));
                }
                ReplicatedState::MaterializedRelay(expected) => {
                    self.inner
                        .replicated_materialized_stream_states
                        .remove_if(placement, |_, current| Arc::ptr_eq(current, expected));
                }
                ReplicatedState::WasmProcessor(expected) => {
                    self.inner
                        .replicated_wasm_processor_states
                        .remove_if(placement, |_, current| Arc::ptr_eq(current, expected));
                }
                ReplicatedState::WindowProcessor(expected) => {
                    self.inner
                        .replicated_window_processor_states
                        .remove_if(placement, |_, current| Arc::ptr_eq(current, expected));
                }
                _ => {}
            }
        }
    }

    /// Drop the newest save of every guest state `ended` names. Its lifetime is over for good, as a
    /// reset, another module or the end of its processor brings about, and nothing restores it.
    ///
    /// The last write of such a lifetime may still wait for the one before it. The write keeps the
    /// state beyond [`Self::end_held_states`], and finds nothing to store then. A copy it stored
    /// this late would lie on the disk after the purge of what the schedule no longer names, and a
    /// processor created again under the same name would start from it.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller names the placements whose lifetime has ended")
    )]
    pub(super) fn end_guest_lifetimes(&self, ended: impl Fn(&RuntimeStatePlacement) -> bool) {
        for state in self.inner.replicated_wasm_processor_states.iter() {
            if ended(state.key()) {
                state.value().end_lifetime();
            }
        }
    }

    /// End everything this node holds in memory for every placement `ended` names: a unit's list of
    /// branches, its states, and the copies received or prepared for it. The caller ends the routes
    /// of the same placements first, so nothing resolves a state that has ended.
    ///
    /// Rows a branch prepared itself stay. Its task installs them in the same step, and without them
    /// it would begin with nothing.
    ///
    /// Every registry keyed by a placement ends here, so none outlives the others. An entry that
    /// stayed would be found again when its unit's identity returns, and it would publish no route:
    /// its owner would offer it to no replica, and a replica would take its list for the newest one.
    ///
    /// `ended` runs under one shard lock of a registry at a time, so it takes no lock of its own.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller names the placements whose lifetime has ended")
    )]
    pub(super) fn end_held_states(&self, ended: impl Fn(&RuntimeStatePlacement) -> bool) {
        let held = &self.inner;
        held.replicated_deduplicator_states
            .retain(|placement, _| !ended(placement));
        held.replicated_kafka_offset_states
            .retain(|placement, _| !ended(placement));
        held.replicated_materialized_stream_states
            .retain(|placement, _| !ended(placement));
        held.replicated_window_processor_states
            .retain(|placement, _| !ended(placement));
        held.replicated_wasm_processor_states
            .retain(|placement, _| !ended(placement));
        held.replicated_branch_aggregated_states
            .retain(|placement, _| !ended(placement));
        held.replicated_branch_lifecycles
            .retain(|placement, _| !ended(placement));
        held.passive_runtime_state_snapshots
            .retain(|placement, _| !ended(placement));
        held.restored_materialized_stream_states
            .retain(|placement, _| placement.branch_key.is_some() || !ended(placement));
    }

    /// Start the task that keeps this node's copies of `unit`'s branches current, as
    /// [`Self::spawn_branch_state_replica_poll_task`] does, with the list of branches this node has
    /// stored: one it already holds in memory under the unit's identity ends first, with its route.
    pub(in crate::runtime) fn restart_branch_state_replica_poll_task(
        &self,
        shutdown_tx: &watch::Sender<bool>,
        domain: &DomainName,
        node: &ExecutionNode,
        unit: Unit,
        local_node_id: &ClusterNodeName,
        copies: UnitCopies,
    ) -> error_stack::Result<Option<JoinHandle<()>>, StateIdentityError> {
        let list = self.owner_state_placement_for_unit(
            domain,
            RuntimeStateKind::BranchLru,
            node.kind(),
            node.identifier.clone(),
            unit,
            None,
        )?;
        self.inner.state_replication_routing.retire(&list);
        self.inner.replicated_branch_lifecycles.remove(&list);
        self.spawn_branch_state_replica_poll_task(
            shutdown_tx,
            domain,
            node,
            unit,
            local_node_id,
            copies,
        )
    }

    /// Drop the published state of a branch that has left its unit: its entry on this node, its
    /// replication route and its registration in the checkpoint catalog. A deduplicator, inferencer,
    /// window, reorderer or correlator branch's task wrote an empty last checkpoint before it ended;
    /// that checkpoint stays, so a later appearance of the same key publishes after it, while the
    /// departed branch no longer occupies the owner's in-memory state map. An inferencer, reorderer
    /// or correlator branch has no entry, and its task retired its route. A WASM branch ends its
    /// guest state with the branch, so any remaining in-memory save is ended and withdrawn here.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a branch leaving its unit withdraws its exact state placement"
        )
    )]
    pub(in crate::runtime) fn release_departed_branch_state(
        &self,
        placement: &RuntimeStatePlacement,
    ) {
        match placement.kind {
            ModelKind::Deduplicator => {
                self.inner.replicated_deduplicator_states.remove(placement);
            }
            ModelKind::WindowProcessor => {
                self.inner
                    .replicated_window_processor_states
                    .remove(placement);
            }
            ModelKind::Inferencer | ModelKind::Reorderer | ModelKind::Correlator => {}
            ModelKind::WasmProcessor => {
                if let Some((_, state)) = self
                    .inner
                    .replicated_wasm_processor_states
                    .remove(placement)
                {
                    state.end_lifetime();
                }
            }
            _ => return,
        }
        self.inner.state_replication_routing.retire(placement);
    }

    /// Announces that a branch lifecycle became readable on this node, once it is.
    pub(in crate::runtime) fn announce_branch_lifecycles(&self) {
        self.inner
            .branch_lifecycle_installs
            .send_modify(|installed| {
                *installed = installed
                    .checked_add(1)
                    .assured("a node installs fewer than 2^64 branch lifecycles");
            });
    }

    /// The announcements of every branch lifecycle that becomes readable on this node. A waiter
    /// subscribes before it reads the lifecycle it waits for.
    pub(in crate::runtime) fn branch_lifecycle_installs(&self) -> watch::Receiver<u64> {
        self.inner.branch_lifecycle_installs.subscribe()
    }

    /// Whether this node tells the replicas of the branch lifecycle `placement` places at `lsm`, or
    /// of a newer one, in the history of the run `placement` belongs to. A processor unit tells them
    /// of the lifecycle it restored, an entry point only once the lifecycle changes or a sync asks
    /// for it. One that a unit saved for this node alone is not one they are told of yet, and the
    /// copy this node holds for a later owner is not one the run published.
    pub(in crate::runtime) fn publishes_branch_list(
        &self,
        placement: &RuntimeStatePlacement,
        lsm: u64,
    ) -> bool {
        let Some(lifecycle) = self.branch_lifecycle(placement) else {
            return false;
        };
        let Some(offered) = lifecycle.offered() else {
            return false;
        };
        let offered = offered.revision();
        offered.lineage == placement.checkpoint_lineage.current() && offered.lsm >= lsm
    }

    /// Whether this node's store keeps the branch lifecycle `placement` places at `lsm`, or a newer
    /// one, in the history of the run `placement` belongs to.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a unit that restored its list, or a sync of an ingestor without a reader, \
                      asks the store for the list once"
        )
    )]
    pub(in crate::runtime) fn stores_branch_list(
        &self,
        placement: &RuntimeStatePlacement,
        lsm: u64,
    ) -> error_stack::Result<bool, BranchLruSnapshotError> {
        let Some(store) = self.inner.state_store.as_ref() else {
            return Ok(false);
        };
        let stored = store
            .latest_checkpoint_revision(placement)
            .change_context(BranchLruSnapshotError::Read)?;
        let lineage = placement.checkpoint_lineage.current();
        Ok(stored >= Some(nervix_models::CheckpointRevision::new(lineage, lsm)))
    }

    /// Store and publish the branch list `placement` places as the last reader of a suspended
    /// ingestor left it, unless this node's store and its replicas can read it already. Nothing
    /// changes the list while the ingestor's plan suspends it, and the schedule may have carried it
    /// here from another owner.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a sync saves the list of an ingestor without a reader once"
        )
    )]
    pub(in crate::runtime) fn save_suspended_branch_list(
        &self,
        placement: RuntimeStatePlacement,
    ) -> error_stack::Result<(), BranchLruSnapshotError> {
        let kept = self
            .restorable_branch_lru_snapshot(&placement)
            .change_context(BranchLruSnapshotError::Read)?;
        let Some(kept) = kept else {
            return Ok(());
        };
        let RestorableBranchLifecycle { snapshot, .. } = kept;
        if self.stores_branch_list(&placement, snapshot.lsm)?
            && self.publishes_branch_list(&placement, snapshot.lsm)
        {
            return Ok(());
        }
        let _publication = self.backup_publication(&placement.domain);
        self.persist_branch_lru_snapshot(placement, snapshot)
    }

    /// Withdraw the state this unit kept for a branch a key's claimant had released, now that the
    /// branch's partition has removed it. The branch stopped at its release, so no task of it empties
    /// its last checkpoint as a removed branch's does.
    ///
    /// The entry and the route go at once, so the next lifetime of the branch key opens a state of
    /// its own. The empty checkpoint follows on a task the domain's stop waits for, as the last
    /// write of every branch does.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a released key leaving its unit withdraws its exact retained state"
        )
    )]
    pub(in crate::runtime) fn withdraw_released_branch_state(
        &self,
        placement: &RuntimeStatePlacement,
    ) {
        let kept = match placement.kind {
            ModelKind::Deduplicator => self
                .inner
                .replicated_deduplicator_states
                .get(placement)
                .map(|state| PublishedBranchState::Deduplicator(state.clone())),
            ModelKind::Inferencer => self
                .inner
                .state_replication_routing
                .inferencer(placement)
                .map(PublishedBranchState::Inferencer),
            ModelKind::Reorderer => self
                .inner
                .state_replication_routing
                .reorderer(placement)
                .map(PublishedBranchState::Reorderer),
            ModelKind::Correlator => self
                .inner
                .state_replication_routing
                .correlator(placement)
                .map(PublishedBranchState::Correlator),
            ModelKind::WindowProcessor => self
                .inner
                .replicated_window_processor_states
                .get(placement)
                .map(|state| PublishedBranchState::WindowProcessor(state.clone())),
            _ => None,
        };
        self.release_departed_branch_state(placement);
        if placement.kind == ModelKind::WasmProcessor {
            if let Some(store) = self.inner.state_store.as_ref()
                && let Err(error) = store.remove_wasm_guest_state(placement)
            {
                tracing::warn!(
                    domain = placement.domain.as_str(),
                    processor = placement.identifier.as_str(),
                    error = %format_args!("{error:#}"),
                    "failed to remove a released WASM branch's guest state"
                );
            }
            return;
        }
        let Some(state) = kept else {
            return;
        };
        if !state.withdraw() {
            return;
        }
        let Some(store) = self.inner.state_store.as_ref() else {
            return;
        };
        let store = store.clone();
        let runtime = self.clone();
        let executor = self.executor_for_unit(&placement.unit_ref());
        let written = self
            .inner
            .state_snapshot_tasks
            .spawn(&placement.domain, async move {
                let _saved = runtime
                    .persist_stopped_branch_state(&state, &store, &executor, &())
                    .await;
            });
        // The snapshot tasks' owner keeps the write, and nothing here waits for it.
        drop(written);
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "domain routing installation retains its materialized membership epoch"
        )
    )]
    pub(in crate::runtime) fn relay_state_epoch(&self, domain: &DomainName) -> Arc<AtomicU64> {
        self.inner
            .relay_state_epochs
            .entry(domain.clone())
            .or_insert_with(|| Arc::new(AtomicU64::new(0)))
            .clone()
    }

    pub(in crate::runtime) fn bump_relay_state_epoch(&self, domain: &DomainName) {
        self.relay_state_epoch(domain)
            .fetch_add(1, Ordering::AcqRel);
    }

    /// Deletes the stored state of every unit of `relay`. The state this node holds in memory
    /// stays until [`Self::purge_materialized_relay_state`], so a swap that fails after this
    /// deletion still finds it there.
    pub(in crate::runtime) fn purge_stored_materialized_relay_state(
        &self,
        domain: &DomainName,
        relay: &RelayName,
    ) -> error_stack::Result<(), ExecutionBuildError> {
        if let Some(store) = &self.inner.state_store {
            store
                .purge_entity(
                    domain,
                    RuntimeStateKind::MaterializedRelay,
                    ModelKind::Relay,
                    relay,
                )
                .change_context_lazy(|| ExecutionBuildError::PurgeNodeState {
                    node: NodeRef::new(ModelKind::Relay, ModelName::from(relay)),
                })?;
        }
        Ok(())
    }

    /// Drops the state this node holds in memory for every unit of `relay`, and its replication.
    pub(in crate::runtime) fn purge_materialized_relay_state(
        &self,
        domain: &DomainName,
        relay: &RelayName,
    ) {
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let placements = self
            .inner
            .replicated_materialized_stream_states
            .iter()
            .filter(|entry| {
                entry.key().domain == *domain
                    && entry.key().kind == ModelKind::Relay
                    && entry.key().identifier == ModelName::from(&*relay)
            })
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        for placement in placements {
            self.inner.state_replication_routing.retire(&placement);
            self.inner
                .replicated_materialized_stream_states
                .remove(&placement);
        }
        self.inner
            .restored_materialized_stream_states
            .retain(|placement, _| {
                placement.domain != *domain
                    || placement.kind != ModelKind::Relay
                    || placement.identifier != ModelName::from(&*relay)
            });
    }

    /// Deletes the stored keyspace of `deduplicator`. The state this node holds in memory stays
    /// until [`Self::purge_deduplicator_state`], so a swap that fails after this deletion still
    /// finds it there.
    pub(in crate::runtime) fn purge_stored_deduplicator_state(
        &self,
        domain: &DomainName,
        deduplicator: &DeduplicatorName,
    ) -> error_stack::Result<(), ExecutionBuildError> {
        if let Some(store) = &self.inner.state_store {
            store
                .purge_entity(
                    domain,
                    RuntimeStateKind::Deduplicator,
                    ModelKind::Deduplicator,
                    deduplicator,
                )
                .change_context_lazy(|| ExecutionBuildError::PurgeNodeState {
                    node: NodeRef::new(ModelKind::Deduplicator, ModelName::from(deduplicator)),
                })?;
        }
        Ok(())
    }

    /// Drops the keyspace this node holds in memory for `deduplicator`, and its replication.
    pub(in crate::runtime) fn purge_deduplicator_state(
        &self,
        domain: &DomainName,
        deduplicator: &DeduplicatorName,
    ) {
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let placements = self
            .inner
            .replicated_deduplicator_states
            .iter()
            .filter(|entry| {
                entry.key().domain == *domain
                    && entry.key().kind == ModelKind::Deduplicator
                    && entry.key().identifier == ModelName::from(&*deduplicator)
            })
            .map(|entry| entry.key().clone())
            .collect::<Vec<_>>();
        for placement in placements {
            self.inner.state_replication_routing.retire(&placement);
            self.inner.replicated_deduplicator_states.remove(&placement);
        }
    }
}

/// When the memory of a state whose graph no longer runs here may be released.
enum GraphStateRelease {
    /// The state stays for as long as its entity does.
    Kept,
    /// Memory holds nothing of the state that could be lost.
    AtOnce,
    /// This node's disk has to hold this revision of the state first.
    OnceStored(nervix_models::CheckpointRevision),
}

impl ReplicatedState {
    fn graph_state_release(&self) -> GraphStateRelease {
        let published = |state: &RuntimeStatePlacement, lsm| {
            GraphStateRelease::OnceStored(nervix_models::CheckpointRevision::new(
                state.checkpoint_lineage.current(),
                lsm,
            ))
        };
        match self {
            Self::Correlator(state) => {
                published(&state.placement, state.generations.load().revision)
            }
            Self::Deduplicator(state) => {
                published(&state.placement, state.generations.load().revision)
            }
            Self::Inferencer(state) => {
                published(&state.placement, state.generations.load().revision)
            }
            Self::Reorderer(state) => {
                published(&state.placement, state.generations.load().revision)
            }
            Self::WindowProcessor(state) => {
                published(&state.placement, state.generations.load().revision)
            }
            Self::WasmProcessor(state) => match state.held_revision() {
                Some(held) => GraphStateRelease::OnceStored(held),
                None => GraphStateRelease::AtOnce,
            },
            Self::MaterializedRelay(state) => {
                let read = ReplicatedMaterializedRelayState::read(state);
                let installed = read.current_revision();
                GraphStateRelease::OnceStored(nervix_models::CheckpointRevision::new(
                    read.placement()
                        .checkpoint_lineage
                        .current()
                        .max(installed.lineage),
                    installed.lsm,
                ))
            }
            Self::BranchAggregated(_) | Self::BranchLru(_) | Self::KafkaOffset(_) => {
                GraphStateRelease::Kept
            }
        }
    }
}
