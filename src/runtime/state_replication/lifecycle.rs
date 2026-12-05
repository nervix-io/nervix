//! Layer: data plane.
//! Owns: lifecycle invalidation and persisted-state removal for runtime state.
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
    /// Drop the published generation of a concrete window branch after its empty eviction
    /// checkpoint has been flushed. The checkpoint remains available to a later appearance of the
    /// same key, but evicted branches no longer occupy the owner's in-memory state map.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "branch eviction withdraws its exact window placement"
        )
    )]
    pub(in crate::runtime) fn release_evicted_window_state(
        &self,
        domain: &DomainName,
        processor: &ModelName,
        unit: nervix_models::Unit,
        branch: &Option<BranchKey>,
    ) -> error_stack::Result<(), StateIdentityError> {
        // A partitioned window processor keeps each branch under the unit that owns it.
        let placement = self.state_placement_for_unit(
            domain,
            RuntimeStateKind::WindowProcessor,
            ModelKind::WindowProcessor,
            processor,
            unit,
            branch.clone(),
        )?;
        self.inner.state_replication_routing.retire(&placement);
        self.inner
            .replicated_window_processor_states
            .remove(&placement);
        Ok(())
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
