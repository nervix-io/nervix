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

use error_stack::ResultExt as _;
use nervix_models::ResolvedParametrization;

use super::*;
use crate::registry::ExecutionNode;

fn retain_scheduled_peers(owner: &mut ParametrizerPartition, peers: &[ClusterNodeName]) {
    for peer in peers {
        if !owner.peers.contains(peer) {
            owner.peers.push(peer.clone());
        }
    }
}

impl Runtime {
    /// Apply a changed share before a scheduled owner resumes. A new owner has no local view yet;
    /// an existing owner publishes its removals after the registry has been persisted.
    fn enforce_installed_partition_limit(
        &self,
        owner: &mut ParametrizerPartition,
        service: Option<&Arc<ParametrizerPartitionService>>,
    ) -> error_stack::Result<(), BranchOwnershipError> {
        let Some(publication) = owner.trim_to_limit(None) else {
            return Ok(());
        };
        if service.is_some() {
            for change in &publication.changes {
                if let Some(key) = BranchKey::from_remote_key(change.key.clone())
                    .ok()
                    .flatten()
                {
                    self.observe_owned_branch_removed(
                        &owner.subject.domain,
                        &owner.subject.parametrizer,
                        &key,
                        Some(BranchEvictionReason::Lru),
                    );
                }
            }
        }
        self.persist_partition_registry(owner)?;
        if let Some(service) = service {
            service.publish_own(owner, &publication);
        }
        Ok(())
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a committed schedule moves stale partition services once per installation"
        )
    )]
    fn move_stale_partition_services(&self, domain: &DomainName, expected: &[DomainNodeUnitRef]) {
        let stale = self
            .inner
            .parametrizer_partitions
            .iter()
            .filter(|service| {
                &service.key().entity.domain == domain && !expected.contains(service.key())
            })
            .map(|service| service.key().clone())
            .collect::<Vec<_>>();
        for key in stale {
            if let Some((_, service)) = self.inner.parametrizer_partitions.remove(&key) {
                self.inner
                    .previous_parametrizer_partitions
                    .insert((key, service.subject.epoch), service);
            }
        }
    }

    fn build_partition_owner(
        &self,
        node: &ExecutionNode,
        mut owner: ParametrizerPartition,
        retained: Option<(Vec<BranchSnapshotEntry<BranchKey>>, u64)>,
    ) -> error_stack::Result<ParametrizerPartition, BranchOwnershipError> {
        let subject = owner.subject.clone();
        let placement = self
            .state_placement_for_unit(
                &subject.domain,
                RuntimeStateKind::BranchLru,
                ModelKind::Parametrizer,
                &node.identifier,
                subject.unit,
                None,
            )
            .change_context(BranchOwnershipError::StatePlacement)?;
        let restored = self
            .restorable_branch_lru_snapshot(&placement)
            .change_context(BranchOwnershipError::Restore)?;
        if let Some((entries, version)) = retained {
            for BranchSnapshotEntry {
                key,
                last_ingestion,
                incarnation,
            } in entries
            {
                // A changed key schema leaves the branches it no longer describes behind.
                if let Some(key) = owner.table.ordered(key) {
                    owner.restore_entry(key, last_ingestion, incarnation);
                }
            }
            owner.registry.set_version(version);
            owner.table.version = version;
            if let Some(restored) = restored {
                self.release_restored_branch_lru_snapshot(restored);
            }
        } else if let Some(restored) = restored {
            let lsm = restored.lsm();
            for BranchSnapshotEntry {
                key,
                last_ingestion,
                incarnation,
            } in restored
                .branches()
                .change_context(BranchOwnershipError::Restore)?
            {
                let Some(key) = key.and_then(|key| owner.table.ordered(key)) else {
                    return Err(Report::new(BranchOwnershipError::Restore));
                };
                owner.restore_entry(key, last_ingestion, incarnation);
            }
            owner.registry.set_version(lsm);
            owner.table.version = lsm;
            owner.last_persisted_lsm = lsm;
            self.release_restored_branch_lru_snapshot(restored);
        }
        owner.needs_resync = true;
        owner.transition = UnitPartitionTransition::of(node, subject.unit);
        if let Some(transition) = owner.transition.as_ref() {
            owner.holdings = Some(HoldingsTracker::begin(
                self,
                partition_key(&subject),
                transition,
                owner.registry.branches().map(|(key, _)| Some(key.clone())),
            ));
        }
        self.enforce_installed_partition_limit(&mut owner, None)?;
        self.register_branch_lifecycle_metrics(&subject.domain, Some(&subject.parametrizer));
        for entry in owner.registry.snapshot_entries() {
            self.observe_owned_branch_created(&subject.domain, &subject.parametrizer, &entry.key);
        }
        Ok(owner)
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a committed schedule installs each partition unit once"
        )
    )]
    pub(in crate::runtime) async fn install_parametrizer_partitions(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
        local_node_id: &ClusterNodeName,
    ) -> error_stack::Result<(), BranchOwnershipError> {
        // Scheduled graph peers receive every publication. An entry point on another node joins
        // this set on its first place request and receives the complete table before the answer.
        // A stopped or drained replica joins after promotion, when it can admit input again.
        let peer_set = revision
            .nodes
            .values()
            .flat_map(|node| {
                node.units
                    .keys()
                    .filter_map(|unit| node.unit_execution_node(*unit).cloned())
            })
            .collect::<BTreeSet<_>>();
        let peers = peer_set
            .into_iter()
            .filter(|peer| peer != local_node_id)
            .collect::<Vec<_>>();
        let mut expected = Vec::new();
        for node in revision.nodes.values() {
            let Some(declaration) = &node.parametrizer else {
                continue;
            };
            let Some(schema) = node
                .resolved_parametrization
                .as_ref()
                .and_then(ResolvedParametrization::schema)
            else {
                return Err(Report::new(BranchOwnershipError::UnresolvedKeySchema));
            };
            let order = BranchKeyOrder::of(&schema.fields);
            let ttl = parse_duration_text(&declaration.ttl)
                .change_context(BranchOwnershipError::InvalidTtl)?;
            let epoch = match revision.partition_epochs.get(&declaration.name) {
                Some(epoch) => epoch.number,
                None => PartitionEpochNumber::FIRST,
            };
            let partitioning = match revision.partition_epochs.get(&declaration.name) {
                Some(epoch) => RelayPartitioning::of_partitions(epoch.partitions),
                None => RelayPartitioning::of(node.resolved_parametrization.as_ref()),
            };
            let previous_partitioning = node
                .partition_transition
                .as_ref()
                .map(|transition| RelayPartitioning::of_partitions(transition.previous));
            for unit in node.units.keys().copied() {
                // The declaration is one total. Each scheduled owner enforces only its share,
                // including a retiring unit that still holds keys from the previous layout.
                let limit = partitioning
                    .unit_branch_share(previous_partitioning, declaration.max_branches, unit)
                    .ok_or_else(|| Report::new(BranchOwnershipError::InvalidLimit))?;
                let scheduled_owner = node
                    .unit_execution_node(unit)
                    .cloned()
                    .ok_or_else(|| Report::new(BranchOwnershipError::Unavailable))?;
                let subject = BranchPartitionSubject {
                    domain: domain.clone(),
                    parametrizer: declaration.name.clone(),
                    unit,
                    epoch,
                };
                let service_key = partition_key(&subject);
                expected.push(service_key.clone());
                let existing = self
                    .inner
                    .parametrizer_partitions
                    .get(&service_key)
                    .map(|service| service.value().clone());
                let executes_here = node.unit_executes_on(unit, local_node_id);
                let mut retained = None;
                if let Some(existing) = &existing {
                    let stands = existing.stands_for(&subject, &scheduled_owner, &order);
                    let mut current = existing.owner.lock().await;
                    if let Some(current) = current.as_mut()
                        && stands
                        && executes_here
                    {
                        current.limit = limit;
                        current.ttl = ttl;
                        current.needs_resync = true;
                        current.limit_needs_trim = true;
                        // An ingress node can keep using an existing branch without another
                        // place request. Keep its publication subscription across a revision
                        // that leaves this owner in place.
                        retain_scheduled_peers(current, &peers);
                        self.enforce_installed_partition_limit(current, Some(existing))?;
                        continue;
                    }
                    if current.is_none() && stands && !executes_here {
                        continue;
                    }
                    if let Some(current) = current.as_ref()
                        && existing.scheduled_owner == scheduled_owner
                    {
                        // A new epoch can be prepared before the old owner's next checkpoint,
                        // and a changed key schema has no checkpoint yet. Carry the current
                        // lifetime and origin metadata into the new owner on this node,
                        // including the LRU order.
                        retained = Some((
                            current.registry.snapshot_entries(),
                            current.registry.version(),
                        ));
                    }
                    if existing.subject != subject {
                        // Another node may still run the previous schedule while this one
                        // prepares the next. Its old entry points need this exact epoch's
                        // owner and table until cluster activation.
                        drop(current);
                        self.inner.previous_parametrizer_partitions.insert(
                            (service_key.clone(), existing.subject.epoch),
                            existing.clone(),
                        );
                    } else {
                        if let Some(current) = current.as_ref() {
                            for entry in current.registry.snapshot_entries() {
                                self.observe_owned_branch_removed(
                                    domain,
                                    &current.subject.parametrizer,
                                    &entry.key,
                                    None,
                                );
                            }
                        }
                        drop(current);
                        let maintenance = existing.maintenance.lock().take();
                        if let Some(maintenance) = maintenance {
                            maintenance.abort();
                            if let Err(error) = maintenance.await {
                                tracing::debug!(?error, "replaced branch maintenance task ended");
                            }
                        }
                    }
                }
                let owner = if executes_here {
                    let owner = ParametrizerPartition::new(
                        subject.clone(),
                        limit,
                        ttl,
                        peers.clone(),
                        order.clone(),
                    );
                    Some(self.build_partition_owner(node, owner, retained)?)
                } else {
                    None
                };
                let service = ParametrizerPartitionService::new(
                    subject.clone(),
                    owner,
                    scheduled_owner,
                    partitioning,
                    order.clone(),
                    self.next_branch_place_request(),
                );
                self.inner
                    .parametrizer_partitions
                    .insert(service_key, service.clone());
                if executes_here {
                    self.start_parametrizer_partition_maintenance(&service);
                }
            }
        }
        self.move_stale_partition_services(domain, &expected);
        Ok(())
    }
}
