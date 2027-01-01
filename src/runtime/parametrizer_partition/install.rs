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

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use nervix_interconnect::HandoffRelease;
use nervix_recovery::Discarded as _;

use super::{
    super::{
        ExecutionBuildError, RuntimeError, branch_lru_state::StoredLifecycle,
        schedule_apply::StandingExecution,
    },
    transition::BranchStateKeepers,
    *,
};
use crate::registry::{ExecutionNode, PlannedClusterRevision};

/// One partition of a parametrizer as a revision schedules it.
struct ScheduledPartition<'revision> {
    node: &'revision ExecutionNode,
    subject: BranchPartitionSubject,
    /// The node that decides about the partition's branches.
    owner: ClusterNodeName,
    partitioning: RelayPartitioning,
    /// The transition the partition takes part in, while its parametrizer is in one.
    transition: Option<UnitPartitionTransition>,
    /// The order in which the partition's tables keep its keys.
    order: BranchKeyOrder,
    /// The partition's share of the branches the declaration allows, or none for a holding unit
    /// kept from an earlier layout that takes no new keys.
    limit: Option<NonZeroUsize>,
    ttl: Duration,
    /// The WASM processors the parametrizer divides. A branch's record of any other one belongs
    /// to a processor that left the schedule.
    wasm_processors: BTreeSet<ModelName>,
}

impl<'revision> ScheduledPartition<'revision> {
    /// Every partition of every parametrizer in `revision`.
    fn all_of(
        revision: &'revision ExecutionRevision,
    ) -> error_stack::Result<Vec<Self>, BranchOwnershipError> {
        let mut partitions = Vec::new();
        for node in revision.nodes.values() {
            let Some(declaration) = &node.parametrizer else {
                continue;
            };
            let order = declared_key_order(node)?;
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
            let wasm_processors = revision
                .nodes
                .values()
                .filter(|divided| {
                    divided.identity.kind == ModelKind::WasmProcessor
                        && divided
                            .resolved_parametrization
                            .as_ref()
                            .and_then(|parametrization| parametrization.parametrizer())
                            == Some(&declaration.name)
                })
                .map(|divided| divided.identifier.clone())
                .collect::<BTreeSet<_>>();
            for unit in node.units.keys().copied() {
                // The declaration is one total. Each scheduled owner enforces only its share,
                // including a retiring unit that still holds keys from the previous layout. A
                // holding unit kept from an earlier layout holds only keys waiting to move or
                // expire and takes no new key, so no share applies to it.
                let limit = match partitioning.unit_branch_share(
                    previous_partitioning,
                    declaration.max_branches,
                    unit,
                ) {
                    Some(share) => Some(share),
                    None if node.is_holding_unit(unit) => None,
                    None => return Err(Report::new(BranchOwnershipError::InvalidLimit)),
                };
                let owner = node
                    .unit_execution_node(unit)
                    .cloned()
                    .ok_or_else(|| Report::new(BranchOwnershipError::Unavailable))?;
                partitions.push(Self {
                    node,
                    subject: BranchPartitionSubject {
                        domain: revision.domain.clone(),
                        parametrizer: declaration.name.clone(),
                        unit,
                        epoch,
                    },
                    owner,
                    partitioning,
                    transition: UnitPartitionTransition::of(node, unit),
                    order: order.clone(),
                    limit,
                    ttl,
                    wasm_processors: wasm_processors.clone(),
                });
            }
        }
        Ok(partitions)
    }

    /// Whether `node` decides about the partition's branches.
    fn runs_on(&self, node: &ClusterNodeName) -> bool {
        self.node.unit_executes_on(self.subject.unit, node)
    }

    /// Whether another partition decides about `key`, so that a registry this one stored which
    /// names the key is outdated. `stored_during` is the transition this partition took part in as
    /// it stored that registry.
    ///
    /// `BranchTemplate::has_moved_away` says how a unit comes to start from such a list, and why the
    /// partition counts tell which of its keys moved.
    fn has_moved_away(
        &self,
        key: &Option<BranchKey>,
        stored_during: Option<PartitionEpochNumber>,
    ) -> bool {
        match &self.transition {
            Some(transition) => transition.is_listed_before_its_claim(key, stored_during),
            None => self.partitioning.declares_outside(self.subject.unit, key),
        }
    }

    /// Whether `running` declares the keys of the partition's parametrizer as this revision does.
    fn has_the_keys_of(&self, running: &ExecutionRevision) -> bool {
        let Some(declared) = running.nodes.get(&self.node.identity) else {
            return false;
        };
        declared.schema_fingerprint == self.node.schema_fingerprint
    }
}

/// The nodes other than this one that the owners of a revision's partitions talk to.
struct ScheduledPeers {
    /// Those that run a part of the graph. Each of them receives every publication from the start,
    /// and an owner's answer waits until it has. An entry point on another node joins them on its
    /// first place request and receives the complete table before the answer. A stopped or drained
    /// replica joins after promotion, when it can admit input again.
    followers: Vec<ClusterNodeName>,
    /// Those that can hold something of a branch, which an owner asks before it ends one: the nodes
    /// above, and those that only listen for the graph's input, because records wait there as well.
    asked: Vec<ClusterNodeName>,
    /// Those that may keep state of a parametrizer's branches while its partition count changes.
    keepers: BTreeMap<ParametrizerName, Arc<BranchStateKeepers>>,
}

impl ScheduledPeers {
    fn of(revision: &ExecutionRevision, local_node_id: &ClusterNodeName) -> Self {
        let mut followers = BTreeSet::new();
        let mut asked = BTreeSet::new();
        for node in revision.nodes.values() {
            for unit in node.units.keys() {
                followers.extend(node.unit_execution_node(*unit));
            }
            asked.extend(node.execution_nodes());
        }
        followers.remove(local_node_id);
        asked.remove(local_node_id);
        Self {
            followers: followers.into_iter().cloned().collect(),
            asked: asked.into_iter().cloned().collect(),
            keepers: BranchStateKeepers::scheduled_by(revision, local_node_id),
        }
    }

    fn keepers_of(&self, parametrizer: &ParametrizerName) -> Arc<BranchStateKeepers> {
        match self.keepers.get(parametrizer) {
            Some(keepers) => keepers.clone(),
            // Its count does not change, or no other node keeps state per key.
            None => Arc::default(),
        }
    }
}

impl ParametrizerPartition {
    /// Goes on under a newly applied schedule that keeps this owner and names `peers`.
    fn reschedule(&mut self, peers: &ScheduledPeers) {
        self.followers.reschedule(&peers.followers);
        self.expiry.follow_schedule(&peers.asked);
        if let Some(transition) = self.transition.as_mut() {
            transition.reschedule(peers.keepers_of(&self.subject.parametrizer));
        }
        if let Some(pending) = self.pending_transition.as_mut() {
            pending.keepers = peers.keepers_of(&self.subject.parametrizer);
        }
    }
}

/// The order in which the tables of the parametrizer that `node` schedules keep its keys.
fn declared_key_order(
    node: &ExecutionNode,
) -> error_stack::Result<BranchKeyOrder, BranchOwnershipError> {
    let schema = match &node.resolved_parametrization {
        Some(parametrization) => parametrization.schema(),
        None => None,
    };
    let Some(schema) = schema else {
        return Err(Report::new(BranchOwnershipError::UnresolvedKeySchema));
    };
    Ok(BranchKeyOrder::of(&schema.fields))
}

/// Whether newly installed partition owners start deciding immediately or stay staged until a
/// local entity swap passes its point of no return.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum PartitionInstallMode {
    /// Start deciding, publish holdings, and run maintenance immediately (used by full domain
    /// builds, planned partition moves, and rollback restores).
    Immediate,
    /// Keep newly built epoch or transition owners resting with their transitions unpublished and
    /// maintenance stopped until [`Runtime::commit_swapped_parametrizer_partitions`] runs.
    Swap,
}

impl Runtime {
    /// Apply a changed share before a scheduled owner resumes. A new owner has no local view yet;
    /// an existing owner publishes its removals after the registry has been persisted.
    ///
    /// An owner that rests for a move evicts nothing, also when it was built again meanwhile: the
    /// partition's next owner starts from a copy that names every branch here. If the move is given
    /// up, the next maintenance pass trims to the new share.
    pub(super) fn enforce_installed_partition_limit(
        &self,
        owner: &mut ParametrizerPartition,
        service: Option<&Arc<ParametrizerPartitionService>>,
    ) -> error_stack::Result<(), BranchOwnershipError> {
        if owner.has_successor
            || owner.swap_pending
            || OwnershipHandoffFreezeState::of_unit(self, partition_key(&owner.subject)).is_copied()
        {
            return Ok(());
        }
        let Some(publication) = owner.trim_to_limit(None) else {
            return Ok(());
        };
        if service.is_some() {
            for change in &publication.changes {
                if change.kind == BranchDecisionKind::Remove
                    && let Ok(Some(key)) = BranchKey::from_remote_key(change.key.clone())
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
        // The nodes that follow this owner need its decisions even when a later owner's registry
        // stays stored.
        let (RegistrySave::Stored | RegistrySave::Superseded) =
            self.persist_partition_registry(owner)?;
        if let Some(service) = service {
            service.publish(&publication, &self.former_views(service));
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
    pub(super) fn move_stale_partition_services(
        &self,
        domain: &DomainName,
        expected: &[DomainNodeUnitRef],
    ) {
        let mut stale = self
            .inner
            .parametrizer_partitions
            .all()
            .keys()
            .filter(|key| &key.entity.domain == domain && !expected.contains(key))
            .cloned()
            .collect::<Vec<_>>();
        stale.sort_unstable();
        for key in stale {
            self.set_partition_service_aside(&key);
        }
    }

    /// Makes `service` this node's service of its partition in place of any other, and wakes the
    /// questions that wait for a move to end: the next one goes to the owner this service names.
    /// It takes over what the view of `replaced`, the service it takes the place of, holds of the
    /// branches, and the followers of that one wake too, so that each finds this one.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a schedule or its rollback installs each partition unit's service once"
        )
    )]
    pub(super) fn install_partition_service(&self, service: &Arc<ParametrizerPartitionService>) {
        if let Some(replaced) = self
            .inner
            .parametrizer_partitions
            .insert(partition_key(&service.subject), service.clone())
            && !Arc::ptr_eq(&replaced, service)
        {
            service.take_over_relay_parts_from(&replaced);
        }
        service.parametrizer_changes.announce_rescan();
        self.announce_partition_services();
    }

    /// Takes this node's service of the partition `key` out of its place, and wakes the questions
    /// that wait for a move to end: this node no longer answers for the partition.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a schedule, a stop or a rollback withdraws one installed partition service"
        )
    )]
    pub(super) fn withdraw_partition_service(
        &self,
        key: &DomainNodeUnitRef,
    ) -> Option<Arc<ParametrizerPartitionService>> {
        let service = self.inner.parametrizer_partitions.remove(key)?;
        service.parametrizer_changes.announce_rescan();
        self.announce_partition_services();
        Some(service)
    }

    /// Announces, here and to every node that waits for it, that this node answers for a partition
    /// through another service, or no longer does, or that its partitions left a count change and
    /// ask no other one for a key any more.
    pub(super) fn announce_partition_services(&self) {
        self.inner
            .handoff_releases
            .announce(HandoffRelease::ServicesChanged);
    }

    /// Builds the owner of `partition`, which goes on from `former`, the partition's owner in the
    /// epoch before on this node, or else from the stored registry.
    ///
    /// A key the stored registry names although another partition decides about it is left out, as if
    /// this one had stored a registry after it forgot the key. While the partition count changes, the
    /// owner then takes the key over from that partition as every other one its catalog names.
    ///
    /// `clock` is the domain's. An owner that goes on from a stored registry notes that registry's
    /// revision and the time it begins at, by which other nodes tell the branches it never knew.
    fn build_partition_owner(
        &self,
        partition: &ScheduledPartition<'_>,
        peers: &ScheduledPeers,
        clock: &DomainClockLifecycle,
        former: Option<&ParametrizerPartition>,
        stage_for_swap: bool,
    ) -> error_stack::Result<ParametrizerPartition, BranchOwnershipError> {
        let subject = &partition.subject;
        let placement = self
            .run_state_placement_for_unit(
                &subject.domain,
                RuntimeStateKind::BranchLru,
                ModelKind::Parametrizer,
                &partition.node.identifier,
                subject.unit,
                None,
            )
            .change_context(BranchOwnershipError::StatePlacement)?;
        let mut owner = ParametrizerPartition::new(
            subject.clone(),
            partition.limit,
            partition.ttl,
            peers.followers.clone(),
            partition.order.clone(),
            placement.checkpoint_lineage.clone(),
        );
        owner.start.at = match clock.execution_snapshot() {
            Ok(snapshot) => Some(snapshot.now()),
            // The domain does not run here now, so nothing tells its time.
            Err(_) => None,
        };
        owner.expiry.follow_schedule(&peers.asked);
        owner.attach_held_memory(
            &self
                .unit_memory(&placement.unit_ref())
                .line(nervix_models::HeldMemoryHolder::Branches),
        );
        let restored = self
            .restorable_branch_lru_snapshot(&placement)
            .change_context(BranchOwnershipError::Restore)?;
        // Only an owner that goes on from the count before saw this change begin.
        let saw_change_begin = former.is_some();
        // The transition that the owner's own checkpoints of the registry are going to name.
        let transition = partition
            .transition
            .as_ref()
            .map(|transition| transition.epoch);
        if let Some(former) = former {
            Self::copy_former_partition_branches(&mut owner, former, transition)?;
            if let Some(restored) = restored {
                self.release_restored_branch_lru_snapshot(restored);
            }
        } else if let Some(restored) = restored {
            let lsm = restored.lsm();
            let StoredLifecycle {
                mut branches,
                transition: stored_during,
            } = restored
                .stored()
                .change_context(BranchOwnershipError::Restore)?;
            let named = branches.len();
            branches
                .retain(|branch| !partition.has_moved_away(&branch.lifetime.key, stored_during));
            let moved_away = named
                .checked_sub(branches.len())
                .assured("retaining some of the branches leaves no more than there were");
            let mut dropped_given = false;
            for branch in &branches {
                let BranchSnapshotEntry {
                    key,
                    last_ingestion,
                    incarnation,
                    wasm,
                    claimed_in,
                } = &branch.lifetime;
                let key = key
                    .clone()
                    .ok_or_else(|| Report::new(BranchOwnershipError::Restore))?;
                let Some(key) = owner.table.ordered(key) else {
                    return Err(Report::new(BranchOwnershipError::Restore));
                };
                owner.restore_entry(
                    key,
                    *last_ingestion,
                    *incarnation,
                    wasm.clone(),
                    *claimed_in,
                );
            }
            owner.finish_restore(lsm);
            owner.start.revision = lsm;
            owner.last_persisted_lsm = lsm;
            if let Some(unit) = partition.transition.as_ref() {
                let current_units = unit.current.units();
                for branch in branches {
                    let Some(entry) = branch.given else {
                        continue;
                    };
                    let Some(key) = branch.lifetime.key else {
                        continue;
                    };
                    let valid = current_units.contains(&entry.claimant)
                        && unit.misplaces(&Some(key.clone()))
                        && !(unit.current.is_inherited() && unit.shows_place_here(&key));
                    if valid {
                        owner.table.release(&key);
                        owner.table.stage_given(&key, entry);
                    } else {
                        dropped_given = true;
                    }
                }
            }
            if moved_away > 0 || stored_during != transition || dropped_given {
                // The owner's next save stores what its registry says now.
                owner.renew_registry();
            }
            if moved_away > 0 {
                tracing::info!(
                    domain = subject.domain.as_str(),
                    parametrizer = subject.parametrizer.as_str(),
                    unit = ?subject.unit,
                    branches = moved_away,
                    "left out branches that had moved to other partitions before the node stopped"
                );
            }
            owner.table.version = owner.registry.version();
            self.release_restored_branch_lru_snapshot(restored);
        }
        self.attach_partition_transition(
            &mut owner,
            partition,
            peers,
            former,
            saw_change_begin,
            stage_for_swap,
        );
        self.enforce_installed_partition_limit(&mut owner, None)?;
        self.register_branch_lifecycle_metrics(&subject.domain, Some(&subject.parametrizer));
        for key in owner.active_branches() {
            self.observe_owned_branch_created(
                &subject.domain,
                &subject.parametrizer,
                subject.unit,
                key,
            );
        }
        Ok(owner)
    }

    /// Attaches or stages the partition's transition on `owner`, carrying in-flight claims from
    /// `former` when this owner continues an existing partition across an epoch change.
    fn attach_partition_transition(
        &self,
        owner: &mut ParametrizerPartition,
        partition: &ScheduledPartition<'_>,
        peers: &ScheduledPeers,
        former: Option<&ParametrizerPartition>,
        saw_change_begin: bool,
        stage_for_swap: bool,
    ) {
        let subject = &partition.subject;
        if stage_for_swap {
            owner.swap_pending = true;
            if let Some(unit) = partition.transition.clone() {
                let carried_catalog_done = match former {
                    Some(former) => owner.stage_claims_from(former, &unit),
                    None => false,
                };
                owner.pending_transition = Some(transition::PendingOwnerTransition {
                    keepers: peers.keepers_of(&subject.parametrizer),
                    resumed: !saw_change_begin,
                    unit,
                    carried_catalog_done,
                });
            }
            return;
        }
        if owner.transition.is_none()
            && let Some(unit) = partition.transition.clone()
        {
            let begun = OwnerTransition::begin_with_given(
                self,
                subject,
                unit,
                peers.keepers_of(&subject.parametrizer),
                &owner.registry,
                owner.table.take_staged_given(),
            );
            owner.transition = Some(if saw_change_begin {
                begun
            } else {
                begun.resumed()
            });
        }
        if let Some(former) = former {
            owner.continue_claims(former);
        }
        if owner.transition.is_some() {
            owner.pin_given_away();
        }
    }

    /// Copies the live branch registry entries from `former` into `owner` when continuing an
    /// existing partition across a partition-count epoch change.
    fn copy_former_partition_branches(
        owner: &mut ParametrizerPartition,
        former: &ParametrizerPartition,
        transition: Option<PartitionEpochNumber>,
    ) -> error_stack::Result<(), BranchOwnershipError> {
        for BranchSnapshotEntry {
            key,
            last_ingestion,
            incarnation,
            wasm,
            claimed_in,
        } in former
            .registry
            .snapshot_entries_with(nervix_models::BranchWasmStates::clone)
        {
            let Some(key) = owner.table.ordered(key) else {
                return Err(Report::new(BranchOwnershipError::Restore));
            };
            owner.restore_entry(key, last_ingestion, incarnation, wasm, claimed_in);
        }
        owner.finish_restore(former.registry.version());
        // It goes on with everything the former owner knew, as if that one went on itself.
        owner.start = former.start;
        owner.must_persist_lsm = former.must_persist_lsm;
        if former.transition_epoch() != transition {
            owner.renew_registry();
        }
        owner.table.version = owner.registry.version();
        Ok(())
    }

    /// Installs this node's service of `partition` in place of the one it has: the scheduled owner
    /// itself where the partition runs, and a view of its table elsewhere. A service that goes on
    /// under the same owner stays, and a claim under way there delays nothing.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a committed schedule installs each partition unit once"
        )
    )]
    async fn install_scheduled_partition(
        &self,
        partition: &ScheduledPartition<'_>,
        peers: &ScheduledPeers,
        local_node_id: &ClusterNodeName,
        mode: PartitionInstallMode,
    ) -> error_stack::Result<(), BranchOwnershipError> {
        let service_key = partition_key(&partition.subject);
        let runs_here = partition.runs_on(local_node_id);
        // The clock outlives its generations, so a partition installed while the domain starts
        // counts by the generation that starts.
        let clock = self
            .domain_clock_lifecycle(&partition.subject.domain)
            .change_context(BranchOwnershipError::Clock)?;
        let existing = self.inner.parametrizer_partitions.get(&service_key);
        // A new epoch can be prepared before the old owner's next checkpoint. Hold the old owner's
        // lock across building the successor so no late-switching node can place a new branch or
        // trigger eviction after the successor carries over its current lifetime/origin metadata,
        // LRU order, and owed forgets.
        let mut former = None;
        let replaces_epoch = existing
            .as_ref()
            .is_some_and(|existing| existing.subject != partition.subject);
        // Held until the next service is installed, so that no claim ends in an owner that no
        // longer decides.
        let mut _claiming = None;
        if let Some(existing) = &existing {
            let goes_on = existing.stands_for(&partition.subject, &partition.owner);
            if goes_on {
                // A claim under way ends in this same owner, which it reads anew at each step. The
                // turn to claim lasts for as long as the partition that holds the key cannot be
                // reached, and the rest of the schedule must not wait for that.
                let mut current = existing.owner.lock().await;
                if runs_here && let Some(current) = current.as_mut() {
                    current.limit = partition.limit;
                    current.ttl = partition.ttl;
                    current.forget_wasm_records_except(&partition.wasm_processors);
                    // An ingress node can keep using an existing branch without another place
                    // request. Keep its publication subscription across a revision that leaves this
                    // owner in place.
                    current.reschedule(peers);
                    return self.enforce_installed_partition_limit(current, Some(existing));
                }
                if !runs_here && current.is_none() {
                    return Ok(());
                }
            }
            _claiming = Some(existing.claims.lock().await);
            let current = existing.owner.lock().await;
            if replaces_epoch {
                if existing.scheduled_owner == partition.owner {
                    former = Some(current);
                }
            } else {
                if let Some(current) = current.as_ref() {
                    for key in current.active_branches() {
                        self.observe_owned_branch_removed(
                            &current.subject.domain,
                            &current.subject.parametrizer,
                            key,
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
                drop(existing.forget_request.lock().take());
            }
        }
        let stage_for_swap = mode == PartitionInstallMode::Swap
            && (replaces_epoch || partition.transition.is_some());
        let owner = if runs_here {
            let mut owner = self.build_partition_owner(
                partition,
                peers,
                &clock,
                former.as_deref().and_then(Option::as_ref),
                stage_for_swap,
            )?;
            owner.forget_wasm_records_except(&partition.wasm_processors);
            if replaces_epoch {
                owner.awaiting_activation = true;
            }
            Some(owner)
        } else {
            None
        };
        if let Some(existing) = &existing
            && replaces_epoch
        {
            // Another node may still run the previous schedule while this one prepares the next. Its
            // old entry points need this exact epoch's owner and table until cluster activation,
            // which ends every service set aside. So this one is set aside only now that the next
            // is sure to take its place: one that stays in service must not end then.
            self.inner.previous_parametrizer_partitions.insert(
                (service_key.clone(), existing.subject.epoch),
                existing.clone(),
            );
        }
        let transition = UnitPartitionTransition::of(partition.node, partition.subject.unit);
        let changes = self.parametrizer_branch_changes(
            &partition.subject.domain,
            &partition.subject.parametrizer,
        );
        let service = ParametrizerPartitionService::new(
            partition.subject.clone(),
            owner,
            partition.owner.clone(),
            partition.order.clone(),
            self.next_branch_place_request(),
            clock,
            ServiceOrigin {
                partitioning: partition.partitioning,
                former: self.views_before(&partition.subject, transition.as_ref()),
                transition,
                replaced: existing.as_deref(),
                freeze: OwnershipHandoffFreezeState::of_unit(self, service_key),
                parametrizer_changes: changes,
            },
        );
        if let Some(mut former) = former
            && let Some(former) = former.as_mut()
        {
            // The next owner is sure to take its place by now: rest the former owner, mirror
            // activity reports to the successor, and let only the successor persist the registry.
            former.has_successor = true;
            former.successor = Some(service.clone());
        }
        if let Some(transition) =
            UnitPartitionTransition::of(partition.node, partition.subject.unit)
        {
            // What this node knew of the same partition under another owner still holds.
            let former = existing
                .as_deref()
                .filter(|existing| existing.subject == partition.subject);
            self.note_departures(&service, transition, former);
        }
        self.install_partition_service(&service);
        if !(runs_here && stage_for_swap) {
            self.start_parametrizer_partition_tasks(&service, runs_here);
        }
        Ok(())
    }

    /// Commits every partition owner of `domain` staged by [`PartitionInstallMode::Swap`]: ends
    /// its swap hold, publishes any pending transition holdings, starts its maintenance task, and
    /// wakes any caller waiting on [`HandoffRelease::HoldEnded`].
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a committed entity swap activates its staged partition owners once"
        )
    )]
    pub(in crate::runtime) async fn commit_swapped_parametrizer_partitions(
        &self,
        domain: &DomainName,
    ) {
        let services = self
            .inner
            .parametrizer_partitions
            .all()
            .iter()
            .filter(|(key, _)| &key.entity.domain == domain)
            .map(|(_, service)| service.clone())
            .collect::<Vec<_>>();
        let mut committed_any = false;
        for service in services {
            nervix_primitives::task::consume_budget().await;
            let committed = {
                let mut guard = service.owner.lock().await;
                if let Some(owner) = guard.as_mut()
                    && owner.swap_pending
                {
                    owner.swap_pending = false;
                    if let Some(pending) = owner.pending_transition.take() {
                        let mut begun = OwnerTransition::begin_with_given(
                            self,
                            &owner.subject,
                            pending.unit,
                            pending.keepers,
                            &owner.registry,
                            owner.table.take_staged_given(),
                        );
                        if pending.carried_catalog_done {
                            begun.mark_inherited_catalogs_finished();
                        }
                        owner.transition = Some(if pending.resumed {
                            begun.resumed()
                        } else {
                            begun
                        });
                        owner.pin_given_away();
                    }
                    true
                } else {
                    false
                }
            };
            if committed {
                committed_any = true;
                if service.maintenance.lock().is_none() {
                    self.start_parametrizer_partition_tasks(&service, true);
                }
            }
        }
        if committed_any {
            self.inner
                .handoff_releases
                .announce(HandoffRelease::HoldEnded);
        }
    }

    /// Installs this node's service of every partition that `revision` schedules, staging new
    /// epoch or transition owners until [`Self::commit_swapped_parametrizer_partitions`] runs.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "an entity swap stages its partition services once before committing"
        )
    )]
    pub(in crate::runtime) async fn install_parametrizer_partitions_staged(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
        local_node_id: &ClusterNodeName,
    ) -> error_stack::Result<(), BranchOwnershipError> {
        self.install_parametrizer_partitions_with_mode(
            domain,
            revision,
            local_node_id,
            &BTreeSet::new(),
            PartitionInstallMode::Swap,
        )
        .await
    }

    /// Installs this node's service of every partition that `revision` schedules.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a committed schedule installs its partition services once"
        )
    )]
    pub(in crate::runtime) async fn install_parametrizer_partitions(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
        local_node_id: &ClusterNodeName,
    ) -> error_stack::Result<(), BranchOwnershipError> {
        self.install_parametrizer_partitions_with_mode(
            domain,
            revision,
            local_node_id,
            &BTreeSet::new(),
            PartitionInstallMode::Immediate,
        )
        .await
    }

    /// Installs this node's service of every partition that `revision` schedules, except those in
    /// `kept`: their services stay as they are.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a committed schedule installs its partition services once"
        )
    )]
    pub(in crate::runtime) async fn install_parametrizer_partitions_except(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
        local_node_id: &ClusterNodeName,
        kept: &BTreeSet<DomainNodeUnitRef>,
    ) -> error_stack::Result<(), BranchOwnershipError> {
        self.install_parametrizer_partitions_with_mode(
            domain,
            revision,
            local_node_id,
            kept,
            PartitionInstallMode::Immediate,
        )
        .await
    }

    async fn install_parametrizer_partitions_with_mode(
        &self,
        domain: &DomainName,
        revision: &ExecutionRevision,
        local_node_id: &ClusterNodeName,
        kept: &BTreeSet<DomainNodeUnitRef>,
        mode: PartitionInstallMode,
    ) -> error_stack::Result<(), BranchOwnershipError> {
        let peers = ScheduledPeers::of(revision, local_node_id);
        let mut expected = Vec::new();
        for partition in ScheduledPartition::all_of(revision)? {
            nervix_primitives::task::consume_budget().await;
            let key = partition_key(&partition.subject);
            if !kept.contains(&key) {
                self.install_scheduled_partition(&partition, &peers, local_node_id, mode)
                    .await?;
            }
            expected.push(key);
        }
        self.move_stale_partition_services(domain, &expected);
        Ok(())
    }

    /// The partitions whose service on this node names another owner than `revision` does, in the
    /// epoch that `revision` runs. Those are the partitions a revision moves before this node
    /// applies it, and the ones a later revision moved already while this node still runs
    /// `revision`.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "each application of a committed schedule compares its partition owners once"
        )
    )]
    pub(in crate::runtime) fn partitions_owned_otherwise_than_in(
        &self,
        revision: &ExecutionRevision,
    ) -> BTreeSet<DomainNodeUnitRef> {
        let mut partitions = BTreeSet::new();
        for node in revision.nodes.values() {
            let Some(declaration) = &node.parametrizer else {
                continue;
            };
            let epoch = match revision.partition_epochs.get(&declaration.name) {
                Some(epoch) => epoch.number,
                None => PartitionEpochNumber::FIRST,
            };
            for unit in node.units.keys().copied() {
                let subject = BranchPartitionSubject {
                    domain: revision.domain.clone(),
                    parametrizer: declaration.name.clone(),
                    unit,
                    epoch,
                };
                if let Some(installed) = self.installed_service_of_epoch(&subject)
                    && let Some(owner) = node.unit_execution_node(unit)
                    && installed.scheduled_owner != *owner
                {
                    partitions.insert(partition_key(&subject));
                }
            }
        }
        partitions
    }

    /// Installs the next service of every partition that `plan` moves, before this node changes
    /// anything else for the plan. Returns why that failed, for each domain where it did.
    ///
    /// The owner of such a partition has decided nothing since the move copied it, so input that
    /// asks for the partition waits for this installation. The rest of the plan can wait for that
    /// very input: to end an ingestor or a processor, to fence a relay, or to stop a domain it
    /// rebuilds. A node also changes its domains one after another, and none after one that cannot
    /// take its change. The partitions of the others don't wait for that either.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "each application of a committed schedule installs the partitions it moves \
                      once"
        )
    )]
    pub(in crate::runtime) async fn install_partitions_moved_by(
        &self,
        plan: &PlannedClusterRevision,
        local_node_id: &ClusterNodeName,
    ) -> BTreeMap<DomainName, Report<RuntimeError>> {
        let mut failures = BTreeMap::new();
        for (domain, change) in &plan.domains {
            nervix_primitives::task::consume_budget().await;
            let installed = self
                .install_moved_partitions(&change.revision, local_node_id)
                .await;
            if let Err(failure) = installed {
                failures
                    .insert(domain.clone(), failure)
                    .discarded("a plan names each domain once, so this replaces no failure");
            }
        }
        failures
    }

    /// The revision that this node's execution of `domain` runs, if the domain's committed
    /// lifecycle lets that execution go on: the domain is not stopped, and did not start again
    /// since the execution was installed.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "each application of a committed schedule installs the partitions it moves \
                      once"
        )
    )]
    fn revision_that_goes_on(&self, domain: &DomainName) -> Option<Arc<ExecutionRevision>> {
        let state = self.inner.domains.get(domain)?;
        let committed = StandingExecution::committed(&state);
        drop(state);
        let execution = self.inner.executions.get(domain)?;
        if committed.passive_only || StandingExecution::of(&execution) != committed {
            return None;
        }
        Some(execution.revision.clone())
    }

    /// Installs the next service of every partition that `revision` moves in a domain whose
    /// execution goes on. A domain that stops or starts again gets its services with its next
    /// execution.
    ///
    /// A partition whose keys the revision declares anew stays with the rest of it, because the
    /// running execution still asks for keys of the previous declaration. Such a change drains the
    /// domain before it commits, so no input waits for the partition.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "each application of a committed schedule installs the partitions it moves \
                      once"
        )
    )]
    pub(in crate::runtime) async fn install_moved_partitions(
        &self,
        revision: &ExecutionRevision,
        local_node_id: &ClusterNodeName,
    ) -> error_stack::Result<(), RuntimeError> {
        let moved = self.partitions_owned_otherwise_than_in(revision);
        if moved.is_empty() {
            return Ok(());
        }
        let Some(running) = self.revision_that_goes_on(&revision.domain) else {
            return Ok(());
        };
        let partitions = ScheduledPartition::all_of(revision)
            .change_context_lazy(|| RuntimeError::build_domain_execution(&revision.domain))?;
        let peers = ScheduledPeers::of(revision, local_node_id);
        let mut outcome = Ok(());
        for partition in &partitions {
            nervix_primitives::task::consume_budget().await;
            if !moved.contains(&partition_key(&partition.subject))
                || !partition.has_the_keys_of(&running)
            {
                continue;
            }
            outcome = self
                .install_moved_partition(partition, revision, &peers, local_node_id)
                .await;
            if outcome.is_err() {
                break;
            }
        }
        outcome
    }

    /// Gives one partition that `revision` moves its next service on this node, or leaves the
    /// partition as it is when that fails.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "each application of a committed schedule installs the partitions it moves \
                      once"
        )
    )]
    async fn install_moved_partition(
        &self,
        partition: &ScheduledPartition<'_>,
        revision: &ExecutionRevision,
        peers: &ScheduledPeers,
        local_node_id: &ClusterNodeName,
    ) -> error_stack::Result<(), RuntimeError> {
        let key = partition_key(&partition.subject);
        let identity = self.state_assignment_for_unit(&key).load_full();
        self.install_state_identity_for_unit(
            revision,
            &partition.node.identity,
            partition.subject.unit,
        );
        let installed = match self.activate_moved_partition(partition, revision, local_node_id) {
            Ok(()) => self
                .install_scheduled_partition(
                    partition,
                    peers,
                    local_node_id,
                    PartitionInstallMode::Immediate,
                )
                .await
                .change_context_lazy(|| RuntimeError::build_domain_execution(&revision.domain)),
            Err(error) => Err(error),
        };
        if installed.is_err() {
            self.restore_unit_state_assignment(&key, identity);
        }
        installed
    }

    /// Makes the registry that a move or a forced recovery left on this node the one its next
    /// service of `partition` starts from. An owner that started without it would publish an empty
    /// table, and its followers would drop branches that live.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "each application of a committed schedule installs the partitions it moves \
                      once"
        )
    )]
    fn activate_moved_partition(
        &self,
        partition: &ScheduledPartition<'_>,
        revision: &ExecutionRevision,
        local_node_id: &ClusterNodeName,
    ) -> error_stack::Result<(), RuntimeError> {
        let build = || RuntimeError::build_domain_execution(&revision.domain);
        let node = partition.node;
        let unit = partition.subject.unit;
        let runs_here = partition.runs_on(local_node_id);
        if runs_here {
            self.activate_prepared_forced_ownership_recovery_unit(
                revision,
                node,
                unit,
                local_node_id,
                true,
            )
            .change_context_lazy(|| ExecutionBuildError::ActivateForcedRecoveryState {
                node: node.identity(),
            })
            .change_context_lazy(build)?;
        }
        self.activate_prepared_ownership_handoff_unit(
            revision,
            node,
            unit,
            local_node_id,
            runs_here,
        )
        .change_context_lazy(|| ExecutionBuildError::ActivateHandoffState {
            node: node.identity(),
        })
        .change_context_lazy(build)
    }
}

#[cfg(test)]
#[path = "install_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "install_shuttle_tests.rs"]
mod shuttle_tests;
