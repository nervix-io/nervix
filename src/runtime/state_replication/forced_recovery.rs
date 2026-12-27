//! Forced ownership recovery of a unit whose owner was lost.
//!
//! Layer: data plane.
//! - **Owns.** Choosing the newest surviving copy of each of the unit's states among this node and
//!   the unit's other replicas, holding it in this node's store, which of the unit's branches it
//!   leaves to the partitions they were moving from, and staging the preparation that activation
//!   switches the unit to.
//! - **Depends on.** The schedule the recovery was planned under, the parametrizer's partition
//!   change it carries, the checkpoint transfer and the state store's held copies.
//! - **Must not know.** Plexus parsing, schedule planning or external connector configuration.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a forced recovery installs the placement generation it prepares once"
    )
)]

use super::*;
use crate::runtime::{
    partition_claims::UnitPartitionTransition, state_checkpoint_transfer::CheckpointTransferError,
};

/// The unit a forced ownership recovery prepares on this node: its scheduled node, and the replicas
/// the recovery reads the unit's state from.
struct ForcedRecoveryTarget {
    scheduled: ExecutionNode,
    recovery_sources: Vec<ClusterNodeName>,
}

/// The copies and reset causes chosen before a forced recovery is durably staged.
#[derive(Default)]
struct ForcedRecoverySelection {
    checkpoints: Vec<(RuntimeStatePlacement, HeldCopy)>,
    resets: BTreeMap<OwnershipStateComponent, OwnershipStateResetCause>,
}

#[derive(Debug)]
pub(super) enum RecoveryCandidateCopy {
    Held(HeldCopy),
    Unavailable,
    Invalid,
}

impl Runtime {
    pub(crate) fn forced_recovery_is_committed(
        request: &nervix_interconnect::PrepareForcedOwnershipRecoveryRequest,
        revision: &ExecutionRevision,
    ) -> bool {
        let moved = NodeUnitRef::new(request.entity.clone(), request.unit);
        let Some(node) = revision.nodes.get(&request.entity) else {
            return false;
        };
        let Some(unit) = node.units.get(&request.unit) else {
            return false;
        };
        let Some(transition) = unit.ownership_transition.as_ref() else {
            return false;
        };
        unit.primary_node.as_ref() == Some(&request.destination)
            && transition.id == request.operation_id
            && transition.source == request.source
            && transition.destination == request.destination
            && revision.ownership_target(&moved) == request.target_schedule_fingerprint
    }

    /// Once this node has applied an entry from `applied_term`, no earlier leader term can commit
    /// an unpublished forced-recovery preparation any more. Fence every earlier term and discard
    /// its uncommitted acknowledgement holds while leaving holds of `applied_term` untouched.
    pub(crate) async fn reconcile_forced_recovery_acknowledgement_holds_for_applied_term(
        &self,
        applied_term: u64,
        revision_plan: &PlannedClusterRevision,
    ) -> OwnershipHandoffResult<usize> {
        self.reconcile_forced_recovery_holds(None, applied_term, revision_plan)
            .await
    }

    /// After the new leader's barrier, an old leader cannot commit an unpublished preparation.
    /// Keep an exact committed move until this node applies it, and keep this leader's own
    /// preparation only while its original schedule is still current.
    #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
    pub(crate) async fn reconcile_forced_recovery_acknowledgement_holds(
        &self,
        authority: &CoordinationIdentity,
        leader_term: u64,
        revision_plan: &PlannedClusterRevision,
    ) -> OwnershipHandoffResult<usize> {
        self.reconcile_forced_recovery_holds(Some(authority), leader_term, revision_plan)
            .await
    }

    async fn reconcile_forced_recovery_holds(
        &self,
        authority: Option<&CoordinationIdentity>,
        leader_term: u64,
        revision_plan: &PlannedClusterRevision,
    ) -> OwnershipHandoffResult<usize> {
        // The leader's committed barrier settles every preceding term. Fence its delayed
        // requests before taking the pending snapshot, including requests still waiting for
        // an in-flight acknowledgement to finish.
        if let Some(prior_term) = leader_term.checked_sub(1) {
            let obsolete = (prior_term, u64::MAX);
            self.inner
                .rejected_forced_recovery_round
                .send_if_modified(|latest| {
                    if *latest >= obsolete {
                        false
                    } else {
                        *latest = obsolete;
                        true
                    }
                });
        }
        let mut pending = self
            .inner
            .replica_acknowledgement_gates
            .pending_recoveries();
        if let Some(store) = self.inner.state_store.as_deref() {
            // A newer round can replace the in-memory gate before it saves its own record.
            // Reconcile the older durable record too, or restart could restore it later.
            for (saved, _) in store
                .forced_recovery_acknowledgement_holds()
                .change_context(OwnershipHandoffError::Persistence)?
            {
                if !pending.contains(&saved) {
                    pending.push(saved);
                }
            }
        }
        let mut discarded = 0;
        for request in pending {
            let keep = match revision_plan.domains.get(&request.domain) {
                Some(change) => {
                    let moved = NodeUnitRef::new(request.entity.clone(), request.unit);
                    let source_still_owns =
                        if let Some(node) = change.revision.nodes.get(&request.entity) {
                            node.units.get(&request.unit).is_some_and(|unit| {
                                unit.primary_node.as_ref() == Some(&request.source)
                            })
                        } else {
                            false
                        };
                    let current_leader_match = match authority {
                        Some(authority) => {
                            request.round.leader_term == leader_term
                                && request.round.coordination.same_process_as(authority)
                        }
                        None => request.round.leader_term >= leader_term,
                    };
                    Self::forced_recovery_is_committed(&request, &change.revision)
                        || (current_leader_match
                            && source_still_owns
                            && change.revision.forced_recovery_base(&moved)
                                == request.base_schedule_fingerprint)
                }
                None => false,
            };
            if keep {
                continue;
            }
            self.discard_forced_recovery_preparation(request).await?;
            discarded += 1;
        }
        Ok(discarded)
    }

    /// Remove records for holds that the applied schedule ends before waking confirmations.
    /// Otherwise a later restart could restore an obsolete hold after the unit moves back.
    pub(in crate::runtime) fn resolve_installed_forced_recovery_holds(
        &self,
        revision: &ExecutionRevision,
    ) -> Result<(), Report<RuntimePersistenceError>> {
        let Some(store) = self.inner.state_store.as_deref() else {
            return Ok(());
        };
        for (request, _) in store.forced_recovery_acknowledgement_holds()? {
            if request.domain != revision.domain {
                continue;
            }
            let moved = NodeUnitRef::new(request.entity.clone(), request.unit);
            let still_preparing = if let Some(node) = revision.nodes.get(&request.entity) {
                node.units.get(&request.unit).is_some_and(|unit| {
                    unit.primary_node.as_ref() == Some(&request.source)
                        && revision.forced_recovery_base(&moved)
                            == request.base_schedule_fingerprint
                })
            } else {
                false
            };
            if !still_preparing {
                store.discard_forced_recovery_acknowledgement_hold(&request)?;
            }
        }
        Ok(())
    }

    /// A participant answers the coordinator only after its confirmation hold survives a process
    /// restart. Discard's rejected-round write shares the store barrier with this record write.
    async fn persist_forced_recovery_acknowledgement_hold(
        &self,
        request: &nervix_interconnect::PrepareForcedOwnershipRecoveryRequest,
        source_lineage: nervix_models::CheckpointLineage,
    ) -> OwnershipHandoffResult<()> {
        if let Some(store) = self.inner.state_store.as_ref() {
            let store = store.clone();
            let request = request.clone();
            let rejected = self.inner.rejected_forced_recovery_round.clone();
            let charge = self
                .executor()
                .charge_nothing(nervix_execution::MemoryClass::Bulk);
            let recorded = self
                .executor()
                .run_blocking(charge, move |_charge, cancellation| {
                    cancellation
                        .check()
                        .change_context(RuntimePersistenceError::Cancelled)?;
                    store.persist_forced_recovery_acknowledgement_hold(
                        &request,
                        source_lineage,
                        || {
                            *rejected.borrow()
                                >= super::preparation::forced_recovery_round_order(&request.round)
                        },
                    )
                })
                .await
                .change_context(RuntimePersistenceError::StorageExecution)
                .change_context(OwnershipHandoffError::Persistence)?
                .change_context(OwnershipHandoffError::Persistence)?;
            if !recorded {
                return Err(Report::new(OwnershipHandoffError::BudgetPassed)
                    .attach_printable("a newer hold superseded this recovery round"));
            }
        }
        if *self.inner.rejected_forced_recovery_round.borrow()
            >= super::preparation::forced_recovery_round_order(&request.round)
        {
            return Err(Report::new(OwnershipHandoffError::BudgetPassed)
                .attach_printable("the recovery round ended during hold persistence"));
        }
        Ok(())
    }

    /// Fence a source replica before a different node reads its saved copies for a forced
    /// takeover. The source can still save newer copies, but cannot confirm them to the former
    /// owner until the attempt is discarded or the new schedule is installed.
    pub(crate) async fn prepare_forced_recovery_source(
        &self,
        request: &nervix_interconnect::PrepareForcedOwnershipRecoveryRequest,
        deadline: Instant,
    ) -> OwnershipHandoffResult<()> {
        let unit_ref = NodeUnitRef::new(request.entity.clone(), request.unit);
        let scheduled = self
            .forced_recovery_node_until(
                &request.domain,
                &unit_ref,
                request.base_schedule_fingerprint,
                deadline,
            )
            .await
            .map_err(|error| error.change_context(OwnershipHandoffError::BudgetPassed))?;
        let dispatcher = self.inner.remote_dispatcher.load_full().ok_or_else(|| {
            OwnershipHandoffError::participant("local node identity is unavailable")
        })?;
        let local_node = dispatcher.local_node_id();
        let assigned = scheduled.units.get(&request.unit).ok_or_else(|| {
            OwnershipHandoffError::participant("scheduled source unit is unavailable")
        })?;
        if local_node == &request.source
            || local_node == &request.destination
            || assigned.primary_node.as_ref() != Some(&request.source)
            || !assigned.assigned_nodes.contains(local_node)
        {
            return Err(Report::new(OwnershipHandoffError::BudgetPassed)
                .attach_printable("the requested node is not a replica of the former owner"));
        }
        let key = DomainNodeUnitRef::new(request.entity.in_domain(&request.domain), request.unit);
        let source_lineage = match self.inner.checkpoint_lineages.get(&key) {
            Some(lineages) => lineages.of(UnitHistory::CommittedOwner).current(),
            None => nervix_models::CheckpointLineage::new(0),
        };
        self.inner
            .replica_acknowledgement_gates
            .begin(
                request,
                &self.inner.rejected_forced_recovery_round,
                source_lineage,
                deadline,
            )
            .await?;
        // Installation resolves the same gate and removes its durable hold. Keep its schedule
        // lock across the final base check and persistence so neither step can land after that
        // installation's cleanup.
        let installation = self.inner.schedule_application.lock().await;
        let valid = self.verify_local_forced_recovery_schedule(
            &request.domain,
            &unit_ref,
            request.base_schedule_fingerprint,
        );
        if let Err(error) = valid {
            drop(installation);
            self.discard_forced_recovery_source(request).await?;
            return Err(error.change_context(OwnershipHandoffError::BudgetPassed));
        }
        let persisted = self
            .persist_forced_recovery_acknowledgement_hold(request, source_lineage)
            .await;
        drop(installation);
        persisted
    }

    pub(crate) async fn discard_forced_recovery_source(
        &self,
        request: &nervix_interconnect::PrepareForcedOwnershipRecoveryRequest,
    ) -> OwnershipHandoffResult<()> {
        self.record_rejected_forced_recovery_round(&request.round);
        if let Some(store) = self.inner.state_store.as_ref() {
            let store = store.clone();
            let request = request.clone();
            let charge = self
                .executor()
                .charge_nothing(nervix_execution::MemoryClass::Bulk);
            self.executor()
                .run_blocking(charge, move |_charge, cancellation| {
                    cancellation
                        .check()
                        .change_context(RuntimePersistenceError::Cancelled)?;
                    store.discard_forced_recovery_acknowledgement_hold(&request)
                })
                .await
                .change_context(RuntimePersistenceError::StorageExecution)
                .change_context(OwnershipHandoffError::Persistence)?
                .change_context(OwnershipHandoffError::Persistence)?;
        }
        self.inner.replica_acknowledgement_gates.discard(request);
        Ok(())
    }

    pub(crate) async fn prepare_forced_ownership_recovery(
        &self,
        request: nervix_interconnect::PrepareForcedOwnershipRecoveryRequest,
        deadline: Instant,
    ) -> OwnershipHandoffResult<nervix_interconnect::ForcedOwnershipRecoveryPreparation> {
        let domain = &request.domain;
        let unit = request.unit;
        let target = match self.forced_recovery_target(&request, deadline).await {
            Ok(target) => target,
            Err(error) if error.current_context().is_budget_expiry() => return Err(error),
            // A changed local schedule or target identity proves only that this request is
            // obsolete, not that the unit's saved state is missing. Replan before publishing.
            Err(error) => return Err(error.change_context(OwnershipHandoffError::BudgetPassed)),
        };
        let ForcedRecoveryTarget {
            scheduled,
            recovery_sources,
        } = &target;
        let unit_ref = DomainNodeUnitRef::new(request.entity.in_domain(domain), unit);
        let source_lineage = match self.inner.checkpoint_lineages.get(&unit_ref) {
            Some(lineages) => lineages.of(UnitHistory::CommittedOwner).current(),
            None => nervix_models::CheckpointLineage::new(0),
        };
        // Close the unit's confirmation path before reading even its first lifecycle copy. The
        // selection may then safely span branch lists, branch state and a guest's own state.
        self.inner
            .replica_acknowledgement_gates
            .begin(
                &request,
                &self.inner.rejected_forced_recovery_round,
                source_lineage,
                deadline,
            )
            .await?;
        let mut selection = ForcedRecoverySelection::default();
        let lifecycle = self
            .prepare_forced_branch_lifecycle(
                &request,
                scheduled,
                recovery_sources,
                deadline,
                &mut selection,
            )
            .await?;

        for (component, state) in Self::global_recovery_state_components(scheduled) {
            nervix_primitives::task::consume_budget().await;
            let placement = self
                .owner_state_placement_for_unit(
                    domain,
                    state,
                    scheduled.kind(),
                    scheduled.identifier.clone(),
                    unit,
                    None,
                )
                .change_context_lazy(|| OwnershipHandoffError::StatePlacement {
                    kind: scheduled.kind(),
                    identifier: scheduled.identifier.clone(),
                })?;
            let recovered = self
                .forced_recovery_checkpoint(&placement, None, recovery_sources, deadline)
                .await?;
            match recovered.copy {
                Some(copy) => selection.checkpoints.push((placement, copy)),
                None => {
                    selection.resets.insert(component, recovered.reset_cause);
                    let empty = self.empty_ownership_handoff_snapshot(&placement)?;
                    selection.checkpoints.push((
                        placement.clone(),
                        self.held_prepared_snapshot(&placement, empty).await?,
                    ));
                }
            }
        }

        if let Some(lifecycle) = lifecycle {
            let branches = self
                .recovered_branches(
                    &request,
                    &target,
                    lifecycle,
                    deadline,
                    &mut selection.resets,
                )
                .await?;
            selection.checkpoints.extend(branches);
        }

        // No replica keeps these states, so only the lost owner held them and the recovery cannot
        // continue them, whatever it recovered of the others.
        for component in scheduled.unreplicated_states() {
            selection
                .resets
                .insert(component, OwnershipStateResetCause::NoReplica);
        }

        self.stage_forced_recovery_copies(
            &request,
            scheduled,
            selection.checkpoints,
            selection.resets,
            source_lineage,
        )
        .await
    }

    /// Recover the branch list first because it names the branch-state copies to select later.
    async fn prepare_forced_branch_lifecycle(
        &self,
        request: &nervix_interconnect::PrepareForcedOwnershipRecoveryRequest,
        scheduled: &ExecutionNode,
        recovery_sources: &[ClusterNodeName],
        deadline: Instant,
        selection: &mut ForcedRecoverySelection,
    ) -> OwnershipHandoffResult<Option<(RuntimeStatePlacement, HeldCopy)>> {
        if !scheduled.keeps(OwnershipStateComponent::BranchLifecycle) {
            return Ok(None);
        }
        let placement = self
            .owner_state_placement_for_unit(
                &request.domain,
                RuntimeStateKind::BranchLru,
                scheduled.kind(),
                scheduled.identifier.clone(),
                request.unit,
                None,
            )
            .change_context_lazy(|| OwnershipHandoffError::StatePlacement {
                kind: scheduled.kind(),
                identifier: scheduled.identifier.clone(),
            })?;
        let recovered = self
            .forced_recovery_checkpoint(&placement, None, recovery_sources, deadline)
            .await?;
        match recovered.copy {
            Some(copy) => Ok(Some((placement, copy))),
            None => {
                selection.resets.insert(
                    OwnershipStateComponent::BranchLifecycle,
                    recovered.reset_cause,
                );
                if let Some(component) = Self::branch_state_component(scheduled) {
                    selection
                        .resets
                        .insert(component, OwnershipStateResetCause::ExpiredBranchMetadata);
                }
                let empty = self.empty_ownership_handoff_snapshot(&placement)?;
                selection.checkpoints.push((
                    placement.clone(),
                    self.held_prepared_snapshot(&placement, empty).await?,
                ));
                Ok(None)
            }
        }
    }

    /// The copies to prepare of the unit's branches: `lifecycle`, which is the recovered list of
    /// them, and one copy of each branch it names. A state that a branch has to begin anew without
    /// is added to `resets`.
    ///
    /// While the parametrizer's partition count changes, the lost owner may have been taking a
    /// branch over from another unit. That one keeps the branch until every replica of this unit
    /// has it too. So a list that names such a branch without any of them having a copy goes on
    /// without it, and the new owner takes the branch over as if nobody had begun to. An empty copy
    /// in its place would pass for the branch's state, and the other unit would be asked to forget
    /// the good one.
    ///
    /// So would a copy that a node still has from an earlier time the unit had the branch, and a
    /// replica takes the list before it takes the copies. The list says which copy the lost owner
    /// took the branch over with, so an older one of the same state counts as none.
    async fn recovered_branches(
        &self,
        request: &nervix_interconnect::PrepareForcedOwnershipRecoveryRequest,
        target: &ForcedRecoveryTarget,
        lifecycle: (RuntimeStatePlacement, HeldCopy),
        deadline: Instant,
        resets: &mut BTreeMap<OwnershipStateComponent, OwnershipStateResetCause>,
    ) -> OwnershipHandoffResult<Vec<(RuntimeStatePlacement, HeldCopy)>> {
        let ForcedRecoveryTarget {
            scheduled,
            recovery_sources,
        } = target;
        let (list, copy) = lifecycle;
        // The list names the branches to recover, so it is read back whole.
        let (snapshot, charge) = self
            .read_prepared_copy(&list, &copy)
            .await
            .change_context(OwnershipHandoffError::Persistence)?;
        let StoredLifecycle {
            mut branches,
            transition: stored_during,
        } = StoredLifecycle::decode(&snapshot.payload)
            .map_err(|error| OwnershipHandoffError::state(error.to_string()))?;
        drop(snapshot);
        drop(charge);
        let Some((component, state)) = Self::replicated_branch_state(scheduled) else {
            return Ok(vec![(list, copy)]);
        };
        let transition = UnitPartitionTransition::of(scheduled, request.unit);

        let mut checkpoints = Vec::with_capacity(branches.len());
        for branch in &branches {
            nervix_primitives::task::consume_budget().await;
            let key = &branch.lifetime.key;
            let placement = self
                .owner_state_placement_for_unit(
                    &request.domain,
                    state,
                    scheduled.kind(),
                    scheduled.identifier.clone(),
                    request.unit,
                    key.clone(),
                )
                .change_context_lazy(|| OwnershipHandoffError::StatePlacement {
                    kind: scheduled.kind(),
                    identifier: scheduled.identifier.clone(),
                })?;
            let may_lie_elsewhere = transition
                .as_ref()
                .is_some_and(|transition| transition.may_lie_elsewhere(key));
            // Once no other unit can have the branch, the newest copy that is left is the best one,
            // whenever it was made.
            let oldest = match &branch.claimed_copy {
                Some(claimed) if may_lie_elsewhere && claimed.state == placement.state => {
                    Some(claimed.revision)
                }
                Some(_) | None => None,
            };
            let recovered = self
                .forced_recovery_checkpoint(&placement, oldest, recovery_sources, deadline)
                .await?;
            if let Some(copy) = recovered.copy {
                checkpoints.push((placement, copy));
                continue;
            }
            // A copy that exists and cannot be used may be one that the other unit was already
            // asked to forget its own for, so that loss is reported either way.
            if !may_lie_elsewhere
                || recovered.reset_cause != OwnershipStateResetCause::MissingCheckpoint
            {
                resets.entry(component).or_insert(recovered.reset_cause);
            }
            if !may_lie_elsewhere {
                let empty = self.empty_forced_branch_state_snapshot(&placement).await?;
                let held = self.held_prepared_snapshot(&placement, empty).await?;
                checkpoints.push((placement, held));
            }
        }

        let named = branches.len();
        // The copies stand in the order of the list, one for each branch that stays on it.
        let mut recovered = checkpoints.iter().peekable();
        branches.retain(|branch| {
            recovered
                .next_if(|(placement, _)| placement.branch_key == branch.lifetime.key)
                .is_some()
        });
        let copy = if branches.len() == named {
            copy
        } else {
            warn!(
                domain = request.domain.as_str(),
                kind = scheduled.kind().as_str(),
                name = scheduled.identifier.as_str(),
                unit = ?request.unit,
                named,
                recovered = branches.len(),
                "no surviving node has a copy of some branches this unit lists while its \
                 parametrizer's partition count changes, so the unit takes them over again from \
                 the units that still hold them, and a branch that no unit holds begins anew"
            );
            let shortened = StoredLifecycle {
                branches,
                transition: stored_during,
            };
            self.shortened_lifecycle(&list, &copy, &shortened).await?
        };
        checkpoints.push((list, copy));
        Ok(checkpoints)
    }

    /// Writes `shortened`, which names some of the branches `copy` names, as the list of a unit's
    /// branches that follows `copy`.
    ///
    /// It takes the next revision, because other nodes hold `copy` under its own. Two different
    /// lists of one revision would pass for a conflict in a later recovery, which trusts neither.
    /// The unit stored it in the partition transition it stored `copy` in: that decides which of
    /// the keys that are moving in the unit has claimed. It took the remaining branches over with
    /// the same copies.
    async fn shortened_lifecycle(
        &self,
        list: &RuntimeStatePlacement,
        copy: &HeldCopy,
        shortened: &StoredLifecycle,
    ) -> OwnershipHandoffResult<HeldCopy> {
        let store = self.inner.state_store.as_ref().ok_or_else(|| {
            OwnershipHandoffError::participant("this node has no state store to prepare into")
        })?;
        // The shorter list needs no more room than the whole one.
        let charge = self
            .inner
            .executor
            .reserve(MemoryClass::RestoreMetadata, copy.length().max(1))
            .await
            .change_context(OwnershipHandoffError::Persistence)?;
        let revision = copy.metadata().revision();
        let shortened = PersistedRuntimeStateEntry {
            lineage: revision.lineage,
            lsm: revision
                .lsm
                .checked_add(1)
                .assured("a unit saves the list of its branches fewer than 2^64 times"),
            payload: shortened
                .encode()
                .map_err(|error| OwnershipHandoffError::state(error.to_string()))?,
        };
        store
            .write_held_copy(list, shortened, charge)
            .await
            .change_context(OwnershipHandoffError::Persistence)
    }

    /// Stage `checkpoints`, the copies a forced recovery of `request` holds, as its preparation once
    /// each fits this node's restore pool and the unit's WASM guests are prepared, and report the
    /// states it reset.
    async fn stage_forced_recovery_copies(
        &self,
        request: &nervix_interconnect::PrepareForcedOwnershipRecoveryRequest,
        scheduled: &ExecutionNode,
        mut checkpoints: Vec<(RuntimeStatePlacement, HeldCopy)>,
        resets: BTreeMap<OwnershipStateComponent, OwnershipStateResetCause>,
        source_lineage: nervix_models::CheckpointLineage,
    ) -> OwnershipHandoffResult<nervix_interconnect::ForcedOwnershipRecoveryPreparation> {
        let domain = &request.domain;
        for (placement, copy) in &checkpoints {
            self.refuse_unrestorable_copy(placement, copy.length())?;
        }
        self.prepare_ownership_handoff_wasm_guests(domain, scheduled, &checkpoints)
            .await?;
        checkpoints.sort_by(|(left, _), (right, _)| {
            u8::from(left.state.kind())
                .cmp(&u8::from(right.state.kind()))
                .then_with(|| {
                    left.branch_key
                        .as_ref()
                        .map(BranchKey::as_str)
                        .cmp(&right.branch_key.as_ref().map(BranchKey::as_str))
                })
        });
        let entity_ref = request.entity.in_domain(domain);
        let transition = ForcedRuntimeStateRecoveryTransition::from_request(request, &entity_ref);
        // A failure to stage or sync the selection does not prove that the source state is
        // missing. Keep the old owner fenced and let the next scheduling pass try again.
        let installation = self.inner.schedule_application.lock().await;
        let valid = self.verify_local_forced_recovery_schedule(
            domain,
            &NodeUnitRef::new(request.entity.clone(), request.unit),
            request.base_schedule_fingerprint,
        );
        if let Err(error) = valid {
            drop(installation);
            self.discard_forced_recovery_preparation(request.clone())
                .await?;
            return Err(error.change_context(OwnershipHandoffError::BudgetPassed));
        }
        let staged =
            self.stage_forced_recovery_preparation(&request.round, &transition, checkpoints);
        staged.map_err(|error| error.change_context(OwnershipHandoffError::BudgetPassed))?;
        // Keep the installation lock until the durable hold is saved. Otherwise installation
        // could remove the hold between staging and persistence, and a later restart would
        // restore a hold for a recovery that has already finished.
        let persisted = self
            .persist_forced_recovery_acknowledgement_hold(request, source_lineage)
            .await;
        drop(installation);
        persisted.map_err(|error| error.change_context(OwnershipHandoffError::BudgetPassed))?;
        let resets = resets
            .into_iter()
            .map(|(component, cause)| OwnershipStateReset { component, cause })
            .collect::<Vec<_>>();
        Ok(nervix_interconnect::ForcedOwnershipRecoveryPreparation {
            state_recovery: if resets.is_empty() {
                OwnershipStateRecoveryOutcome::Unverified
            } else {
                OwnershipStateRecoveryOutcome::Reset
            },
            resets,
        })
    }

    /// Waits, within `deadline`, for the schedule `request` was made under, and confirms that it
    /// still assigns the request's unit to the lost owner and that the recovery reached its
    /// destination, this node. Returns the unit's scheduled node and the replicas, neither the
    /// lost owner nor this node, that the recovery reads the unit's state from.
    async fn forced_recovery_target(
        &self,
        request: &nervix_interconnect::PrepareForcedOwnershipRecoveryRequest,
        deadline: Instant,
    ) -> OwnershipHandoffResult<ForcedRecoveryTarget> {
        let source = &request.source;
        let destination = &request.destination;
        let entity = &request.entity;
        let unit = request.unit;
        let scheduled = self
            .forced_recovery_node_until(
                &request.domain,
                &NodeUnitRef::new(entity.clone(), unit),
                request.base_schedule_fingerprint,
                deadline,
            )
            .await?;
        if scheduled
            .units
            .get(&unit)
            .and_then(|placement| placement.primary_node.as_ref())
            != Some(source)
        {
            return Err(OwnershipHandoffError::participant(format!(
                "{} '{}' is no longer assigned to lost owner '{}'",
                entity.kind.as_str(),
                entity.identifier.as_str(),
                source
            )));
        }
        let dispatcher = self.inner.remote_dispatcher.load_full().ok_or_else(|| {
            OwnershipHandoffError::participant("local node identity is unavailable")
        })?;
        let local_node = dispatcher.local_node_id();
        if local_node != destination {
            return Err(OwnershipHandoffError::participant(format!(
                "forced ownership recovery targets node '{destination}' but reached '{local_node}'"
            )));
        }
        let recovery_sources = scheduled
            .units
            .get(&unit)
            .ok_or_else(|| OwnershipHandoffError::participant("scheduled unit is unavailable"))?
            .assigned_nodes
            .iter()
            .filter(|node| *node != source && *node != destination)
            .cloned()
            .collect::<Vec<_>>();
        Ok(ForcedRecoveryTarget {
            scheduled,
            recovery_sources,
        })
    }

    /// The states `scheduled` keeps of a whole unit that a replica keeps a copy of, each with the
    /// runtime state kind it is stored as. The branch lifecycle is recovered before them and each
    /// branch's state after them, because the lifecycle names the branches.
    pub(super) fn global_recovery_state_components(
        scheduled: &ExecutionNode,
    ) -> Vec<(OwnershipStateComponent, RuntimeStateKind)> {
        let mut components = Vec::new();
        for (component, state) in Self::replicated_states(scheduled) {
            if state == RuntimeStateKind::BranchLru || state.is_branch_local() {
                continue;
            }
            components.push((component, state));
        }
        components
    }

    fn branch_state_component(scheduled: &ExecutionNode) -> Option<OwnershipStateComponent> {
        Self::replicated_branch_state(scheduled).map(|(component, _)| component)
    }

    pub(super) async fn empty_forced_branch_state_snapshot(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> OwnershipHandoffResult<PersistedRuntimeStateEntry> {
        match placement.state.kind() {
            RuntimeStateKind::Deduplicator => {
                ReplicatedDeduplicatorState::new(placement.clone(), None)
                    .change_context(OwnershipHandoffError::Persistence)?
                    .latest_snapshot()
                    .change_context(OwnershipHandoffError::Persistence)
            }
            RuntimeStateKind::WindowProcessor => {
                ReplicatedWindowProcessorState::new(placement.clone(), None)
                    .latest_snapshot(&self.inner.executor)
                    .await
                    .change_context(OwnershipHandoffError::Persistence)
            }
            RuntimeStateKind::Correlator => self.empty_ownership_handoff_snapshot(placement),
            RuntimeStateKind::Inferencer => {
                let entry = crate::inferencer_state_snapshot::Snapshot {
                    revision: 0,
                    branch: None,
                };
                let executor = &self.inner.executor;
                let limit = executor.limits().snapshot_section_bytes.as_u64();
                let charge = executor
                    .reserve(
                        nervix_execution::MemoryClass::Bulk,
                        crate::inferencer_state_snapshot::footprint([])
                            .change_context(OwnershipHandoffError::Persistence)?,
                    )
                    .await
                    .change_context(OwnershipHandoffError::Persistence)?;
                let payload = executor
                    .run(
                        nervix_execution::CpuForm::Inline,
                        charge,
                        move |_charge, cancellation| entry.encode(limit, cancellation),
                    )
                    .await
                    .change_context(OwnershipHandoffError::Persistence)?
                    .change_context(OwnershipHandoffError::Persistence)?;
                Ok(PersistedRuntimeStateEntry {
                    lineage: placement.checkpoint_lineage.current(),
                    lsm: 0,
                    payload,
                })
            }
            RuntimeStateKind::Reorderer => {
                ReplicatedReordererState::empty_snapshot(placement, &self.inner.executor)
                    .await
                    .change_context(OwnershipHandoffError::Persistence)
            }
            RuntimeStateKind::WasmProcessor => Ok(PersistedRuntimeStateEntry {
                lineage: placement.checkpoint_lineage.current(),
                lsm: 0,
                payload: Vec::new(),
            }),
            _ => Err(OwnershipHandoffError::state(format!(
                "cannot synthesize branch-local {:?} state for forced recovery",
                placement.state
            ))),
        }
    }

    /// The newest checkpoint of `placement` this node or one of `recovery_sources` holds. One from
    /// before `oldest` counts as none.
    ///
    /// A source that liveness ended is skipped. A transient connection or peer-readiness failure
    /// under a description question or checkpoint fetch is asked again as soon as a connection to
    /// that server can carry it, within `deadline`, the recovery's budget (`OWNERSHIP_FORCED_RECOVERY_BUDGET`).
    /// A live source that has not answered when `deadline` passes fails the recovery instead: it
    /// may hold a newer checkpoint than any other, and the recovery never resets or skips state a
    /// live replica still holds.
    pub(super) async fn forced_recovery_checkpoint(
        &self,
        placement: &RuntimeStatePlacement,
        oldest: Option<nervix_models::CheckpointRevision>,
        recovery_sources: &[ClusterNodeName],
        deadline: Instant,
    ) -> OwnershipHandoffResult<ForcedRecoveryCheckpoint> {
        // The surviving copies are compared by their descriptions; only the selected one is
        // received, into this node's store, one chunk at a time.
        let mut candidates = Vec::new();
        let mut reset_cause = OwnershipStateResetCause::MissingCheckpoint;
        match self.capture_local_recovery_checkpoint(placement).await {
            Ok(Some(source)) => candidates.push(RecoveryCandidate {
                source: None,
                descriptor: source.describe().await,
            }),
            Ok(None) => {}
            Err(error) => {
                warn!(
                    domain = placement.domain.as_str(),
                    kind = placement.kind.as_str(),
                    name = placement.identifier.as_str(),
                    state = ?placement.state,
                    error = %format_args!("{error:#}"),
                    "a local checkpoint could not be captured for forced ownership recovery"
                );
                reset_cause = OwnershipStateResetCause::InvalidCheckpoint;
            }
        }
        let mut requests = FuturesUnordered::new();
        for source in recovery_sources {
            nervix_primitives::task::consume_budget().await;
            if Instant::now() >= deadline {
                return Err(Report::new(OwnershipHandoffError::BudgetPassed));
            }
            requests.push(async move {
                let description = self
                    .forced_recovery_state_description(source, placement, deadline)
                    .await;
                (source, description)
            });
        }
        while let Some((source, response)) = requests.next().await {
            nervix_primitives::task::consume_budget().await;
            let descriptor = match response {
                Ok(Some(descriptor)) => descriptor,
                Ok(None) => continue,
                Err(error) => {
                    if Self::forced_recovery_source_departed(&error) {
                        continue;
                    }
                    // A live source may be starting up or lose a transfer temporarily. It may
                    // still have the newest copy, so an unanswered description cannot be reset.
                    return Err(error.change_context(OwnershipHandoffError::BudgetPassed));
                }
            };
            candidates.push(RecoveryCandidate {
                source: Some(source.clone()),
                descriptor,
            });
        }
        drop(requests);
        if let Some(oldest) = oldest {
            candidates.retain(|candidate| candidate.descriptor.revision() >= oldest);
        }
        // The newest committed history and then its local revision come first; among equal copies
        // this node's own needs no transfer.
        candidates.sort_by(|left, right| {
            let newer = right.descriptor.revision().cmp(&left.descriptor.revision());
            newer.then(left.source.is_some().cmp(&right.source.is_some()))
        });
        let mut remaining = candidates.as_slice();
        while let Some(newest) = remaining.first() {
            nervix_primitives::task::consume_budget().await;
            let revision = newest.descriptor.revision();
            let length = newest.descriptor.length;
            let digest = newest.descriptor.digest;
            let copies = remaining
                .iter()
                .take_while(|candidate| candidate.descriptor.revision() == revision)
                .count();
            let (same_revision, older) = remaining.split_at(copies);
            remaining = older;
            let conflicting = same_revision.iter().any(|candidate| {
                candidate.descriptor.length != length || candidate.descriptor.digest != digest
            });
            if conflicting {
                return Ok(ForcedRecoveryCheckpoint {
                    copy: None,
                    reset_cause: OwnershipStateResetCause::ConflictingCheckpoint,
                });
            }
            // A departed source may be skipped. A changed local selection or a live source whose
            // described copy cannot be received may have a newer current copy. Retry even if a
            // different source can still supply the described revision: that revision may now be
            // older than the copy whose selection changed.
            for candidate in same_revision {
                nervix_primitives::task::consume_budget().await;
                let copy = match self
                    .forced_recovery_copy(placement, candidate, deadline)
                    .await
                {
                    Ok(RecoveryCandidateCopy::Held(copy)) => copy,
                    Ok(RecoveryCandidateCopy::Unavailable) => continue,
                    Ok(RecoveryCandidateCopy::Invalid) => {
                        reset_cause = OwnershipStateResetCause::InvalidCheckpoint;
                        continue;
                    }
                    Err(error) => return Err(error),
                };
                debug!(
                    domain = placement.domain.as_str(),
                    kind = placement.kind.as_str(),
                    name = placement.identifier.as_str(),
                    state = ?placement.state,
                    lineage = revision.lineage.raft_index(),
                    lsm = revision.lsm,
                    "selected surviving checkpoint for forced ownership recovery"
                );
                return Ok(ForcedRecoveryCheckpoint {
                    copy: Some(copy),
                    reset_cause,
                });
            }
        }
        Ok(ForcedRecoveryCheckpoint {
            copy: None,
            reset_cause,
        })
    }

    /// Whether `error` shows that membership dropped the recovery source — either directly on the
    /// send (`TargetLeft`) or while waiting for a broken connection to return (`MemberLeft`).
    fn forced_recovery_source_departed(error: &Report<StateReplicationError>) -> bool {
        nervix_interconnect::RetryEnd::of(error) == Some(nervix_interconnect::RetryEnd::MemberLeft)
            || matches!(
                error.downcast_ref::<nervix_interconnect::RequestError>(),
                Some(nervix_interconnect::RequestError::TargetLeft { .. })
            )
    }

    /// Ask `source` for its newest description of `placement`, repeating transient connection or
    /// peer-readiness failures via `Transport::retry` within `deadline`.
    async fn forced_recovery_state_description(
        &self,
        source: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        deadline: Instant,
    ) -> error_stack::Result<Option<StateSnapshotEnvelope>, StateReplicationError> {
        let Some(dispatcher) = self.inner.remote_dispatcher.load_full() else {
            return Err(Report::new(StateReplicationError::DispatcherUnavailable {
                target: source.clone(),
                placement: placement.clone(),
            }));
        };
        let ceiling = nervix_interconnect::ExchangeDeadline::OperationCeiling(deadline);
        let answered = nervix_primitives::declare_timer!(
            deadline,
            "Bounds forced recovery description retries to the operation ceiling",
            nervix_primitives::time::timeout_at(
                deadline,
                dispatcher
                    .retry::<nervix_interconnect::StateSyncRequest>(source)
                    .until_answered(|| {
                        self.request_state_description_with_deadline(
                            source,
                            placement,
                            None,
                            Some(ceiling),
                        )
                    }),
            )
        )
        .await;
        match answered {
            Ok(result) => result,
            Err(_) => Err(Report::new(
                nervix_interconnect::RequestError::DeadlinePassed {
                    node: source.clone(),
                    request: <nervix_interconnect::StateSyncRequest as nervix_interconnect::InterconnectRequest>::NAME,
                    deadline: nervix_interconnect::ExchangeDeadlineKind::OperationCeiling,
                },
            )
            .change_context(StateReplicationError::Request {
                target: source.clone(),
                placement: placement.clone(),
            })),
        }
    }

    /// Receive the checkpoint `descriptor` names from `source`, repeating broken streams and
    /// transient transport failures via `Transport::retry_stream` within `deadline`.
    async fn forced_recovery_receive_copy(
        &self,
        source: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        descriptor: &StateSnapshotEnvelope,
        deadline: Instant,
    ) -> error_stack::Result<ReceivedCopy, StateReplicationError> {
        if Instant::now() >= deadline {
            return Err(Report::new(
                nervix_interconnect::RequestError::DeadlinePassed {
                    node: source.clone(),
                    request: <nervix_interconnect::FetchStateCheckpoint as nervix_interconnect::InterconnectStreamRequest>::NAME,
                    deadline: nervix_interconnect::ExchangeDeadlineKind::OperationCeiling,
                },
            )
            .change_context(StateReplicationError::Request {
                target: source.clone(),
                placement: placement.clone(),
            }));
        }
        let Some(dispatcher) = self.inner.remote_dispatcher.load_full() else {
            return Err(Report::new(StateReplicationError::DispatcherUnavailable {
                target: source.clone(),
                placement: placement.clone(),
            }));
        };
        let received = nervix_primitives::declare_timer!(
            deadline,
            "Bounds forced recovery checkpoint fetch retries to the operation ceiling",
            nervix_primitives::time::timeout_at(
                deadline,
                dispatcher
                    .retry_stream::<nervix_interconnect::FetchStateCheckpoint>(source)
                    .until_answered(|| {
                        self.receive_state_checkpoint(
                            source,
                            placement,
                            descriptor,
                            nervix_interconnect::StateCheckpointRead::Published,
                        )
                    }),
            )
        )
        .await;
        match received {
            Ok(result) => result,
            Err(_) => Err(Report::new(
                nervix_interconnect::RequestError::DeadlinePassed {
                    node: source.clone(),
                    request: <nervix_interconnect::FetchStateCheckpoint as nervix_interconnect::InterconnectStreamRequest>::NAME,
                    deadline: nervix_interconnect::ExchangeDeadlineKind::OperationCeiling,
                },
            )
            .change_context(StateReplicationError::Request {
                target: source.clone(),
                placement: placement.clone(),
            })),
        }
    }

    /// A restarted replica publishes its lifecycle handle before its task loads the durable
    /// lifecycle. Forced recovery has validated the installed schedule and may use the store's
    /// selected copy of this exact placement while that handle is still empty.
    pub(super) async fn capture_local_recovery_checkpoint(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> error_stack::Result<Option<CheckpointSource>, StateReplicationError> {
        // A survivor can have published state newer than its periodic disk snapshot. Capture it
        // through the route's own placement so an old live route keeps its actual history when
        // recovery asks about the same physical state under a newer owner history.
        if let Some(route) = self.inner.state_replication_routing.resolve(placement)
            && let Some(state) = route.state()
        {
            state.offer_newest();
            let published = self
                .answer_state_sync_request(
                    StateReplicationRequest {
                        placement: route.placement().clone(),
                        state: Some(state),
                        owner: true,
                        asked_by: None,
                    },
                    None,
                )
                .await?;
            if published.is_some() {
                return Ok(published);
            }
        }
        // A restarted replica may publish its empty lifecycle handle before loading the durable
        // copy. The store also retains a real former-owner copy if its live route has ended.
        let Some(store) = self.inner.state_store.as_ref() else {
            return Ok(None);
        };
        store
            .selected_copy(placement)
            .map(|copy| copy.map(CheckpointSource::stored))
            .change_context_lazy(|| StateReplicationError::Capture {
                placement: placement.clone(),
            })
    }

    /// Hold `candidate` for a forced recovery of `placement`: this node's own copy where its store
    /// keeps it, and another node's copy once it is received into this node's store within
    /// `deadline`. A departed source or an invalid local copy may be skipped. A local copy
    /// replaced after its description, or a live source's not-ready or replaced copy, retries
    /// selection. A transfer whose length or digest proves it damaged is skipped so a different
    /// intact copy can be tried.
    pub(super) async fn forced_recovery_copy(
        &self,
        placement: &RuntimeStatePlacement,
        candidate: &RecoveryCandidate,
        deadline: Instant,
    ) -> OwnershipHandoffResult<RecoveryCandidateCopy> {
        let descriptor = &candidate.descriptor;
        let held =
            match &candidate.source {
                None => match self.hold_selected_copy(placement, descriptor).await {
                    Ok(Some(copy)) => Ok(copy),
                    // A concurrent save or installation changed the selected copy after it was
                    // described. Its newer revision must be considered in a new selection; the
                    // old description is not evidence that the saved state is invalid.
                    Ok(None) => {
                        return Err(Report::new(OwnershipHandoffError::BudgetPassed)
                            .attach_printable("the local checkpoint changed during selection"));
                    }
                    Err(error) => Err(error),
                },
                Some(source) => {
                    let received = self
                        .forced_recovery_receive_copy(source, placement, descriptor, deadline)
                        .await;
                    match received {
                        Ok(received) => received.into_held().await.change_context(
                            StateReplicationError::Persist {
                                placement: placement.clone(),
                                lsm: descriptor.lsm,
                            },
                        ),
                        Err(error) => Err(error),
                    }
                }
            };
        match held {
            Ok(copy) => Ok(RecoveryCandidateCopy::Held(copy)),
            Err(error) => {
                warn!(
                    domain = placement.domain.as_str(),
                    kind = placement.kind.as_str(),
                    name = placement.identifier.as_str(),
                    state = ?placement.state,
                    lsm = descriptor.lsm,
                    error = %format_args!("{error:#}"),
                    "a surviving checkpoint could not be held for forced ownership recovery"
                );
                if candidate.source.is_some()
                    && matches!(
                        error.downcast_ref::<CheckpointTransferError>(),
                        Some(
                            CheckpointTransferError::StreamLength { .. }
                                | CheckpointTransferError::ExcessBytes { .. }
                                | CheckpointTransferError::Truncated { .. }
                                | CheckpointTransferError::DigestMismatch { .. }
                        )
                    )
                {
                    Ok(RecoveryCandidateCopy::Invalid)
                } else if candidate.source.is_some()
                    && !Self::forced_recovery_source_departed(&error)
                {
                    Err(error.change_context(OwnershipHandoffError::BudgetPassed))
                } else {
                    Ok(if candidate.source.is_none() {
                        RecoveryCandidateCopy::Invalid
                    } else {
                        RecoveryCandidateCopy::Unavailable
                    })
                }
            }
        }
    }

    /// Hold the copy of `placement` this node's own store selects, which `descriptor` describes,
    /// for a preparation: a copy stored in pieces is held where it is, and one stored whole is
    /// written as the one chunk of a held copy.
    async fn hold_selected_copy(
        &self,
        placement: &RuntimeStatePlacement,
        descriptor: &StateSnapshotEnvelope,
    ) -> error_stack::Result<Option<HeldCopy>, StateReplicationError> {
        let failure = || StateReplicationError::Capture {
            placement: placement.clone(),
        };
        let store = self
            .inner
            .state_store
            .as_ref()
            .ok_or_else(|| Report::new(failure()))?;
        let metadata = CheckpointMetadata {
            lineage: descriptor.lineage,
            lsm: descriptor.lsm,
            length: descriptor.length,
            digest: descriptor.digest,
        };
        if let Some(held) = store
            .hold_selected(placement, metadata)
            .change_context_lazy(failure)?
        {
            return Ok(Some(held));
        }
        // A copy stored whole is copied into a held copy of its own, one chunk.
        let selected = store
            .selected_copy(placement)
            .change_context_lazy(failure)?;
        let Some(source) = selected else {
            return Ok(None);
        };
        if source.metadata.revision() != descriptor.revision()
            || source.metadata.digest != descriptor.digest
            || source.metadata.length != descriptor.length
        {
            return Ok(None);
        }
        let receiver = self
            .copy_held_source(store, CheckpointSource::stored(source), placement, metadata)
            .await
            .change_context_lazy(failure)?;
        receiver
            .finish()
            .await
            .change_context_lazy(failure)?
            .into_held()
            .await
            .change_context_lazy(failure)
            .map(Some)
    }

    /// `snapshot`, a checkpoint this node builds for a preparation, written to its store as a
    /// held copy.
    async fn held_prepared_snapshot(
        &self,
        placement: &RuntimeStatePlacement,
        snapshot: PersistedRuntimeStateEntry,
    ) -> OwnershipHandoffResult<HeldCopy> {
        let store = self.inner.state_store.as_ref().ok_or_else(|| {
            OwnershipHandoffError::participant("this node has no state store to prepare into")
        })?;
        store
            .write_held_copy(
                placement,
                snapshot,
                self.inner.executor.charge_nothing(MemoryClass::Bulk),
            )
            .await
            .change_context(OwnershipHandoffError::Persistence)
    }
}
