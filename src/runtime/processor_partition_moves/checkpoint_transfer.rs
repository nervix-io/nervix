//! Checkpoint description, fetch, lifetime verification, and installation for processor key
//! claims during a partition transition.
//!
//! Layer: data plane.
//! - **Owns.** Describing a released branch's checkpoints on the holder, fetching and installing
//!   those checkpoints under the claimant's placements (including transient in-memory window state
//!   copy when no disk store is configured), verifying WASM guest state generations against the
//!   installed revision, and retiring moved branch state.
//! - **Depends on.** `Runtime`, `PartitionClaimSubject`, `UnitPartitionTransition`, checkpoint
//!   replication, and state placements.
//! - **Must not know.** Plexus text, transaction planning, consensus, or when a transition
//!   retires.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "each claimed key's checkpoint is described, fetched, verified, and installed \
                  once per claim"
    )
)]

use super::*;

pub(super) async fn describe_released_checkpoints(
    context: &ProcessorRuntimeContext,
    template: &BranchTemplate,
    key: &Option<BranchKey>,
    wasm_generation: Option<WasmStateGeneration>,
) -> Result<Vec<ReleasedCheckpoint>, RemoteOperationFailure> {
    let runtime = &context.runtime_handle;
    let processor = ModelName::from(&template.owner.node.identifier);
    let subject = || {
        RemoteOperationSubject::entity(&context.domain, template.owner.node.kind, processor.clone())
    };
    let placement = if template.owner.node.kind == ModelKind::WasmProcessor {
        runtime.owner_wasm_state_placement_for_branch(
            &context.domain,
            processor.clone(),
            template.owner.unit,
            key.clone(),
            wasm_generation,
        )
    } else {
        runtime.owner_state_placement_for_unit(
            &context.domain,
            processor_state_kind(template.owner.node.kind),
            template.owner.node.kind,
            processor.clone(),
            template.owner.unit,
            key.clone(),
        )
    }
    .map_err(|error| RemoteOperationFailure::failed(subject(), format!("{error:#}")))?;
    if runtime.inner.state_store.is_none() && template.owner.node.kind == ModelKind::WindowProcessor
    {
        let existing = runtime
            .inner
            .replicated_window_processor_states
            .get(&placement)
            .map(|state| state.clone());
        let Some(existing) = existing else {
            return Ok(Vec::new());
        };
        let snapshot = existing
            .latest_snapshot(&runtime.inner.executor)
            .await
            .map_err(|error| RemoteOperationFailure::failed(subject(), format!("{error:#}")))?;
        let length = u64::try_from(snapshot.payload.len())
            .map_err(|error| RemoteOperationFailure::failed(subject(), format!("{error:#}")))?;
        return Ok(vec![ReleasedCheckpoint {
            placement: placement.to_remote(),
            snapshot: nervix_interconnect::StateSnapshotEnvelope {
                lineage: snapshot.lineage,
                lsm: snapshot.lsm,
                length,
                digest: [0; 32],
            },
        }]);
    }
    let Some(admitted) = runtime.resolve_state_replication_request(&placement) else {
        // A branch that never published state has nothing to move.
        return Ok(Vec::new());
    };
    // The holder's live state is stored first when it is newer than its store, so the claimant
    // reads the released revision from the holder's store.
    if let Some(state) = &admitted.state {
        state.offer_newest();
    }
    let source = runtime
        .answer_state_sync_request(admitted, None)
        .await
        .map_err(|error| RemoteOperationFailure::failed(subject(), format!("{error:#}")))?;
    let Some(source) = source else {
        return Ok(Vec::new());
    };
    Ok(vec![ReleasedCheckpoint {
        placement: placement.to_remote(),
        snapshot: source.describe().await,
    }])
}

/// The generations of WASM guest state in the two units that a claim moves a key between, as one
/// installed revision names them.
struct ClaimedGuestGenerations {
    holder: nervix_models::WasmStateGenerations,
    claimant: WasmStateGeneration,
}

/// Stops the branch of a key its claimant asked this unit to forget, which ran here again after a
/// restart.
pub(super) async fn forget_branch(
    context: &ProcessorRuntimeContext,
    template: &BranchTemplate,
    branch: &ChangingBranch,
) {
    let task = branch
        .slot
        .live()
        .verified("a holder starts a forget's step only for a key whose branch runs");
    stop_processor_branch_task(
        &context.domain,
        ModelName::from(&template.owner.node.identifier),
        &branch.key,
        task,
        ProcessorBranchStopMode::Forget,
        context.runtime_handle.graceful_task_stop(),
    )
    .await;
}

/// One processor key claim that [`Runtime::claim_processor_key`] runs.
pub(super) struct ProcessorKeyClaim<'a> {
    pub(super) subject: &'a PartitionClaimSubject,
    pub(super) transition: &'a UnitPartitionTransition,
    pub(super) state: RuntimeStateKind,
    pub(super) key: &'a BranchKey,
    pub(super) time: PartitionReleaseTime,
    pub(super) own: OwnCopy,
    pub(super) ended: &'a CancellationToken,
}

impl Runtime {
    /// Claims `key` for the claimant `subject` names, whose unit executes in `transition`: asks its
    /// holder to release it at `time`, fetches each released checkpoint over a bulk stream and
    /// installs it under the claimant's placement as that placement's newest revision. A branch that
    /// the holder's partition goes on with after all stays there, and the holder resumes it. `ended`,
    /// the end of the claimant's moves, ends a fetch that waits for a connection to the holder.
    ///
    /// Where the claimant has an outdated copy of its own, it ends that one only once this node has
    /// received the newer one, since the holder's server can be lost until then.
    ///
    /// WASM guest state goes on in the claimant's unit only as the state of the same lifetime, which
    /// [`Self::check_released_lifetime`] makes sure of. A holder whose state a reset replaced since
    /// has none to release, and the key's guest begins afresh.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a claim moves one key's state between units once per key and epoch"
        )
    )]
    pub(super) async fn claim_processor_key(
        &self,
        claim: ProcessorKeyClaim<'_>,
    ) -> error_stack::Result<ClaimedKey, PartitionClaimError> {
        let ProcessorKeyClaim {
            subject,
            transition,
            state,
            key,
            time,
            mut own,
            ended,
        } = claim;
        let (released, start) = match self.ask_for_state(subject, transition, key, time).await? {
            PartitionClaimOutcome::NotHeld => return Ok(ClaimedKey::Absent),
            PartitionClaimOutcome::Released {
                key: ReleasedKey::Branch(released),
                start,
            } => (released, start),
            PartitionClaimOutcome::GivenTo(_)
            | PartitionClaimOutcome::Released {
                key: ReleasedKey::Row(_),
                ..
            } => {
                return Err(Report::new(PartitionClaimError::UnexpectedAnswer {
                    entity: subject.entity.clone(),
                    unit: subject.holder,
                }));
            }
        };
        let copy = HeldCopy::Branch(released.incarnation);
        if self
            .released_copy_stays(subject, transition, key, copy)
            .await?
        {
            return Ok(ClaimedKey::Absent);
        }
        let mut revisions = self.installed_revisions(&subject.domain);
        let holder_owner =
            self.partition_unit_owner(&subject.domain, &subject.entity, subject.holder)?;
        self.inner
            .fault_injection
            .pause_processor_partition_install_if_armed(&subject.domain, &subject.entity)
            .await;
        let branch = Some(key.clone());
        let mut claimed_copy = None;
        let mut fetched = None;
        for checkpoint in released.checkpoints {
            nervix_primitives::task::consume_budget().await;
            let holder_placement = RuntimeStatePlacement::from_remote(checkpoint.placement)
                .change_context(PartitionClaimError::ReleasedPlacement)?;
            let target = self
                .run_state_placement_for_unit(
                    &subject.domain,
                    state,
                    subject.entity.kind,
                    subject.entity.identifier.clone(),
                    subject.claimant,
                    branch.clone(),
                )
                .change_context_lazy(|| PartitionClaimError::Install {
                    branch: BranchScope::from(&branch),
                })?;
            if self.inner.state_store.is_none() && state == RuntimeStateKind::WindowProcessor {
                let existing = self
                    .inner
                    .replicated_window_processor_states
                    .get(&holder_placement)
                    .map(|state| state.clone());
                let Some(existing) = existing else {
                    continue;
                };
                let snapshot = existing
                    .latest_snapshot(&self.inner.executor)
                    .await
                    .change_context_lazy(|| PartitionClaimError::Fetch {
                        unit: subject.holder,
                        branch: BranchScope::from(&branch),
                    })?;
                self.drop_retained_branch_state(&target);
                self.resumed_window_processor_state(target, Some(snapshot))
                    .change_context_lazy(|| PartitionClaimError::Install {
                        branch: BranchScope::from(&branch),
                    })?;
                continue;
            }
            if let RuntimeState::WasmProcessor {
                generation: released,
                ..
            } = holder_placement.state
                && let RuntimeState::WasmProcessor {
                    generation: target, ..
                } = target.state
            {
                self.check_released_lifetime(subject, key, released, target)?;
            }
            let receive = || {
                self.receive_released_checkpoint_into(
                    &holder_owner,
                    &holder_placement,
                    &target,
                    &checkpoint.snapshot,
                )
            };
            // A fetch whose connection is lost is requested again by the transport, once another
            // connection to the holder can carry it. The holder keeps what it released until this
            // unit asks it to forget. Nobody waits for the key any more once this unit's moves
            // ended, and once a new schedule moves the holding unit off `holder_owner` the claim
            // starts again at the unit's current owner instead of waiting on the old one.
            let fetch = async {
                match self.inner.remote_dispatcher.load_full() {
                    Some(dispatcher) if !self.is_local_node(&holder_owner) => {
                        dispatcher
                            .retry_stream::<nervix_interconnect::FetchStateCheckpoint>(
                                &holder_owner,
                            )
                            .ended_by(ended)
                            .until_answered(receive)
                            .await
                    }
                    _ => receive().await,
                }
            };
            let mut received = nervix_primitives::select! {
                biased;
                () = ended.cancelled() => {
                    return Err(Report::new(PartitionClaimError::Ended));
                }
                () = self.until_holder_owner_changes(
                    &subject.domain,
                    &subject.entity,
                    subject.holder,
                    &holder_owner,
                    &mut revisions,
                ) => {
                    return Err(Report::new(PartitionClaimError::TopologyChanged {
                        entity: subject.entity.clone(),
                    }));
                }
                received = fetch => received.change_context_lazy(|| PartitionClaimError::Fetch {
                    unit: subject.holder,
                    branch: BranchScope::from(&branch),
                })?,
            };
            if ended.is_cancelled() {
                return Err(Report::new(PartitionClaimError::Ended));
            }
            let install = || PartitionClaimError::Install {
                branch: BranchScope::from(&branch),
            };
            if let OwnCopy::Outdated = own {
                self.end_outdated_branch(subject, key).await?;
                own = OwnCopy::Absent;
                received = self
                    .file_after_stored(received)
                    .await
                    .change_context_lazy(install)?;
            }
            claimed_copy = Some(Arc::new(ClaimedCopy {
                state: target.state,
                revision: received.metadata().revision(),
            }));
            fetched = Some(Box::new(received));
        }
        if ended.is_cancelled() {
            return Err(Report::new(PartitionClaimError::Ended));
        }
        // A branch that never published any state was released without a checkpoint.
        if let OwnCopy::Outdated = own {
            self.end_outdated_branch(subject, key).await?;
        }
        Ok(ClaimedKey::Installed {
            origin: ClaimOrigin {
                holder: subject.holder,
                start,
            },
            incarnation: released.incarnation,
            last_activity: released.last_activity,
            claimed_copy,
            checkpoint: fetched,
        })
    }

    /// Has the claimant `subject` names, which this node runs, forget the older copy of `key` that
    /// it has itself, and its branch if one runs there.
    async fn end_outdated_branch(
        &self,
        subject: &PartitionClaimSubject,
        key: &BranchKey,
    ) -> error_stack::Result<(), PartitionClaimError> {
        let own = PartitionClaimSubject {
            holder: subject.claimant,
            ..subject.clone()
        };
        let page = ForgetPage::of(key, subject.claimant);
        self.request_partition_forget(&own, &page, ForgetAwaitedBy::Claim)
            .await
    }

    /// Resolves once the installed schedule no longer places `holder` of `entity` in `domain` on
    /// `owner`. `revisions` must be subscribed before `owner` was read so a schedule installed in
    /// between still wakes this wait.
    pub(super) async fn until_holder_owner_changes(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        holder: Unit,
        owner: &nervix_models::ClusterNodeName,
        revisions: &mut Option<nervix_primitives::sync::watch::Receiver<u64>>,
    ) {
        loop {
            nervix_primitives::task::consume_budget().await;
            if self
                .partition_unit_owner(domain, entity, holder)
                .ok()
                .as_ref()
                != Some(owner)
            {
                return;
            }
            crate::runtime::partition_claims::revision_changed(revisions).await;
        }
    }

    /// Checks that the WASM guest state `subject`'s holder released for `key` can go on in the
    /// claimant's unit. `released` is the state's generation in the holder's unit, and `target` the
    /// one the claimant's unit runs the key in now.
    ///
    /// Each unit counts the lifetimes of its guest state for itself. A unit that a count change
    /// added starts with the first one, however often its siblings were reset, and a reset of one
    /// branch or a forced recovery advances one unit alone. So the two generations say nothing next
    /// to each other. The released one is compared with the generation this node's installed
    /// revision names for the same unit, the holder's:
    ///
    /// - An earlier one was replaced. The holder has to release the key again, with what it has now.
    /// - A later one comes from a schedule that this node has yet to apply.
    ///
    /// This node publishes the generations of a schedule unit by unit, and installs the schedule's
    /// revision after all of them. So `target` has to be of the installed revision too. Otherwise
    /// this node is applying the next one, and state from before a reset would go on in the
    /// generation that the reset begins.
    pub(in crate::runtime) fn check_released_lifetime(
        &self,
        subject: &PartitionClaimSubject,
        key: &BranchKey,
        released: WasmStateGeneration,
        target: WasmStateGeneration,
    ) -> error_stack::Result<(), PartitionClaimError> {
        let unit = subject.holder;
        let branch = BranchScope::from(&Some(key.clone()));
        let Some(installed) = self.installed_guest_generations(subject) else {
            return Err(Report::new(PartitionClaimError::UnappliedLifetime {
                unit,
                branch,
            }));
        };
        if released < installed.holder.default_generation() {
            return Err(Report::new(PartitionClaimError::ReplacedLifetime {
                unit,
                branch,
            }));
        }
        if released > installed.holder.latest() || target != installed.claimant {
            return Err(Report::new(PartitionClaimError::UnappliedLifetime {
                unit,
                branch,
            }));
        }
        Ok(())
    }

    /// The generations the installed revision names for the guest state of the two units of
    /// `subject`. Absent while the revision that places both units is not installed here.
    fn installed_guest_generations(
        &self,
        subject: &PartitionClaimSubject,
    ) -> Option<ClaimedGuestGenerations> {
        let execution = self.inner.executions.get(&subject.domain)?;
        let processor = execution.revision.nodes.get(&subject.entity)?;
        let holder = processor.units.get(&subject.holder)?;
        let claimant = processor.units.get(&subject.claimant)?;
        Some(ClaimedGuestGenerations {
            holder: holder.wasm_state_generations.clone()?,
            claimant: claimant
                .wasm_state_generations
                .as_ref()?
                .default_generation(),
        })
    }

    /// Installs `received`, the released state of a claimed key, as the newest revision of
    /// `placement`, this unit's placement of the key. A copy this node kept of the placement from
    /// an earlier lifetime of the key is dropped first, so the branch that resumes opens the
    /// installed state.
    pub(super) async fn install_claimed_checkpoint(
        &self,
        received: crate::runtime::state_store::copies::ReceivedCopy,
    ) -> error_stack::Result<(), crate::runtime::RuntimePersistenceError> {
        self.drop_retained_branch_state(received.placement());
        received.install_replacing().await
    }

    /// Withdraws the in-memory state this node retains for `placement` and its replication route,
    /// leaving the stored checkpoint, as evicting a branch does.
    pub(super) fn drop_retained_branch_state(&self, placement: &RuntimeStatePlacement) {
        self.inner.state_replication_routing.retire(placement);
        self.inner.replicated_deduplicator_states.remove(placement);
        self.inner
            .replicated_window_processor_states
            .remove(placement);
        self.inner
            .replicated_wasm_processor_states
            .remove(placement);
    }

    /// Withdraws the state this unit kept for `key` of `template`'s processor once the key moved
    /// to the unit its partition count places it in.
    pub(super) fn retire_moved_branch_state(
        &self,
        domain: &DomainName,
        template: &BranchTemplate,
        key: &Option<BranchKey>,
        wasm_generation: Option<WasmStateGeneration>,
    ) {
        let processor = ModelName::from(&template.owner.node.identifier);
        let placement = if template.owner.node.kind == ModelKind::WasmProcessor {
            self.owner_wasm_state_placement_for_branch(
                domain,
                processor,
                template.owner.unit,
                key.clone(),
                wasm_generation,
            )
        } else {
            let state = processor_state_kind(template.owner.node.kind);
            self.owner_state_placement_for_unit(
                domain,
                state,
                template.owner.node.kind,
                processor,
                template.owner.unit,
                key.clone(),
            )
        };
        match placement {
            Ok(placement) => self.drop_retained_branch_state(&placement),
            Err(error) => {
                debug!(
                    domain = domain.as_str(),
                    processor = template.owner.node.identifier.as_str(),
                    error = %format_args!("{error:#}"),
                    "a forgotten branch's placement is no longer published"
                );
            }
        }
    }
}
