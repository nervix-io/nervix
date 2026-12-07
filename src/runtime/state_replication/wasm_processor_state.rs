//! Layer: data plane.
//! Owns: WASM processor guest state construction, the boundary a guest-state checkpoint has to
//! reach, writing a checkpoint to stable storage, waiting for its replicas, and handoff restore
//! validation.
//! May depend on: replicated WASM guest state, the state store, compiled WASM modules and schedules.
//! Must not know: control-plane transactions, Plexus parsing, or edge protocols.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "WASM state assignment and checkpoint setup bind the exact guest-state generation"
    )
)]

use super::*;
use crate::runtime::entity_gate::SHORTEST_WAIT;

impl Runtime {
    /// How long a wait for replica confirmations sleeps when no replica report wakes it before it
    /// reads what the replicas hold again: one tenth of the replication poll, never less than
    /// [`SHORTEST_WAIT`].
    fn replica_confirmation_recheck(&self) -> Duration {
        (self.inner.state_replication_poll_interval / 10).max(SHORTEST_WAIT)
    }

    /// Wait until every assigned replica has installed the branch lifecycle that authorizes a
    /// branch checkpoint. A reset uses this before offering its first guest checkpoint, so a
    /// replica can never reject that checkpoint merely because the lifecycle announcement raced
    /// it. The wait registers for the next replica report before it reads what the replicas hold.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a state-generation reset confirms its branch lifecycle before publishing \
                      the first guest save"
        )
    )]
    pub(in crate::runtime) async fn confirm_branch_lru_checkpoint(
        &self,
        placement: &RuntimeStatePlacement,
        lsm: u64,
        deadline: Instant,
    ) -> error_stack::Result<(), StateReplicationError> {
        let superseded = || {
            Report::new(StateReplicationError::Superseded {
                placement: placement.clone(),
            })
        };
        let route = self
            .inner
            .state_replication_routing
            .resolve(placement)
            .ok_or_else(superseded)?;
        if !route.is_current() {
            return Err(superseded());
        }
        let Some(dispatcher) = self.inner.remote_dispatcher.load_full() else {
            return Ok(());
        };
        let state = route.state().ok_or_else(superseded)?;
        let replication = state.replication();
        let assigned = route
            .owned_replicas(dispatcher.local_node_id())
            .ok_or_else(superseded)?;
        let WasmCheckpointBoundary::Replicas(mut replicas) =
            WasmCheckpointBoundary::assigned(assigned)
        else {
            return Ok(());
        };
        loop {
            nervix_primitives::task::consume_budget().await;
            let progressed = replication.progress_signal().notified();
            tokio::pin!(progressed);
            progressed.as_mut().enable();
            let assigned = route
                .owned_replicas(dispatcher.local_node_id())
                .ok_or_else(superseded)?;
            replicas = replicas
                .followed(WasmCheckpointBoundary::assigned(assigned))
                .map_err(|shrunk| {
                    Report::new(StateReplicationError::ReplicaPlanShrunk {
                        placement: placement.clone(),
                        lsm,
                        required: shrunk.required,
                        assigned: shrunk.assigned,
                    })
                })?;
            let awaiting =
                replication.with_progress(|progress| progress.awaiting(replicas.nodes(), lsm));
            if awaiting.is_empty() {
                return Ok(());
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(Report::new(StateReplicationError::ReplicaConfirmation {
                    placement: placement.clone(),
                    lsm,
                    awaiting: AwaitedReplicas(awaiting),
                }));
            }
            let recheck = now
                .checked_add(self.replica_confirmation_recheck())
                .assured("a fraction-of-a-second recheck stays within Instant")
                .min(deadline);
            nervix_primitives::select! {
                _ = &mut progressed => {}
                _ = sleep_until(recheck) => {}
            }
        }
    }

    pub(super) async fn prepare_ownership_handoff_wasm_guests(
        &self,
        domain: &DomainName,
        scheduled: &ExecutionNode,
        checkpoints: &[(RuntimeStatePlacement, HeldCopy)],
    ) -> OwnershipHandoffResult<()> {
        if scheduled.kind() != ModelKind::WasmProcessor {
            return Ok(());
        }
        let (processor, input_relay, input_schema, output_schemas) = {
            let execution = self.inner.executions.get(domain).ok_or_else(|| {
                OwnershipHandoffError::state(format!(
                    "domain '{}' has no execution while preparing wasm ownership handoff",
                    domain.as_str()
                ))
            })?;
            // Passive ownership moves carry the validated checkpoint inventory without running
            // guest callbacks. A stopped domain has no readable execution clock; START restores
            // the guest under the newly active clock generation.
            if execution.passive_only {
                return Ok(());
            }
            let processor = execution
                .revision
                .processors
                .processor(ModelKind::WasmProcessor, &scheduled.identifier)
                .cloned()
                .ok_or_else(|| {
                    OwnershipHandoffError::state(format!(
                        "wasm processor '{}' has no installed plan",
                        scheduled.identifier.as_str()
                    ))
                })?;
            let input_relay = processor
                .spec
                .input_relays
                .first()
                .cloned()
                .ok_or_else(|| {
                    OwnershipHandoffError::state(format!(
                        "wasm processor '{}' has no input relay while preparing ownership handoff",
                        scheduled.identifier.as_str()
                    ))
                })?;
            let input_schema = execution
                .relay_schemas
                .get(&input_relay)
                .cloned()
                .ok_or_else(|| {
                    OwnershipHandoffError::state(format!(
                        "wasm processor '{}' input relay '{}' has no runtime schema",
                        scheduled.identifier.as_str(),
                        input_relay.as_str()
                    ))
                })?;
            let BranchedProcessorOperationSpec::WasmProcessor { output_routes, .. } =
                &processor.spec.operation
            else {
                return Err(OwnershipHandoffError::state(format!(
                    "wasm processor '{}' has a different installed operation",
                    scheduled.identifier.as_str()
                )));
            };
            let output_schemas = output_routes
                .outputs()
                .map(|output| {
                    let schema = execution.relay_schemas.get(&output.relay).cloned();
                    let Some(schema) = schema else {
                        return Err(OwnershipHandoffError::state(format!(
                            "wasm processor '{}' output relay '{}' has no runtime schema",
                            scheduled.identifier.as_str(),
                            output.relay.as_str()
                        )));
                    };
                    Ok((output.relay.clone(), schema))
                })
                .collect::<OwnershipHandoffResult<Vec<_>>>()?;
            (processor, input_relay, input_schema, output_schemas)
        };
        let BranchedProcessorOperationSpec::WasmProcessor {
            resource,
            resource_version,
            file,
            limits,
            ..
        } = &processor.spec.operation
        else {
            return Err(OwnershipHandoffError::state(format!(
                "wasm processor '{}' has a different installed operation",
                scheduled.identifier.as_str()
            )));
        };
        let restore = || OwnershipHandoffError::WasmRestore {
            processor: scheduled.identifier.clone(),
        };
        let compiled = self
            .compile_wasm_processor_module(
                domain,
                scheduled.identifier.clone(),
                resource,
                *resource_version,
                file,
            )
            .await
            .change_context_lazy(restore)?;
        let domain_clock = self
            .bind_domain_clock(domain)
            .change_context_lazy(restore)?;
        let pinned = ResourceId::new(domain.clone(), resource.clone(), *resource_version);
        for (placement, copy) in checkpoints {
            nervix_primitives::task::consume_budget().await;
            if placement.state.kind() != RuntimeStateKind::WasmProcessor {
                continue;
            }
            // Proving the save restores reads it back from the store under one charge of its
            // exact length, released before the next branch.
            let (snapshot, _charge) = self
                .read_prepared_copy(placement, copy)
                .await
                .change_context_lazy(restore)?;
            let snapshot = &snapshot;
            let init = WasmBranchInit {
                domain_name: domain.as_str().to_string(),
                domain_type: "runtime".to_string(),
                branch_key: placement
                    .branch_key
                    .as_ref()
                    .map(|key| key.as_str().as_bytes().to_vec()),
                input_schema: input_schema.wasm_processor_schema(input_relay.as_str().to_string()),
                output_schemas: output_schemas
                    .iter()
                    .map(|(relay, schema)| schema.wasm_processor_schema(relay.as_str().to_string()))
                    .collect(),
            };
            let execution_now = domain_clock.snapshot().change_context_lazy(restore)?.now();
            let module = WasmBranchModule {
                processor: scheduled.identifier.clone(),
                branch: placement.branch_key.clone(),
                resource: pinned.clone(),
                file: file.clone(),
            };
            let saved = RestorableGuestState::of_snapshot(snapshot);
            compiled
                .instantiate_branch(module, *limits, init, execution_now, saved)
                .await
                .change_context_lazy(restore)?;
        }
        Ok(())
    }

    /// The boundary a checkpoint of `state` captured now has to reach: this node's stable storage,
    /// and the stable storage of every replica the committed schedule assigns to the processor.
    ///
    /// A branch task can outlive the schedule it was built from: an owner replacement or a state
    /// transition publishes a new generation, or another owner, while its last callback is still
    /// running. Nothing restores the lifetime a checkpoint of such a branch describes, so it is
    /// refused before anything is persisted or replicated.
    pub(in crate::runtime) fn wasm_checkpoint_boundary(
        &self,
        state: &ReplicatedWasmProcessorState,
    ) -> error_stack::Result<WasmCheckpointBoundary, StateReplicationError> {
        let placement = &state.placement;
        let superseded = || {
            Report::new(StateReplicationError::Superseded {
                placement: placement.clone(),
            })
        };
        let assignment = state.assignment.load();
        let Some(assignment) = assignment.as_ref() else {
            return Err(superseded());
        };
        let branch = placement.branch_key.as_ref().map(BranchKey::fingerprint);
        if !assignment.identity.names(placement.state, branch.as_ref()) {
            return Err(superseded());
        }
        let dispatcher = self.inner.remote_dispatcher.load();
        let Some(dispatcher) = dispatcher.as_deref() else {
            return Ok(WasmCheckpointBoundary::LocalStorage);
        };
        let Some(owners) = assignment.checkpoint_owners.as_ref() else {
            return Err(superseded());
        };
        if !owners.executors.contains(dispatcher.local_node_id()) {
            return Err(superseded());
        }
        Ok(WasmCheckpointBoundary::assigned(owners.replicas.clone()))
    }

    /// Write a captured checkpoint to this node's stable storage, and offer it to the replicas its
    /// boundary names once it is there.
    pub(in crate::runtime) async fn persist_wasm_checkpoint(
        &self,
        state: &ReplicatedWasmProcessorState,
        captured: CapturedWasmCheckpoint,
        deadline: Instant,
    ) -> error_stack::Result<LocallyDurableWasmCheckpoint, StateReplicationError> {
        let placement = &state.placement;
        let revision = captured.revision();
        let failed = || StateReplicationError::Persist {
            placement: placement.clone(),
            lsm: revision,
        };
        if self.inner.fault_injection.wasm_checkpoint_storage_fails() {
            return Err(Report::new(failed()));
        }
        // A runtime without a state store, which only unit tests construct, has no stable storage
        // for a checkpoint to reach.
        if let Some(store) = self.inner.state_store.as_ref() {
            let written = nervix_primitives::time::timeout_at(
                deadline,
                store.persist_wasm_checkpoint(placement, captured.saved()),
            )
            .await;
            match written {
                Ok(written) => written.change_context_lazy(failed)?,
                Err(_elapsed) => {
                    return Err(Report::new(failed()).attach_printable(
                        "the checkpoint deadline passed before its write reached stable storage",
                    ));
                }
            }
        }
        let durable = state.record_locally_durable(captured);
        if let WasmCheckpointBoundary::Replicas(_) = durable.boundary() {
            self.announce_checkpoint(placement, state.replication(), revision);
        }
        Ok(durable)
    }

    /// Wait until every replica the checkpoint's boundary names holds it on its stable storage.
    ///
    /// The replicas follow the committed schedule while the checkpoint waits, so a replaced replica
    /// is replaced in the wait, but a checkpoint never completes with fewer replicas than it was
    /// captured for, and never after this node stopped executing the processor.
    pub(in crate::runtime) async fn confirm_wasm_checkpoint(
        &self,
        state: &ReplicatedWasmProcessorState,
        durable: LocallyDurableWasmCheckpoint,
        deadline: Instant,
    ) -> error_stack::Result<CompletedWasmCheckpoint, StateReplicationError> {
        let placement = &state.placement;
        let revision = durable.revision();
        let WasmCheckpointBoundary::Replicas(captured_replicas) = durable.boundary().clone() else {
            return Ok(durable.completed());
        };
        let mut replicas = captured_replicas;
        loop {
            nervix_primitives::task::consume_budget().await;
            let progressed = state.replication().progress_signal().notified();
            tokio::pin!(progressed);
            progressed.as_mut().enable();
            let assigned = self.wasm_checkpoint_boundary(state)?;
            replicas = replicas.followed(assigned).map_err(|shrunk| {
                Report::new(StateReplicationError::ReplicaPlanShrunk {
                    placement: placement.clone(),
                    lsm: revision,
                    required: shrunk.required,
                    assigned: shrunk.assigned,
                })
            })?;
            let awaiting = state.replicas_awaiting(&replicas, revision);
            if awaiting.is_empty() {
                return Ok(durable.completed());
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(Report::new(StateReplicationError::ReplicaConfirmation {
                    placement: placement.clone(),
                    lsm: revision,
                    awaiting: AwaitedReplicas(awaiting),
                }));
            }
            let recheck = now
                .checked_add(self.replica_confirmation_recheck())
                .assured("a recheck interval of a fraction of a second stays within Instant")
                .min(deadline);
            nervix_primitives::select! {
                _ = &mut progressed => {}
                _ = sleep_until(recheck) => {}
            }
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "this operation installs, snapshots or retires retained execution state at \
                      an explicit lifetime boundary"
        )
    )]
    pub(in crate::runtime) fn replicated_wasm_processor_state(
        &self,
        placement: RuntimeStatePlacement,
    ) -> error_stack::Result<Arc<ReplicatedWasmProcessorState>, RuntimePersistenceError> {
        let transferred = self.take_transferred_runtime_state_snapshot(&placement)?;
        if transferred.is_none()
            && let Some(existing) = self.inner.replicated_wasm_processor_states.get(&placement)
        {
            return Ok(existing.clone());
        }
        let initial = match transferred {
            Some(snapshot) => Some(snapshot),
            None => self.stored_runtime_state_snapshot(&placement)?,
        };
        let catalog = self.branch_checkpoint_catalog(&placement);
        let assignment = self.state_assignment_for_unit(&placement.unit_ref());
        let state = Arc::new(
            ReplicatedWasmProcessorState::new(placement.clone(), initial, assignment)
                .cataloged(&catalog),
        );
        self.inner
            .replicated_wasm_processor_states
            .insert(placement.clone(), state.clone());
        self.publish_state_replication_route(
            &placement,
            ReplicatedState::WasmProcessor(state.clone()),
        );
        Ok(state)
    }
}
