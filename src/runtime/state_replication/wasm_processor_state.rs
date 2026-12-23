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

/// What proving that one branch's saved guest state restores needs besides the copy: the module the
/// guest is instantiated from, its limits and configuration, and the domain time its operations read.
struct WasmRestoreProof<'a> {
    compiled: &'a WasmCompiledBranchProcessor,
    module: WasmBranchModule,
    limits: nervix_models::WasmProcessorLimits,
    init: WasmBranchInit,
    execution_now: Timestamp,
}

impl WasmRestoreProof<'_> {
    /// Proves that the copy `read_copy` reads back, `copy_length` bytes of one branch's saved guest
    /// state, restores into a fresh guest of the proof's module, and discards the guest.
    ///
    /// The guest draws its memory from a share of `executor`'s state-read memory. The proof takes
    /// that share while it holds nothing, and only then reads the copy, which `read_copy` charges
    /// to restore metadata. Every operation takes the two classes in that order, so the proof never
    /// waits for state-read room while it holds the copy. The first share holds the module's
    /// initial memory and table and the copy, which the guest receives into its own memory. A guest
    /// that grows past its share is refused inside it; the proof then gives everything back and
    /// runs again within the share it found missing, so the share only grows, up to the whole
    /// class. Both charges are released when the proof returns.
    async fn run<Read, Copy>(
        self,
        executor: &Executor,
        copy_length: u64,
        mut read_copy: Read,
    ) -> OwnershipHandoffResult<()>
    where
        Read: FnMut() -> Copy,
        Copy: Future<
            Output = error_stack::Result<
                (PersistedRuntimeStateEntry, nervix_execution::Reservation),
                RuntimePersistenceError,
            >,
        >,
    {
        let Self {
            compiled,
            module,
            limits,
            init,
            execution_now,
        } = self;
        let restore = || OwnershipHandoffError::WasmRestore {
            processor: module.processor.clone(),
        };
        let mut share = nervix_primitives::expect_lint!(
            nervix::clamped_arithmetic,
            "a share past a u64 byte count is as impossible to reserve as u64::MAX bytes",
            compiled.initial_guest_bytes().saturating_add(copy_length)
        );
        loop {
            nervix_primitives::task::consume_budget().await;
            let allowance = executor
                .reserve_allowance(MemoryClass::StateRead, share)
                .await
                .change_context_lazy(restore)?;
            let (snapshot, _charge) = read_copy().await.change_context_lazy(restore)?;
            let saved =
                RestorableGuestState::of_snapshot(&snapshot).change_context_lazy(restore)?;
            let proved = compiled
                .instantiate_branch(
                    &allowance,
                    module.clone(),
                    limits,
                    init.clone(),
                    execution_now,
                    saved,
                )
                .await;
            if let Some(needed) = allowance.allowance_shortfall(MemoryClass::StateRead) {
                share = needed;
                continue;
            }
            proved.change_context_lazy(restore)?;
            return Ok(());
        }
    }
}

impl Runtime {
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
        let mut assignments = Some(self.state_assignment_publications());
        loop {
            nervix_primitives::task::consume_budget().await;
            let progressed = replication.progress_signal().notified();
            tokio::pin!(progressed);
            progressed.as_mut().enable();
            if let Some(assignments) = assignments.as_mut() {
                assignments.borrow_and_update();
            }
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
            // A replica that is slow to confirm, while it lives, costs the reset latency: a changed
            // assignment follows a replaced replica, and only a shrunk plan or a superseded route
            // ends the wait.
            nervix_primitives::select! {
                _ = &mut progressed => {}
                published = Self::next_assignment_publication(&mut assignments) => {
                    if !published {
                        assignments = None;
                    }
                }
            }
        }
    }

    /// Wait for the next change of a state assignment this node publishes, which may replace a
    /// replica a checkpoint waits for, through `assignments`, the subscription a waiter took before
    /// it read the assignment. Returns `false` once the announcements end, and never returns
    /// without a subscription.
    async fn next_assignment_publication(assignments: &mut Option<watch::Receiver<u64>>) -> bool {
        match assignments.as_mut() {
            Some(assignments) => assignments.changed().await.is_ok(),
            None => std::future::pending().await,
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
            let ParametrizedProcessorOperationSpec::WasmProcessor { output_routes, .. } =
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
        let ParametrizedProcessorOperationSpec::WasmProcessor {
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
            let module = WasmBranchModule {
                processor: scheduled.identifier.clone(),
                branch: placement.branch_key.clone(),
                // A proof restores the copy into a guest it then discards, and makes no save.
                lifetime: nervix_branches::BranchLifetime::new(None),
                resource: pinned.clone(),
                file: file.clone(),
            };
            let execution_now = domain_clock.snapshot().change_context_lazy(restore)?.now();
            let proof = WasmRestoreProof {
                compiled: &compiled,
                module,
                limits: *limits,
                init,
                execution_now,
            };
            proof
                .run(self.executor(), copy.length(), || {
                    self.read_prepared_copy(placement, copy)
                })
                .await?;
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
        if !assignment.identity.names(placement.state) {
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
            store
                .persist_wasm_checkpoint(placement, captured.saved())
                .await
                .change_context_lazy(failed)?;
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
    /// captured for, and never after this node stopped executing the processor. A replica that is
    /// slow to confirm, while it lives, costs the checkpoint latency and never fails it.
    pub(in crate::runtime) async fn confirm_wasm_checkpoint(
        &self,
        state: &ReplicatedWasmProcessorState,
        durable: LocallyDurableWasmCheckpoint,
    ) -> error_stack::Result<CompletedWasmCheckpoint, StateReplicationError> {
        let placement = &state.placement;
        let revision = durable.revision();
        let WasmCheckpointBoundary::Replicas(captured_replicas) = durable.boundary().clone() else {
            return Ok(durable.completed());
        };
        let mut replicas = captured_replicas;
        let mut assignments = Some(self.state_assignment_publications());
        loop {
            nervix_primitives::task::consume_budget().await;
            let progressed = state.replication().progress_signal().notified();
            tokio::pin!(progressed);
            progressed.as_mut().enable();
            if let Some(assignments) = assignments.as_mut() {
                assignments.borrow_and_update();
            }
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
            nervix_primitives::select! {
                _ = &mut progressed => {}
                published = Self::next_assignment_publication(&mut assignments) => {
                    if !published {
                        assignments = None;
                    }
                }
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
        self.resumed_wasm_processor_state(placement, None)
    }

    /// End the guest state of a branch its partition removed, as `removal` decided for the save
    /// the branch's state holds ([`nervix_branches::BranchLifetime::removal`]). A save the branch's
    /// own lifetime, or one that has ended, made ends with it: this node withdraws the state it
    /// keeps for the branch and its replication route, and removes the save from its storage. A
    /// replica removes its copy once the branch lifecycle it holds no longer names the branch. A
    /// save of a later lifetime of the key lives on with that lifetime, and is left as it is.
    ///
    /// The unit begins no later lifetime of the key before this branch has ended, so nothing
    /// saves under the placement while its save is removed.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a removed branch's guest state ends once, as its branch task ends"
        )
    )]
    pub(in crate::runtime) fn retire_removed_wasm_guest_state(
        &self,
        state: &Arc<ReplicatedWasmProcessorState>,
        removal: nervix_branches::StateRemoval,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        if let nervix_branches::StateRemoval::Leave = removal {
            return Ok(());
        }
        let placement = &state.placement;
        self.inner.state_replication_routing.retire(placement);
        self.inner
            .replicated_wasm_processor_states
            .remove_if(placement, |_, held| Arc::ptr_eq(held, state));
        match self.inner.state_store.as_ref() {
            Some(store) => store.remove_wasm_guest_state(placement),
            None => Ok(()),
        }
    }

    /// Remove the stored saves of the WASM branches among `ended`, the replica checkpoints an
    /// installed branch lifecycle no longer names: a WASM branch's guest state ends with the branch,
    /// on the replicas as on its owner.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "a replica's lifecycle installation prunes the checkpoints of the branches \
                      it no longer names"
        )
    )]
    pub(super) fn retire_ended_replica_wasm_guest_states(
        &self,
        ended: &[RuntimeStatePlacement],
    ) -> RuntimeStateResult<()> {
        let Some(store) = self.inner.state_store.as_ref() else {
            return Ok(());
        };
        for placement in ended {
            if let RuntimeState::WasmProcessor { .. } = placement.state {
                store
                    .remove_wasm_guest_state(placement)
                    .change_context(RuntimeStateOperationError::Persistence)?;
            }
        }
        Ok(())
    }

    /// End this owner's guest state of `placement`, a generation a reset of its branch replaced:
    /// its replication route, the state its branch held and its stored save.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a committed reset of one branch ends the generation it replaced once"
        )
    )]
    pub(in crate::runtime) fn retire_superseded_wasm_guest_state(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> error_stack::Result<(), RuntimePersistenceError> {
        self.inner.state_replication_routing.retire(placement);
        self.inner
            .replicated_wasm_processor_states
            .remove(placement);
        match self.inner.state_store.as_ref() {
            Some(store) => store.remove_wasm_guest_state(placement),
            None => Ok(()),
        }
    }

    /// [`Self::replicated_wasm_processor_state`] for the unit starting on this node, from
    /// `resumed`, the copy a transfer left that the unit read with `read_transferred_copy`.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "this operation installs, snapshots or retires retained execution state at \
                      an explicit lifetime boundary"
        )
    )]
    pub(in crate::runtime) fn resumed_wasm_processor_state(
        &self,
        placement: RuntimeStatePlacement,
        resumed: Option<PersistedRuntimeStateEntry>,
    ) -> error_stack::Result<Arc<ReplicatedWasmProcessorState>, RuntimePersistenceError> {
        let transferred = self.take_transferred_runtime_state(&placement, resumed)?;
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
                .change_context(RuntimePersistenceError::DecodeState)?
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

#[cfg(test)]
mod tests {
    use nervix_execution::{CapacityWaits, Executor, MemoryClass};
    use nervix_primitives::sync::atomic::{AtomicU64, Ordering};
    use nervix_wasm::{WasmProcessorSchema, WasmRuntime, WasmRuntimeConfig};
    use nonzero_ext::nonzero;

    use super::*;

    /// A guest whose `nervix_load_state` runs `load`, and whose every other export succeeds without
    /// emitting anything.
    fn guest(load: &str) -> String {
        format!(
            r#"
            (module
                (memory (export "memory") 1)
                (func (export "nervix_buffer_ptr") (result i32) i32.const 1024)
                (func (export "nervix_alloc") (param i32) (result i32) i32.const 1024)
                (func (export "nervix_init") (param i32 i32) (result i32) i32.const 0)
                (func (export "nervix_current_domain_time_nanos") (result i64) i64.const 0)
                (func (export "nervix_process_batch") (param i32 i32) (result i32) i32.const 0)
                (func (export "nervix_on_timeout") (param i64) (result i32) i32.const 0)
                (func (export "nervix_flush") (result i32) i32.const 0)
                (func (export "nervix_read_emit") (result i32) i32.const 0)
                (func (export "nervix_dump_state") (result i32) i32.const 0)
                (func (export "nervix_load_state") (param i32 i32) (result i32) {load})
                (func (export "nervix_reset_state") (result i32) i32.const 0)
                (func (export "nervix_describe_state") (result i32) i32.const 0)
                (func (export "nervix_global_error_ptr") (result i32) i32.const 2048)
                (func (export "nervix_global_error_len") (result i32) i32.const 0)
                (func (export "nervix_clear_global_error") (result i32) i32.const 0)
            )
            "#
        )
    }

    async fn compiled(executor: &Executor, wat: String) -> WasmCompiledBranchProcessor {
        let runtime = WasmRuntime::new(WasmRuntimeConfig::default())
            .assured("the default WASM runtime configures");
        let compiled = runtime
            .compile_processor(executor, wat)
            .await
            .assured("the fixture module compiles");
        WasmCompiledBranchProcessor {
            compiled: Arc::new(compiled),
        }
    }

    /// The proof of one unparametrized branch of `compiled`.
    fn proof(compiled: &WasmCompiledBranchProcessor) -> WasmRestoreProof<'_> {
        WasmRestoreProof {
            compiled,
            module: WasmBranchModule {
                processor: ModelName::parse("counting_guest").assured("a literal name"),
                branch: None,
                lifetime: nervix_branches::BranchLifetime::new(None),
                resource: ResourceId::new(
                    DomainName::parse("events").assured("a literal domain"),
                    ResourceName::parse("counting_guest").assured("a literal name"),
                    1,
                ),
                file: "guest.wasm".to_string(),
            },
            limits: nervix_models::WasmProcessorLimits {
                max_fuel: nonzero!(1_000_000u64),
                max_memory_bytes: nonzero!(16_777_216u64),
                max_table_elements: 0,
            },
            init: WasmBranchInit {
                domain_name: "events".to_string(),
                domain_type: "runtime".to_string(),
                branch_key: None,
                input_schema: WasmProcessorSchema {
                    name: "counts".to_string(),
                    fields: Vec::new(),
                },
                output_schemas: Vec::new(),
            },
            execution_now: Timestamp::from_unix_nanos(0),
        }
    }

    /// One branch's saved guest state, as the store keeps it.
    fn saved_copy() -> PersistedRuntimeStateEntry {
        PersistedRuntimeStateEntry {
            lineage: nervix_models::CheckpointLineage::new(0),
            lsm: 3,
            payload: crate::runtime::wasm_guest_save::GuestSave::new(
                nervix_branches::BranchLifetime::new(None),
                b"saved counters".to_vec(),
            )
            .encode(),
        }
    }

    /// Reads `copy` back as the store does, under one restore metadata charge of its length, and
    /// counts the reads in `reads`.
    async fn read_copy(
        executor: &Executor,
        copy: &PersistedRuntimeStateEntry,
        reads: &AtomicU64,
    ) -> error_stack::Result<
        (PersistedRuntimeStateEntry, nervix_execution::Reservation),
        RuntimePersistenceError,
    > {
        reads.fetch_add(1, Ordering::Relaxed);
        let length = u64::try_from(copy.payload.len()).assured("a fixture copy's length fits u64");
        let charge = executor
            .reserve(MemoryClass::RestoreMetadata, length)
            .await
            .change_context(RuntimePersistenceError::StorageAdmission)?;
        Ok((copy.clone(), charge))
    }

    #[nervix_primitives::test]
    async fn a_restore_proof_waits_for_its_guest_memory_before_it_holds_the_copy() {
        let executor = Executor::default();
        let waits = CapacityWaits::new();
        let reporting = executor.reporting_waits_to(&waits);
        let compiled = compiled(&executor, guest("i32.const 0")).await;
        let copy = saved_copy();
        let length = u64::try_from(copy.payload.len()).assured("a fixture copy's length fits u64");
        let capacity = executor.memory(MemoryClass::StateRead).capacity_bytes;
        let full = executor
            .try_reserve(MemoryClass::StateRead, capacity)
            .assured("an idle class holds its whole capacity");
        let reads = AtomicU64::new(0);

        let mut proved = std::pin::pin!(proof(&compiled).run(&reporting, length, || {
            read_copy(&reporting, &copy, &reads)
        }));
        nervix_primitives::select! {
            biased;
            _ = &mut proved => panic!("a proof the class has no room for must wait"),
            () = waits.began() => {}
        }

        assert_eq!(
            executor.memory(MemoryClass::RestoreMetadata).reserved_bytes,
            0,
            "a proof waiting for state-read room holds no restore metadata"
        );
        assert_eq!(
            reads.load(Ordering::Relaxed),
            0,
            "the copy is read only after the share"
        );
        drop(full);
        proved.await.expect("the saved state restores");
        assert_eq!(reads.load(Ordering::Relaxed), 1);
        assert_eq!(executor.memory(MemoryClass::StateRead).reserved_bytes, 0);
        assert_eq!(
            executor.memory(MemoryClass::RestoreMetadata).reserved_bytes,
            0
        );
    }

    #[nervix_primitives::test]
    async fn a_restore_proof_whose_guest_outgrows_its_share_runs_again_within_a_larger_one() {
        let executor = Executor::default();
        let compiled = compiled(&executor, guest("i32.const 4 memory.grow drop i32.const 0")).await;
        let copy = saved_copy();
        let length = u64::try_from(copy.payload.len()).assured("a fixture copy's length fits u64");
        let reads = AtomicU64::new(0);

        proof(&compiled)
            .run(&executor, length, || read_copy(&executor, &copy, &reads))
            .await
            .expect("the saved state restores within the larger share");

        assert_eq!(
            reads.load(Ordering::Relaxed),
            2,
            "a guest that grew past its share is restored again within a larger one"
        );
        assert_eq!(executor.memory(MemoryClass::StateRead).reserved_bytes, 0);
        assert_eq!(
            executor.memory(MemoryClass::RestoreMetadata).reserved_bytes,
            0
        );
    }
}
