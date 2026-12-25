//! Layer: data plane.
//! Owns: building the guest state of a WASM processor's branches from what this node holds, the
//! check that this node still holds the lifetime and the ownership a save belongs to, and handoff
//! restore validation.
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
        reason = "guest state is installed, resumed and proven restorable for one exact \
                  guest-state generation"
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

    /// Refuse a save of `state` once this node lost the lifetime or the ownership it belongs to.
    /// The branch task asks before each save.
    ///
    /// A branch task can outlive the schedule it was built from: an owner replacement or a state
    /// transition publishes a new generation, or another owner, while its last callback is still
    /// running. Nothing restores the lifetime a save of such a branch belongs to, so the save is
    /// refused before anything offers or writes it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "each guest save reads the assignment its branch resolved when it started"
        )
    )]
    pub(in crate::runtime) fn check_wasm_state_authority(
        &self,
        state: &ReplicatedWasmProcessorState,
    ) -> error_stack::Result<(), StateReplicationError> {
        let placement = state.placement();
        let superseded = || {
            Report::new(StateReplicationError::Superseded {
                placement: placement.clone(),
            })
        };
        let assignment = state.assignment().load();
        let Some(assignment) = assignment.as_ref() else {
            return Err(superseded());
        };
        if !assignment.identity.names(placement.state) {
            return Err(superseded());
        }
        let dispatcher = self.inner.remote_dispatcher.load();
        let Some(dispatcher) = dispatcher.as_deref() else {
            return Ok(());
        };
        let Some(owners) = assignment.checkpoint_owners.as_ref() else {
            return Err(superseded());
        };
        if !owners.executors.contains(dispatcher.local_node_id()) {
            return Err(superseded());
        }
        Ok(())
    }

    /// The guest state this node keeps in memory for `placement`, unless its disk has a newer copy.
    ///
    /// The state of a branch that left its unit is on the disk alone. A node that lost the unit
    /// keeps its own state under the history it owned the unit in, so whatever it stored of the
    /// next owner's is newer.
    fn resident_wasm_processor_state(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> error_stack::Result<Option<Arc<ReplicatedWasmProcessorState>>, RuntimePersistenceError>
    {
        let Some(existing) = self.inner.replicated_wasm_processor_states.get(placement) else {
            return Ok(None);
        };
        let existing = existing.clone();
        let Some(resident) = existing.resident_revision() else {
            return Ok(None);
        };
        if let Some(store) = self.inner.state_store.as_ref()
            && store.latest_checkpoint_revision(placement)? > Some(resident)
        {
            return Ok(None);
        }
        Ok(Some(existing))
    }

    /// The stored copy the guest state of `placement` starts from, read whole off the async
    /// workers under a charge of its exact length: the one a transfer left, or the save of a branch
    /// that left its unit and whose key returns. `None` when the branch goes on from the state in
    /// memory, and when it starts from its stored copy as a restart does.
    pub(in crate::runtime) async fn read_guest_copy(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> error_stack::Result<Option<ResumedCopy>, RuntimePersistenceError> {
        if self.holds_transferred_copy(placement) {
            return self.read_selected_copy(placement).await;
        }
        let returns = self
            .inner
            .replicated_wasm_processor_states
            .contains_key(placement)
            && self.resident_wasm_processor_state(placement)?.is_none();
        if !returns {
            return Ok(None);
        }
        let Some(store) = self.inner.state_store.as_ref() else {
            return Ok(None);
        };
        let Some(stored) = store.selected_copy(placement)? else {
            return Ok(None);
        };
        let capacity = self
            .inner
            .executor
            .snapshot()
            .restore_metadata_memory
            .capacity_bytes;
        if stored.metadata.length > capacity {
            // No charge of the class could ever cover the copy, so it is read as a restart reads
            // it.
            return Ok(None);
        }
        drop(stored);
        self.read_selected_copy(placement).await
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
        let placement = state.placement();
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
    /// `resumed`, the copy the unit read with [`Self::read_guest_copy`].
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
        let read = self.take_transferred_runtime_state(&placement, resumed)?;
        let resident = if read.is_none() {
            self.resident_wasm_processor_state(&placement)?
        } else {
            None
        };
        let current_history = placement.checkpoint_lineage.current();
        if let Some(resident) = &resident
            && resident.placement().checkpoint_lineage.current() == current_history
        {
            return Ok(resident.clone());
        }
        let initial = match read {
            Some(snapshot) => Some(snapshot),
            None => self.stored_runtime_state_snapshot(&placement)?,
        };
        let catalog = self.branch_checkpoint_catalog(&placement);
        let assignment = self.state_assignment_for_unit(&placement.unit_ref());
        let state = Arc::new(
            ReplicatedWasmProcessorState::counted(placement.clone(), initial, assignment, self)
                .change_context(RuntimePersistenceError::DecodeState)?
                .cataloged(&catalog),
        );
        if let Some(former) = &resident {
            // The unit came back to this node without a copy newer than the one it kept. Going on
            // in the kept state would stamp every new save with the history that ended.
            state.carry_over(former);
        }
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

    use super::*;
    use crate::runtime::test_fixtures::counting_guest::CountingGuest;

    /// The proof of one unparametrized branch of `guest`.
    fn proof(guest: &CountingGuest) -> WasmRestoreProof<'_> {
        WasmRestoreProof {
            compiled: &guest.compiled,
            module: guest.module.clone(),
            limits: guest.limits,
            init: guest.init.clone(),
            execution_now: Timestamp::from_unix_nanos(0),
        }
    }

    /// One branch's saved guest state, as the store keeps it.
    fn saved_copy() -> PersistedRuntimeStateEntry {
        PersistedRuntimeStateEntry {
            lineage: nervix_models::CheckpointLineage::new(0),
            lsm: 3,
            payload: crate::runtime::wasm_guest_save::SealedGuestSave::new(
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
        let guest = CountingGuest::compile(&executor, "i32.const 0", "i32.const 0").await;
        let copy = saved_copy();
        let length = u64::try_from(copy.payload.len()).assured("a fixture copy's length fits u64");
        let capacity = executor.memory(MemoryClass::StateRead).capacity_bytes;
        let full = executor
            .try_reserve(MemoryClass::StateRead, capacity)
            .assured("an idle class holds its whole capacity");
        let reads = AtomicU64::new(0);

        let mut proved = std::pin::pin!(proof(&guest).run(&reporting, length, || {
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
        let growing_load = "i32.const 4 memory.grow drop i32.const 0";
        let guest = CountingGuest::compile(&executor, growing_load, "i32.const 0").await;
        let copy = saved_copy();
        let length = u64::try_from(copy.payload.len()).assured("a fixture copy's length fits u64");
        let reads = AtomicU64::new(0);

        proof(&guest)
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
