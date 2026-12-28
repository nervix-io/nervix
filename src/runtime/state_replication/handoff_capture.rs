//! Capture of the runtime state an ownership handoff transfers.
//!
//! Layer: data plane.
//!
//! - **Owns.** The final checkpoint of a frozen entity's live state and the persisted checkpoints
//!   its ownership handoff carries.
//! - **Depends on.** The entity's scheduled node task, replicated runtime-state carriers and the
//!   state store.
//! - **Must not know.** Plexus parsing, schedule planning or external connector configuration.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "an ownership handoff checkpoints and reads the frozen entity's state generation"
    )
)]

use super::*;

impl Runtime {
    pub(crate) async fn capture_selected_ownership_handoff_state(
        &self,
        coordination: &CoordinationIdentity,
        domain: &DomainName,
        entity: &NodeRef,
        unit: nervix_models::Unit,
        base_schedule_fingerprint: [u8; 32],
        selection: nervix_interconnect::OwnershipHandoffSelection,
    ) -> OwnershipHandoffResult<Vec<nervix_interconnect::OwnershipHandoffCheckpoint>> {
        let member = NodeUnitRef::new(entity.clone(), unit);
        if !self.entity_gate_operation_owns_unit(
            coordination,
            domain,
            &member,
            EntityGatePurpose::OwnershipHandoff,
        ) {
            return Err(OwnershipHandoffError::participant(format!(
                "coordination identity '{coordination}' does not hold the ownership gate for {} \
                 '{}'",
                entity.kind.as_str(),
                entity.identifier.as_str()
            )));
        }
        self.verify_local_handoff_schedule(domain, &member, base_schedule_fingerprint)?;
        match selection {
            nervix_interconnect::OwnershipHandoffSelection::Unit => {
                self.capture_frozen_ownership_handoff_state(coordination, domain, entity, unit)
                    .await
            }
            nervix_interconnect::OwnershipHandoffSelection::IngestorUnits {
                selection,
                checkpoints,
            } => {
                self.project_captured_ingestor_unit_state(
                    domain,
                    entity,
                    unit,
                    selection,
                    checkpoints,
                )
                .await
            }
        }
    }

    async fn capture_frozen_ownership_handoff_state(
        &self,
        coordination: &CoordinationIdentity,
        domain: &DomainName,
        entity: &NodeRef,
        unit: nervix_models::Unit,
    ) -> OwnershipHandoffResult<Vec<nervix_interconnect::OwnershipHandoffCheckpoint>> {
        let scheduled = self.ownership_handoff_scheduled_node(domain, entity)?;
        let source_is_passive = self
            .inner
            .executions
            .get(domain)
            .is_some_and(|execution| execution.passive_only);
        let matches_entity = |placement: &RuntimeStatePlacement| {
            placement.domain == *domain
                && placement.kind == entity.kind
                && placement.identifier == entity.identifier
                && placement.unit == unit
        };
        let final_branch_lru = if entity.kind == ModelKind::Parametrizer {
            if source_is_passive {
                None
            } else {
                Some(
                    self.copy_parametrizer_partition_for_move(coordination, domain, entity, unit)
                        .await
                        .map_err(|error| OwnershipHandoffError::checkpoint(error.to_string()))?,
                )
            }
        } else if entity.kind.is_processor() {
            let commands = {
                let execution = self.inner.executions.get(domain).ok_or_else(|| {
                    OwnershipHandoffError::checkpoint(format!(
                        "domain '{}' has no active execution while checkpointing {} '{}'",
                        domain.as_str(),
                        entity.kind.as_str(),
                        entity.identifier.as_str()
                    ))
                })?;
                let commands = execution
                    .node_tasks
                    .get(&NodeUnitRef::new(entity.clone(), unit))
                    .map(|task| task.commands.clone());
                if commands.is_none() && !execution.passive_only {
                    return Err(OwnershipHandoffError::checkpoint(format!(
                        "{} '{}' has no local task while checkpointing ownership",
                        entity.kind.as_str(),
                        entity.identifier.as_str()
                    )));
                }
                commands
            };
            match commands {
                Some(commands) => Some(
                    ScheduledNodeTask::checkpoint_via(
                        &commands,
                        UnitCheckpointPurpose::OwnershipHandoff {
                            coordination: coordination.clone(),
                        },
                    )
                    .await?,
                ),
                None => None,
            }
        } else {
            self.checkpoint_entrypoint_branch_lifecycle(domain, entity, unit)
                .await?
        };
        let mut checkpoints = Vec::new();
        // Branch states leave their maps before they are encoded, so an encode never holds a map
        // shard that a branch appearing or leaving elsewhere has to write.
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let mut deduplicators = Vec::new();
        for state in self.inner.replicated_deduplicator_states.iter() {
            if matches_entity(state.key()) {
                deduplicators.push((state.key().clone(), state.value().clone()));
            }
        }
        for (placement, state) in deduplicators {
            let snapshot = state
                .latest_snapshot()
                .change_context(OwnershipHandoffError::Persistence)?;
            checkpoints.push((placement, snapshot));
        }
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let kafka_offsets = self
            .inner
            .replicated_kafka_offset_states
            .iter()
            .filter(|state| matches_entity(state.key()))
            .map(|state| {
                (
                    state.key().clone(),
                    ReplicatedKafkaOffsetState::read(state.value()),
                )
            })
            .collect::<Vec<_>>();
        for (placement, state) in kafka_offsets {
            nervix_primitives::task::consume_budget().await;
            let _capture = state.start_coordination().capture_guard().await;
            checkpoints.push((
                placement,
                state
                    .latest_snapshot()
                    .change_context(OwnershipHandoffError::Persistence)?,
            ));
        }
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let mut windows = Vec::new();
        for state in self.inner.replicated_window_processor_states.iter() {
            if matches_entity(state.key()) {
                windows.push((state.key().clone(), state.value().clone()));
            }
        }
        for (placement, state) in windows {
            nervix_primitives::task::consume_budget().await;
            let snapshot = state
                .latest_snapshot(&self.inner.executor)
                .await
                .change_context(OwnershipHandoffError::Persistence)?;
            checkpoints.push((placement, snapshot));
        }
        for state in self.inner.replicated_branch_aggregated_states.iter() {
            if matches_entity(state.key()) {
                checkpoints.push((
                    state.key().clone(),
                    state
                        .latest_snapshot(&self.inner.metrics)
                        .change_context(OwnershipHandoffError::Persistence)?,
                ));
            }
        }
        if entity.kind.keeps_branch_lifecycle() {
            let branch_lru = self
                .run_state_placement_for_unit(
                    domain,
                    RuntimeStateKind::BranchLru,
                    entity.kind,
                    entity.identifier.clone(),
                    unit,
                    None,
                )
                .change_context_lazy(|| OwnershipHandoffError::StatePlacement {
                    kind: entity.kind,
                    identifier: entity.identifier.clone(),
                })?;
            match final_branch_lru {
                Some(snapshot) => checkpoints.push((branch_lru.clone(), snapshot)),
                None => {
                    if let Some(held) = self.held_branch_lifecycle(&branch_lru) {
                        checkpoints.push((branch_lru.clone(), held.snapshot().clone()));
                    } else if let Some(store) = self.inner.state_store.as_ref()
                        && let Some(snapshot) = store
                            .latest_snapshot(&branch_lru)
                            .change_context(OwnershipHandoffError::Persistence)?
                    {
                        checkpoints.push((branch_lru.clone(), snapshot));
                    }
                }
            }
            if source_is_passive
                && !checkpoints
                    .iter()
                    .any(|(placement, _)| placement == &branch_lru)
            {
                let lineage = branch_lru.checkpoint_lineage.current();
                checkpoints.push((
                    branch_lru,
                    PersistedRuntimeStateEntry {
                        lineage,
                        lsm: 0,
                        payload: encode_branch_lru_snapshot(&[], None).map_err(|error| {
                            OwnershipHandoffError::checkpoint(error.to_string())
                        })?,
                    },
                ));
            }
        }
        let branch_lifecycle = checkpoints
            .iter()
            .find(|(placement, _)| placement.state.kind() == RuntimeStateKind::BranchLru)
            .map(|(_, snapshot)| snapshot);
        let expected =
            self.expected_ownership_handoff_placements(domain, &scheduled, unit, branch_lifecycle)?;
        checkpoints.retain(|(placement, _)| expected.contains(placement));
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let captured = checkpoints
            .iter()
            .map(|(placement, _)| placement.clone())
            .collect::<HashSet<_>>();
        let missing = |placement: &RuntimeStatePlacement| {
            OwnershipHandoffError::checkpoint(format!(
                "final {:?} checkpoint is missing for {} '{}'",
                placement.state,
                entity.kind.as_str(),
                entity.identifier.as_str()
            ))
        };
        let mut described = Vec::new();
        for placement in expected.difference(&captured) {
            nervix_primitives::task::consume_budget().await;
            let stored = match placement.state.kind() {
                RuntimeStateKind::WasmProcessor => {
                    let guest = self
                        .store_guest_handoff_checkpoint(placement, source_is_passive)
                        .await?
                        .ok_or_else(|| missing(placement))?;
                    Some(guest)
                }
                RuntimeStateKind::Inferencer => {
                    self.store_inference_handoff_checkpoint(placement).await?
                }
                RuntimeStateKind::MaterializedRelay => {
                    self.store_materialized_handoff_checkpoint(placement)
                        .await?
                }
                _ => None,
            };
            if let Some(stored) = stored {
                described.push((placement.clone(), stored));
                continue;
            }
            let latest = self.uncaptured_handoff_checkpoint(placement).await?;
            let snapshot = if let Some(snapshot) = latest {
                snapshot
            } else if source_is_passive {
                self.empty_ownership_handoff_snapshot(placement)?
            } else {
                return Err(missing(placement));
            };
            checkpoints.push((placement.clone(), snapshot));
        }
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
        for (placement, snapshot) in &mut checkpoints {
            if placement.state.kind() == RuntimeStateKind::BranchLru && !source_is_passive {
                // A retained empty lifecycle can predate this owner's committed run. The live
                // owner is handing off that lifecycle now; the by-value capture and the stored
                // copy must name the same current history.
                snapshot.lineage = placement.checkpoint_lineage.current();
                self.persist_branch_lru_snapshot(placement.clone(), snapshot.clone())
                    .change_context(OwnershipHandoffError::Persistence)?;
            } else if let Some(store) = self.inner.state_store.as_ref() {
                store
                    .persist_captured_snapshot(placement, snapshot)
                    .change_context(OwnershipHandoffError::Persistence)?;
                self.announce_stored_checkpoint(placement, snapshot.lsm);
            }
        }
        // Each checkpoint is now on this node's store, which describes it without holding its
        // payload; the capture's own copy is released here.
        for (placement, snapshot) in checkpoints {
            let revision = snapshot.revision();
            drop(snapshot);
            let store = self.inner.state_store.as_ref().ok_or_else(|| {
                OwnershipHandoffError::checkpoint("this node has no state store to hand off from")
            })?;
            let selected = store
                .selected_copy(&placement)
                .change_context(OwnershipHandoffError::Persistence)?;
            let stored = match selected {
                Some(copy) if copy.metadata.revision() == revision => copy,
                selected => {
                    return Err(OwnershipHandoffError::checkpoint(format!(
                        "{placement} no longer holds its captured revision {revision:?}; selected \
                         revision is {:?}",
                        selected.map(|copy| copy.metadata.revision())
                    )));
                }
            };
            described.push((
                placement,
                crate::runtime::state_checkpoint_transfer::envelope_of(stored.metadata),
            ));
        }
        described.sort_by(|(left, _), (right, _)| {
            u8::from(left.state.kind())
                .cmp(&u8::from(right.state.kind()))
                .then_with(|| {
                    left.branch_key
                        .as_ref()
                        .map(BranchKey::as_str)
                        .cmp(&right.branch_key.as_ref().map(BranchKey::as_str))
                })
        });
        Ok(described
            .into_iter()
            .map(
                |(placement, snapshot)| nervix_interconnect::OwnershipHandoffCheckpoint {
                    placement: placement.to_remote(),
                    snapshot,
                },
            )
            .collect())
    }

    /// Seal the frozen relay to staging and copy its artifact to the state store one piece at a
    /// time. A stopped relay already has its selected copy in the store.
    async fn store_materialized_handoff_checkpoint(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> OwnershipHandoffResult<Option<nervix_interconnect::StateSnapshotEnvelope>> {
        let store = self.inner.state_store.as_ref().ok_or_else(|| {
            OwnershipHandoffError::checkpoint("this node has no state store to hand off from")
        })?;
        let live = self
            .inner
            .replicated_materialized_stream_states
            .get(placement)
            .map(|state| ReplicatedMaterializedRelayState::read(state.value()));
        let mut captured = None;
        if let Some(live) = live {
            let sealed = live
                .seal_after(&self.inner.executor, &self.inner.snapshot_staging, None)
                .await
                .map_err(|error| OwnershipHandoffError::checkpoint(error.to_string()))?
                .ok_or_else(|| {
                    OwnershipHandoffError::checkpoint(
                        "the materialized relay state produced no checkpoint generation",
                    )
                })?;
            let revision = nervix_models::CheckpointRevision::new(
                sealed.descriptor.lineage,
                sealed.descriptor.revision,
            );
            store
                .persist_handoff_artifact(placement, revision, sealed.artifact)
                .await
                .change_context(OwnershipHandoffError::Persistence)?;
            captured = Some(revision);
        }
        let selected = store
            .selected_copy(placement)
            .change_context(OwnershipHandoffError::Persistence)?;
        if let Some(captured) = captured
            && !selected
                .as_ref()
                .is_some_and(|copy| copy.metadata.revision() == captured)
        {
            return Err(OwnershipHandoffError::checkpoint(format!(
                "{placement} no longer holds its captured revision {captured:?}; selected \
                 revision is {:?}",
                selected.map(|copy| copy.metadata.revision())
            )));
        }
        let Some(stored) = selected else {
            return Ok(None);
        };
        self.announce_stored_checkpoint(placement, stored.metadata.lsm);
        let envelope = crate::runtime::state_checkpoint_transfer::envelope_of(stored.metadata);
        Ok(Some(envelope))
    }

    /// Get the guest state a handoff carries for `placement` onto this node's store, and describe
    /// it there.
    ///
    /// The freeze has just had a guest that runs here save, so the store takes the branch's newest
    /// save, one branch at a time and without another copy of its bytes. A branch without a running
    /// guest carries what the store holds. A guest that has saved nothing carries an empty copy,
    /// from which the new owner starts it as new.
    ///
    /// `None` when this node knows neither the branch nor a copy of its state, which only the
    /// `source_is_passive` handoff of a stopped domain takes for a guest that has saved nothing.
    pub(in crate::runtime) async fn store_guest_handoff_checkpoint(
        &self,
        placement: &RuntimeStatePlacement,
        source_is_passive: bool,
    ) -> OwnershipHandoffResult<Option<nervix_interconnect::StateSnapshotEnvelope>> {
        let store = self.inner.state_store.as_ref().ok_or_else(|| {
            OwnershipHandoffError::checkpoint("this node has no state store to hand off from")
        })?;
        let live = self
            .inner
            .state_replication_routing
            .resolve(placement)
            .and_then(|route| route.state());
        let nothing_saved = if let Some(live) = &live
            && let ReplicatedState::WasmProcessor(state) = live.as_ref()
        {
            state.offer_newest();
            state
                .store_offered(store)
                .await
                .change_context(OwnershipHandoffError::Persistence)?;
            state.offered_revision().is_none()
        } else {
            let stored = store
                .latest_checkpoint_revision(placement)
                .change_context(OwnershipHandoffError::Persistence)?;
            source_is_passive && stored.is_none()
        };
        if nothing_saved {
            let unsaved =
                nervix_models::CheckpointRevision::new(placement.checkpoint_lineage.current(), 0);
            store
                .persist_shared_snapshot(placement, unsaved, Vec::new())
                .await
                .change_context(OwnershipHandoffError::Persistence)?;
        }
        let selected = store
            .selected_copy(placement)
            .change_context(OwnershipHandoffError::Persistence)?;
        let Some(stored) = selected else {
            return Ok(None);
        };
        self.announce_stored_checkpoint(placement, stored.metadata.lsm);
        Ok(Some(
            crate::runtime::state_checkpoint_transfer::envelope_of(stored.metadata),
        ))
    }

    /// Get the tensors a handoff carries for `placement`, a branch of a stateful inferencer, onto
    /// this node's store, and describe them there.
    ///
    /// The branch keeps its tensors only in its routed publication, which the freeze has just made
    /// current: it reflects every input the source admitted before the hold, while the store holds
    /// at most the last periodic snapshot. A replica that was told of an earlier copy can still
    /// fetch that one.
    ///
    /// `None` for a branch without a routed state, as in a stopped domain, which carries what the
    /// store holds.
    pub(in crate::runtime) async fn store_inference_handoff_checkpoint(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> OwnershipHandoffResult<Option<nervix_interconnect::StateSnapshotEnvelope>> {
        let live = self
            .inner
            .state_replication_routing
            .resolve(placement)
            .and_then(|route| route.state());
        let Some(live) = live else {
            return Ok(None);
        };
        let ReplicatedState::Inferencer(state) = live.as_ref() else {
            return Ok(None);
        };
        let store = self.inner.state_store.as_ref().ok_or_else(|| {
            OwnershipHandoffError::checkpoint("this node has no state store to hand off from")
        })?;
        let stored = state
            .describe_newest(None, None, store, &self.inner.executor)
            .await
            .change_context(OwnershipHandoffError::Persistence)?;
        let Some(stored) = stored else {
            return Err(OwnershipHandoffError::checkpoint(format!(
                "{placement} holds a stored checkpoint its running state never published"
            )));
        };
        self.announce_stored_checkpoint(placement, stored.metadata.lsm);
        Ok(Some(
            crate::runtime::state_checkpoint_transfer::envelope_of(stored.metadata),
        ))
    }

    /// The checkpoint a handoff carries for an expected placement that no walk of the frozen
    /// entity's state captured and no running guest or model stored.
    ///
    /// A reorderer branch keeps its held rows only in its routed publication, a correlator branch its
    /// waiting records, and both store their newest one first. Every other placement carries the
    /// newest checkpoint on this node's storage.
    pub(super) async fn uncaptured_handoff_checkpoint(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> OwnershipHandoffResult<Option<PersistedRuntimeStateEntry>> {
        let Some(store) = self.inner.state_store.as_ref() else {
            return Ok(None);
        };
        if matches!(
            placement.state.kind(),
            RuntimeStateKind::Reorderer | RuntimeStateKind::Correlator
        ) {
            return self.held_rows_handoff_checkpoint(placement, store).await;
        }
        store
            .latest_snapshot(placement)
            .change_context(OwnershipHandoffError::Persistence)
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "verifies a frozen owner's materialized checkpoint")
)]
mod tests {
    use std::io::Read as _;

    use nervix_execution::DataKind;
    use nervix_primitives::time::timeout;

    use super::*;
    use crate::runtime_schema::{RuntimeValue, test_runtime_row};

    #[nervix_primitives::test]
    async fn a_full_owner_counts_its_capture_until_the_handoff_copy_is_stored() {
        let directory = tempfile::tempdir().assured("the state directory opens");
        let database = fjall::Database::builder(directory.path())
            .open()
            .assured("the state database opens");
        let runtime = Runtime::with_persistence(Some(database), Duration::from_secs(3600))
            .assured("the runtime has a state store");
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: crate::runtime::domain("default"),
            state: nervix_interconnect::RuntimeState::MaterializedRelay {
                schema: nervix_models::SchemaFingerprint::from_digest([1; 32]),
            },
            kind: ModelKind::Relay,
            identifier: crate::runtime::named("profiles"),
            unit: nervix_models::Unit::SINGLE,
            branch_key: None,
        };
        let row = test_runtime_row([(
            "payload".to_string(),
            RuntimeValue::String("a".repeat(96 * 1024)),
        )]);
        let mut owner = runtime
            .replicated_materialized_stream_state(
                placement.clone(),
                row.arrow_schema(),
                None,
                Vec::new(),
                None,
            )
            .originator
            .assured("the state has a local owner");
        owner
            .update_last_by_timestamp(&None, row)
            .assured("the owner publishes a record");

        let executor = runtime.executor();
        let data = executor.data_limits().data.as_u64();
        let held = executor
            .try_reserve(
                DataKind::Source,
                executor.data_memory().available_bytes(DataKind::Source),
            )
            .assured("the rest of Data is held by the test");
        let quiesce = executor
            .try_reserve(
                DataKind::Quiesce,
                executor.data_limits().quiesce_extra.as_u64(),
            )
            .assured("the test also holds the Quiesce Extra");
        let before = executor.data_memory().total_bytes;
        let store = runtime
            .inner
            .state_store
            .as_ref()
            .assured("the owner has a store");
        let mut capture = std::pin::pin!(runtime.store_materialized_handoff_checkpoint(&placement));
        assert!(futures_util::poll!(capture.as_mut()).is_pending());
        assert_eq!(executor.data_memory().waiting_of(DataKind::Quiesce), 1);
        assert!(
            executor.data_memory().total_bytes > before,
            "the frozen generation is counted while the encoder waits"
        );
        assert!(
            store
                .selected_copy(&placement)
                .assured("the store reads")
                .is_none()
        );

        drop(quiesce);
        let described = timeout(Duration::from_secs(30), capture)
            .await
            .assured("the capture can finish while Data remains full")
            .assured("the capture succeeds")
            .assured("the capture selects a checkpoint");
        assert_eq!(executor.data_memory().total_bytes, data);
        assert!(described.length > 64 * 1024);
        let mut reader = store
            .checkpoint_reader(&placement)
            .assured("the store reads")
            .assured("the captured checkpoint is present");
        let mut payload = Vec::new();
        reader
            .read_to_end(&mut payload)
            .assured("all stored pieces read");
        assert_eq!(
            u64::try_from(payload.len()).assured("the fixture fits u64"),
            described.length
        );
        assert_eq!(blake3::hash(&payload).as_bytes(), &described.digest);
        drop(held);
    }
}
