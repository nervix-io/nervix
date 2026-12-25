//! Frozen intake-state projection and preparation for a new instance layout.
//!
//! Layer: data plane.
//! - **Owns.** Disjoint position and metric projections, branch-lifecycle joins and prepared cuts.
//! - **Depends on.** Typed execution identities, native checkpoint owners and the data-path
//!   semaphore.
//! - **Must not know.** Models, connector drivers, placement policy or schedule publication.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns frozen intake-state transformations")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "an entity gate freezes the source units until their prepared cut is installed"
    )
)]

use nervix_execution::{Cancellation, CpuForm, CpuSemaphore, MemoryClass, Reservation};
use nervix_interconnect::{
    IngestorUnitSelection, OwnershipHandoffCheckpoint, OwnershipHandoffInput, StateCheckpointRead,
};
use nervix_models::{NodeUnitRef, SchemaFingerprint, Unit};

use super::*;
use crate::{
    metrics::RuntimeMetricsSnapshot,
    runtime::{
        branch_aggregated_state::{
            BranchAggregatedRuntimeStateSnapshot, encode_branch_aggregated_snapshot,
        },
        kafka_offset_state::{
            IngestorOffsetCheckpoint, merge_offset_snapshots, project_offset_snapshot,
        },
    },
};

#[derive(Debug, thiserror::Error)]
enum IngestorUnitLayoutError {
    #[error("the target is not an instance within the declared layout")]
    Selection,
    #[error("the source checkpoint does not belong to the declared source unit")]
    Scope,
    #[error("the source unit inventory does not match the frozen execution revision")]
    SourceInventory,
    #[error("the source unit checkpoint inventory is incomplete or duplicated")]
    CheckpointInventory,
    #[error("a non-ingestor state component cannot be redistributed as intake state")]
    Component,
    #[error("the prepared state revision or allocation bound exceeds its integer range")]
    Bounds,
}

fn refuse(issue: IngestorUnitLayoutError) -> Report<OwnershipHandoffError> {
    Report::new(issue).change_context(OwnershipHandoffError::IngestorUnitLayout)
}

fn instance_index(selection: IngestorUnitSelection) -> OwnershipHandoffResult<u64> {
    match selection.unit.kind() {
        nervix_models::UnitKind::Instance(index) if index < selection.count.get() => Ok(index),
        _ => Err(refuse(IngestorUnitLayoutError::Selection)),
    }
}

/// The slice of one ingestor unit's state an ingestor layout handoff projected for one selection.
/// An ingestor's state is unparametrized, so the slice is named without a branch.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(in crate::runtime) struct ProjectedIngestorUnitSlice {
    unit: DomainNodeUnitRef,
    state: nervix_interconnect::RuntimeState,
    selection: IngestorUnitSelection,
}

impl ProjectedIngestorUnitSlice {
    /// The slice of `placement` projected for `selection`, or `None` for a placement of a branch,
    /// which no ingestor's state has.
    fn of(placement: &RuntimeStatePlacement, selection: IngestorUnitSelection) -> Option<Self> {
        if placement.branch_key.is_some() {
            return None;
        }
        Some(Self {
            unit: placement.unit_ref(),
            state: placement.state,
            selection,
        })
    }

    /// Whether the slice was projected from `unit`'s state.
    pub(in crate::runtime) fn is_of(&self, unit: &DomainNodeUnitRef) -> bool {
        self.unit == *unit
    }
}

fn project_checkpoint(
    placement: &RuntimeStatePlacement,
    mut snapshot: PersistedRuntimeStateEntry,
    selection: IngestorUnitSelection,
    cancellation: &Cancellation,
) -> OwnershipHandoffResult<PersistedRuntimeStateEntry> {
    let index = instance_index(selection)?;
    let nervix_models::UnitKind::Instance(source_index) = placement.unit.kind() else {
        return Err(refuse(IngestorUnitLayoutError::Selection));
    };
    snapshot.payload = match placement.state.kind() {
        RuntimeStateKind::KafkaOffset => {
            project_offset_snapshot(&snapshot.payload, selection, cancellation)
                .change_context(OwnershipHandoffError::IngestorUnitLayout)?
        }
        RuntimeStateKind::BranchAggregated => {
            let snapshot = decode_branch_aggregated_snapshot(&snapshot.payload)
                .change_context(OwnershipHandoffError::IngestorUnitLayout)?;
            encode_branch_aggregated_snapshot(&BranchAggregatedRuntimeStateSnapshot {
                metrics: snapshot.metrics.select_instances(index, selection.count),
            })
            .change_context(OwnershipHandoffError::IngestorUnitLayout)?
        }
        RuntimeStateKind::BranchLru if source_index % selection.count == index => snapshot.payload,
        RuntimeStateKind::BranchLru => encode_branch_lru_snapshot(&[], None)
            .change_context(OwnershipHandoffError::IngestorUnitLayout)?,
        _ => return Err(refuse(IngestorUnitLayoutError::Component)),
    };
    Ok(snapshot)
}

impl Runtime {
    pub(super) async fn project_captured_ingestor_unit_state(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        unit: Unit,
        selection: IngestorUnitSelection,
        checkpoints: Vec<OwnershipHandoffCheckpoint>,
    ) -> OwnershipHandoffResult<Vec<OwnershipHandoffCheckpoint>> {
        instance_index(selection)?;
        if entity.kind != ModelKind::Ingestor
            || !matches!(unit.kind(), nervix_models::UnitKind::Instance(_))
        {
            return Err(refuse(IngestorUnitLayoutError::Scope));
        }
        let scheduled = self.ownership_handoff_scheduled_node(domain, entity)?;
        let source_unit = scheduled
            .units
            .get(&unit)
            .ok_or_else(|| refuse(IngestorUnitLayoutError::SourceInventory))?;
        let source = source_unit
            .primary_node
            .as_ref()
            .ok_or_else(|| refuse(IngestorUnitLayoutError::SourceInventory))?;
        // The read keeps every checkpoint it fetched while it projects and describes them, so it
        // draws all of their restore metadata from one share it waits for while holding nothing,
        // starting from the checkpoints' described lengths; a read that needs more is made again
        // within the share it needed.
        let share = checkpoint_lengths(&checkpoints)?;
        let checkpoints = &checkpoints;
        self.inner
            .executor
            .within_allowance(MemoryClass::RestoreMetadata, share, |metadata| async move {
                let (snapshots, _charges) = self
                    .read_handoff_unit(
                        &metadata,
                        HandoffUnitSource {
                            domain,
                            entity,
                            unit,
                            source,
                        },
                        checkpoints.clone(),
                        None,
                    )
                    .await?;
                let store = self.inner.state_store.as_ref().ok_or_else(|| {
                    OwnershipHandoffError::participant(
                        "this node has no state store to project into",
                    )
                })?;
                let mut projected = Vec::with_capacity(snapshots.len());
                for (placement, snapshot) in snapshots {
                    nervix_primitives::task::consume_budget().await;
                    let slice = ProjectedIngestorUnitSlice::of(&placement, selection)
                        .ok_or_else(|| refuse(IngestorUnitLayoutError::Scope))?;
                    let (snapshot, charge) = self
                        .project_ingestor_unit_checkpoint(&placement, snapshot, selection)
                        .await?;
                    // The slice goes to this node's store once, before it is described, and every
                    // fetch of it reads it from there.
                    let copy = store
                        .write_held_copy(&placement, snapshot, charge)
                        .await
                        .change_context(OwnershipHandoffError::IngestorUnitLayout)?;
                    let snapshot =
                        crate::runtime::state_checkpoint_transfer::envelope_of(copy.metadata());
                    self.inner
                        .projected_ingestor_unit_copies
                        .insert(slice, copy);
                    projected.push(OwnershipHandoffCheckpoint {
                        placement: placement.to_remote(),
                        snapshot,
                    });
                }
                Ok(projected)
            })
            .await
            .change_context(OwnershipHandoffError::IngestorUnitLayout)?
    }

    /// The projected slice of `placement` for `selection` at revision `lsm` this node described,
    /// held in its store.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "each fetch of a projected slice resolves its stored copy once; its stream \
                      chunks read that copy",
            key = "one projected unit state and selection",
            bound = "one shard read to clone the held copy; no guard across await; entries \
                     bounded by the units a layout change projects"
        )
    )]
    pub(in crate::runtime) fn projected_ingestor_unit_copy(
        &self,
        placement: &RuntimeStatePlacement,
        selection: IngestorUnitSelection,
        lsm: u64,
    ) -> error_stack::Result<HeldCopy, StateReplicationError> {
        let absent = || {
            Report::new(StateReplicationError::Capture {
                placement: placement.clone(),
            })
        };
        let Some(slice) = ProjectedIngestorUnitSlice::of(placement, selection) else {
            return Err(absent());
        };
        let Some(copy) = self.inner.projected_ingestor_unit_copies.get(&slice) else {
            return Err(absent());
        };
        if copy.lsm() != lsm {
            return Err(absent());
        }
        Ok(copy.clone())
    }

    pub(in crate::runtime) async fn project_ingestor_unit_checkpoint(
        &self,
        placement: &RuntimeStatePlacement,
        snapshot: PersistedRuntimeStateEntry,
        selection: IngestorUnitSelection,
    ) -> OwnershipHandoffResult<(PersistedRuntimeStateEntry, Reservation)> {
        let length = u64::try_from(snapshot.payload.len())
            .map_err(|_| refuse(IngestorUnitLayoutError::Bounds))?;
        let reservation = self
            .inner
            .executor
            .reserve(
                MemoryClass::Bulk,
                length
                    .checked_mul(3)
                    .ok_or_else(|| refuse(IngestorUnitLayoutError::Bounds))?
                    .max(1),
            )
            .await
            .change_context(OwnershipHandoffError::IngestorUnitLayout)?;
        let placement = placement.clone();
        self.inner
            .executor
            .run(
                CpuForm::Behind(CpuSemaphore::DataPath),
                reservation,
                move |charge, cancellation| {
                    let projected =
                        project_checkpoint(&placement, snapshot, selection, cancellation)?;
                    // The working memory goes back; the projected slice keeps its own charge.
                    let length = u64::try_from(projected.payload.len())
                        .map_err(|_| refuse(IngestorUnitLayoutError::Bounds))?;
                    let (kept, _working) = charge
                        .split(length)
                        .change_context(OwnershipHandoffError::IngestorUnitLayout)?;
                    Ok((projected, kept))
                },
            )
            .await
            .change_context(OwnershipHandoffError::IngestorUnitLayout)?
    }

    /// Fetch one unit's checkpoints from its source, charging their restore metadata through
    /// `executor`, which draws from its caller's allowance.
    async fn read_handoff_unit(
        &self,
        executor: &nervix_execution::Executor,
        target: HandoffUnitSource<'_>,
        checkpoints: Vec<OwnershipHandoffCheckpoint>,
        selection: Option<IngestorUnitSelection>,
    ) -> OwnershipHandoffResult<(
        Vec<(RuntimeStatePlacement, PersistedRuntimeStateEntry)>,
        Vec<Reservation>,
    )> {
        let HandoffUnitSource {
            domain,
            entity,
            unit,
            source,
        } = target;
        let mut decoded = Vec::with_capacity(checkpoints.len());
        let mut charges = Vec::new();
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
            )
        )]
        let mut placements = HashSet::default();
        for checkpoint in checkpoints {
            nervix_primitives::task::consume_budget().await;
            let placement = RuntimeStatePlacement::from_remote(checkpoint.placement)
                .change_context(OwnershipHandoffError::IngestorUnitLayout)?;
            if placement.domain != *domain
                || placement.kind != entity.kind
                || placement.identifier != entity.identifier
                || placement.unit != unit
                || !self.runtime_state_placement_is_current(&placement)
            {
                return Err(refuse(IngestorUnitLayoutError::Scope));
            }
            if !placements.insert(placement.clone()) {
                return Err(refuse(IngestorUnitLayoutError::CheckpointInventory));
            }
            let read = match selection {
                Some(selection) => StateCheckpointRead::IngestorUnits(selection),
                None => StateCheckpointRead::HandoffCapture,
            };
            self.inner
                .fault_injection
                .delay_ownership_handoff_checkpoint_read_if_armed(domain)
                .await;
            let (snapshot, charge) = self
                .fetch_state_checkpoint_charged(
                    executor,
                    source,
                    &placement,
                    &checkpoint.snapshot,
                    read,
                )
                .await
                .change_context(OwnershipHandoffError::IngestorUnitLayout)?;
            charges.push(charge);
            decoded.push((placement, snapshot));
        }
        let scheduled = self.ownership_handoff_scheduled_node(domain, entity)?;
        let lifecycle = decoded
            .iter()
            .find(|(placement, _)| placement.state.kind() == RuntimeStateKind::BranchLru)
            .map(|(_, snapshot)| snapshot);
        let expected =
            self.expected_ownership_handoff_placements(domain, &scheduled, unit, lifecycle)?;
        if expected != placements {
            return Err(refuse(IngestorUnitLayoutError::CheckpointInventory));
        }
        Ok((decoded, charges))
    }

    /// Receive one unit's handoff checkpoints from its source into this node's store, one chunk at
    /// a time, as exactly the placements the unit's branch lifecycle names. The lifecycle comes
    /// first and is read back whole, under one charge of its exact length, to name them; every other
    /// placement is checked against them before it is received, so a duplicate or a placement the
    /// lifecycle does not name is refused before its transfer.
    async fn receive_handoff_unit(
        &self,
        target: HandoffUnitSource<'_>,
        checkpoints: Vec<OwnershipHandoffCheckpoint>,
    ) -> OwnershipHandoffResult<Vec<(RuntimeStatePlacement, HeldCopy)>> {
        let HandoffUnitSource {
            domain,
            entity,
            unit,
            source,
        } = target;
        let count = checkpoints.len();
        let mut lifecycle_checkpoint = None;
        let mut branch_checkpoints = Vec::with_capacity(count);
        for checkpoint in checkpoints {
            nervix_primitives::task::consume_budget().await;
            let placement = RuntimeStatePlacement::from_remote(checkpoint.placement)
                .change_context(OwnershipHandoffError::IngestorUnitLayout)?;
            if placement.domain != *domain
                || placement.kind != entity.kind
                || placement.identifier != entity.identifier
                || placement.unit != unit
                || !self.runtime_state_placement_is_current(&placement)
            {
                return Err(refuse(IngestorUnitLayoutError::Scope));
            }
            if placement.state.kind() == RuntimeStateKind::Correlator {
                return Err(OwnershipHandoffError::state(
                    "correlator buffers are not transferable runtime state",
                ));
            }
            self.refuse_unrestorable_copy(&placement, checkpoint.snapshot.length)?;
            if placement.state.kind() == RuntimeStateKind::BranchLru
                && lifecycle_checkpoint.is_none()
            {
                lifecycle_checkpoint = Some((placement, checkpoint.snapshot));
            } else {
                branch_checkpoints.push((placement, checkpoint.snapshot));
            }
        }
        let mut received = Vec::with_capacity(count);
        // The lifecycle read back keeps its charge until it has named the placements.
        let lifecycle = match lifecycle_checkpoint {
            Some((placement, snapshot)) => {
                let copy = self
                    .receive_handoff_checkpoint(domain, source, &placement, &snapshot)
                    .await?;
                let read = self
                    .read_prepared_copy(&placement, &copy)
                    .await
                    .change_context(OwnershipHandoffError::Persistence)?;
                received.push((placement, copy));
                Some(read)
            }
            None => None,
        };
        let scheduled = self.ownership_handoff_scheduled_node(domain, entity)?;
        let mut unnamed = self.expected_ownership_handoff_placements(
            domain,
            &scheduled,
            unit,
            lifecycle.as_ref().map(|(entry, _charge)| entry),
        )?;
        // Nothing holds the lifecycle in memory while the other checkpoints arrive.
        drop(lifecycle);
        for (placement, _) in &received {
            if !unnamed.remove(placement) {
                return Err(refuse(IngestorUnitLayoutError::CheckpointInventory));
            }
        }
        for (placement, snapshot) in branch_checkpoints {
            nervix_primitives::task::consume_budget().await;
            if !unnamed.remove(&placement) {
                return Err(refuse(IngestorUnitLayoutError::CheckpointInventory));
            }
            let copy = self
                .receive_handoff_checkpoint(domain, source, &placement, &snapshot)
                .await?;
            received.push((placement, copy));
        }
        if !unnamed.is_empty() {
            return Err(refuse(IngestorUnitLayoutError::CheckpointInventory));
        }
        Ok(received)
    }

    /// Receive `snapshot`, the handoff checkpoint `source` describes of `placement`, into this
    /// node's store, and hold it for the preparation.
    async fn receive_handoff_checkpoint(
        &self,
        domain: &DomainName,
        source: &ClusterNodeName,
        placement: &RuntimeStatePlacement,
        snapshot: &StateSnapshotEnvelope,
    ) -> OwnershipHandoffResult<HeldCopy> {
        self.inner
            .fault_injection
            .delay_ownership_handoff_checkpoint_read_if_armed(domain)
            .await;
        self.receive_state_checkpoint(
            source,
            placement,
            snapshot,
            StateCheckpointRead::HandoffCapture,
        )
        .await
        .change_context(OwnershipHandoffError::IngestorUnitLayout)?
        .into_held()
        .await
        .change_context(OwnershipHandoffError::Persistence)
    }

    pub(super) async fn decode_ownership_handoff_input(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
        unit: Unit,
        source: &ClusterNodeName,
        input: OwnershipHandoffInput,
    ) -> OwnershipHandoffResult<Vec<(RuntimeStatePlacement, HeldCopy)>> {
        match input {
            OwnershipHandoffInput::Unit(checkpoints) => {
                // Each checkpoint goes to this node's store as it arrives; nothing holds a whole
                // copy in memory.
                self.receive_handoff_unit(
                    HandoffUnitSource {
                        domain,
                        entity,
                        unit,
                        source,
                    },
                    checkpoints,
                )
                .await
            }
            OwnershipHandoffInput::IngestorUnits {
                selection,
                schema_fingerprint,
                kafka_offsets,
                sources,
                ..
            } => {
                instance_index(selection)?;
                let scheduled = self.ownership_handoff_scheduled_node(domain, entity)?;
                let source_units = sources
                    .iter()
                    .map(|source| source.unit)
                    .collect::<BTreeSet<_>>();
                if entity.kind != ModelKind::Ingestor
                    || selection.unit != unit
                    || sources.len() != source_units.len()
                    || source_units != scheduled.units.keys().copied().collect()
                {
                    return Err(refuse(IngestorUnitLayoutError::SourceInventory));
                }
                let source_count = std::num::NonZeroU64::new(
                    u64::try_from(source_units.len())
                        .map_err(|_| refuse(IngestorUnitLayoutError::Bounds))?,
                )
                .ok_or_else(|| refuse(IngestorUnitLayoutError::SourceInventory))?;
                // Every source is read at the same time: each read waits on its own node, and the
                // merge needs all of them. The reads keep the sources' order, so the merge sees the
                // same sequence as before. Their restore metadata comes from one share, which holds
                // exactly what every fetch charges and which the reads wait for while holding
                // nothing, so no read waits for room while the others hold part of the class.
                let mut share = 0_u64;
                for source in &sources {
                    share = share
                        .checked_add(checkpoint_lengths(&source.checkpoints)?)
                        .ok_or_else(|| refuse(IngestorUnitLayoutError::Bounds))?;
                }
                let metadata = self
                    .inner
                    .executor
                    .reserve_allowance(MemoryClass::RestoreMetadata, share)
                    .await
                    .change_context(OwnershipHandoffError::IngestorUnitLayout)?;
                let metadata = &metadata;
                let reads = sources.into_iter().map(|source| async move {
                    self.read_handoff_unit(
                        metadata,
                        HandoffUnitSource {
                            domain,
                            entity,
                            unit: source.unit,
                            source: &source.node,
                        },
                        source.checkpoints,
                        Some(selection),
                    )
                    .await
                });
                let units = futures_util::future::try_join_all(reads).await?;
                let mut decoded = Vec::new();
                let mut charges = Vec::new();
                for (snapshots, admitted) in units {
                    decoded.extend(snapshots);
                    charges.extend(admitted);
                }
                let length = decoded
                    .iter()
                    .try_fold(0_u64, |total, (_, snapshot)| {
                        total.checked_add(u64::try_from(snapshot.payload.len()).ok()?)
                    })
                    .ok_or_else(|| refuse(IngestorUnitLayoutError::Bounds))?;
                let reservation = self
                    .inner
                    .executor
                    .reserve(
                        MemoryClass::Bulk,
                        length
                            .checked_mul(3)
                            .ok_or_else(|| refuse(IngestorUnitLayoutError::Bounds))?
                            .max(1),
                    )
                    .await
                    .change_context(OwnershipHandoffError::IngestorUnitLayout)?;
                let merge_domain = domain.clone();
                let target = NodeUnitRef::new(entity.clone(), unit);
                let (merged, reservation) = self
                    .inner
                    .executor
                    .run(
                        CpuForm::Behind(CpuSemaphore::DataPath),
                        reservation,
                        move |charge, cancellation| {
                            let _inputs = charges;
                            merge_checkpoints(
                                merge_domain,
                                target,
                                schema_fingerprint,
                                kafka_offsets,
                                source_count,
                                decoded,
                                cancellation,
                            )
                            .map(|merged| (merged, charge))
                        },
                    )
                    .await
                    .change_context(OwnershipHandoffError::IngestorUnitLayout)??;
                // The merged checkpoints are this node's prepared copies: they go to its store
                // before the move is confirmed, and the merge's memory is released after.
                let store = self.inner.state_store.as_ref().ok_or_else(|| {
                    OwnershipHandoffError::participant(
                        "this node has no state store to prepare into",
                    )
                })?;
                let mut held = Vec::with_capacity(merged.len());
                for (placement, snapshot) in merged {
                    nervix_primitives::task::consume_budget().await;
                    self.refuse_unrestorable_copy(
                        &placement,
                        u64::try_from(snapshot.payload.len())
                            .map_err(|_| refuse(IngestorUnitLayoutError::Bounds))?,
                    )?;
                    let copy = store
                        .write_held_copy(
                            &placement,
                            snapshot,
                            self.inner.executor.charge_nothing(MemoryClass::Bulk),
                        )
                        .await
                        .change_context(OwnershipHandoffError::Persistence)?;
                    held.push((placement, copy));
                }
                drop(reservation);
                Ok(held)
            }
        }
    }
}

fn merge_checkpoints(
    domain: DomainName,
    target: NodeUnitRef,
    schema: SchemaFingerprint,
    kafka_offsets: bool,
    source_count: std::num::NonZeroU64,
    inputs: Vec<(RuntimeStatePlacement, PersistedRuntimeStateEntry)>,
    cancellation: &Cancellation,
) -> OwnershipHandoffResult<Vec<(RuntimeStatePlacement, PersistedRuntimeStateEntry)>> {
    let lsm = inputs
        .iter()
        .map(|(_, snapshot)| snapshot.lsm)
        .max()
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| refuse(IngestorUnitLayoutError::Bounds))?;
    let mut offsets = Vec::new();
    let mut metrics = Vec::new();
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    let mut branches = HashMap::default();
    for (placement, snapshot) in inputs {
        cancellation
            .check()
            .change_context(OwnershipHandoffError::IngestorUnitLayout)?;
        match placement.state {
            RuntimeState::KafkaOffset => offsets.push(IngestorOffsetCheckpoint {
                unit: placement.unit,
                payload: snapshot.payload,
            }),
            RuntimeState::BranchAggregated => metrics.push(
                decode_branch_aggregated_snapshot(&snapshot.payload)
                    .change_context(OwnershipHandoffError::IngestorUnitLayout)?
                    .metrics,
            ),
            RuntimeState::BranchLru {
                schema: source_schema,
            } if source_schema == schema => {
                for entry in decode_branch_lru_snapshot(&snapshot.payload)
                    .change_context(OwnershipHandoffError::IngestorUnitLayout)?
                {
                    branches
                        .entry(entry.key.clone())
                        .and_modify(|current: &mut BranchSnapshotEntry<Option<BranchKey>>| {
                            current.last_ingestion =
                                current.last_ingestion.max(entry.last_ingestion);
                            current.incarnation = current.incarnation.max(entry.incarnation);
                        })
                        .or_insert(entry);
                }
            }
            RuntimeState::BranchLru { .. } => {}
            _ => return Err(refuse(IngestorUnitLayoutError::Component)),
        }
    }
    let metrics = RuntimeMetricsSnapshot::merge_disjoint(metrics)
        .change_context(OwnershipHandoffError::IngestorUnitLayout)?;
    let mut branches = branches.into_values().collect::<Vec<_>>();
    branches.sort_by(|left, right| {
        left.last_ingestion
            .cmp(&right.last_ingestion)
            .then_with(|| {
                left.key
                    .as_ref()
                    .map(BranchKey::as_str)
                    .cmp(&right.key.as_ref().map(BranchKey::as_str))
            })
    });
    let mut states = vec![
        (
            RuntimeState::BranchAggregated,
            encode_branch_aggregated_snapshot(&BranchAggregatedRuntimeStateSnapshot { metrics })
                .change_context(OwnershipHandoffError::IngestorUnitLayout)?,
        ),
        (
            RuntimeState::BranchLru { schema },
            encode_branch_lru_snapshot(&branches, None)
                .change_context(OwnershipHandoffError::IngestorUnitLayout)?,
        ),
    ];
    if kafka_offsets {
        states.push((
            RuntimeState::KafkaOffset,
            merge_offset_snapshots(&offsets, source_count, cancellation)
                .change_context(OwnershipHandoffError::IngestorUnitLayout)?,
        ));
    }
    Ok(states
        .into_iter()
        .map(|(state, payload)| {
            (
                RuntimeStatePlacement {
                    checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
                    domain: domain.clone(),
                    state,
                    kind: target.node.kind,
                    identifier: target.node.identifier.clone(),
                    unit: target.unit,
                    branch_key: None,
                },
                PersistedRuntimeStateEntry {
                    lineage: nervix_models::CheckpointLineage::new(0),
                    lsm,
                    payload,
                },
            )
        })
        .collect())
}

/// The unit one handoff read fetches checkpoints for, and the node it fetches them from.
#[derive(Clone, Copy)]
struct HandoffUnitSource<'a> {
    domain: &'a DomainName,
    entity: &'a NodeRef,
    unit: Unit,
    source: &'a ClusterNodeName,
}

/// What a handoff read's checkpoints take of restore metadata: the sum of their described
/// lengths, each at least one byte, as each fetch charges it.
fn checkpoint_lengths(checkpoints: &[OwnershipHandoffCheckpoint]) -> OwnershipHandoffResult<u64> {
    let mut total = 0_u64;
    for checkpoint in checkpoints {
        total = total
            .checked_add(checkpoint.snapshot.length.max(1))
            .ok_or_else(|| refuse(IngestorUnitLayoutError::Bounds))?;
    }
    Ok(total)
}
