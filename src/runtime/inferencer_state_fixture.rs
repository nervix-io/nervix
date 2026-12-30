//! One branch of a stateful inferencer on the node that owns it, for the tests of the copies its
//! node stores.
//!
//! Layer: test harness.
//! - **Owns.** A node that runs one branch over a state store and names two replicas for it, the
//!   numbered generations the branch publishes, what a whole copy of each of them holds, and the
//!   copy the node can hold of the branch before it runs it.
//! - **Depends on.** The branch's production state, the answer to a replica's question, a replica's
//!   fetch, the capture of an ownership move, the state store and the snapshot frame.
//! - **Must not know.** Model runs, the interconnect, or how the store lays a copy out.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{borrow::Cow, collections::BTreeSet, num::NonZeroU32, time::Duration};

use fjall::Database;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::Cancellation;
use nervix_interconnect::{StateCheckpointRead, StateSnapshotEnvelope};
use nervix_models::{
    CheckpointLineage, InferencerModelFingerprint, InferencerStateInitial,
    InferencerTensorDimension, InferencerTensorElementType, InferencerTensorRepresentation,
    InferencerTensorSchema, ModelKind, ModelName, SchemaFingerprint, Unit,
};

use super::*;
use crate::{
    inferencer_state_snapshot::TensorSnapshot,
    registry::InferencerStatePortPlan,
    runtime::{
        CapturedInferencer, RESTORE_STATE_CHUNK_BYTES, Runtime, RuntimeState, RuntimeStateKind,
        ScheduledStateIdentity,
        backup_state::stored_branch::StoredBranchCheckpoint,
        state_assignment::{CheckpointOwners, ScheduledStateAssignment},
        state_checkpoint_transfer::envelope_of,
        state_replication::routing::StateReplicationRequest,
        state_store::{checkpoint_reader::ListedCheckpoint, generation::CheckpointMetadata},
        test_fixtures::{domain, named, string_branch_key},
    },
};

pub(super) const DOMAIN: &str = "carried_tensors";
pub(super) const INFERENCER: &str = "running";
/// The branch of every test. A key drawn anew would change the order in which a purge visits what a
/// schedule stored, and the second run of a schedule would take other steps than the first.
const TENANT: &str = "acme";
/// The node that runs the branch, whose runtime the tests drive.
const OWNER: &str = "node-1";
pub(super) const REPLICAS: [&str; 2] = ["node-2", "node-3"];
const INCARNATION: u64 = 17;
/// Longer than any test, which write the periodic copies themselves.
const SNAPSHOT_INTERVAL: Duration = Duration::from_secs(3_600);

/// How the store keeps a copy of the branch's one tensor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CopySize {
    /// In one piece, in the record that selects the copy.
    Whole,
    /// In two chunks beside the record that selects the copy.
    InPieces,
}

impl CopySize {
    pub(super) const ALL: [Self; 2] = [Self::Whole, Self::InPieces];

    /// The values the tensor holds.
    const fn values(self) -> usize {
        match self {
            Self::Whole => 2,
            Self::InPieces => RESTORE_STATE_CHUNK_BYTES / size_of::<f32>() + 1,
        }
    }

    /// The chunks the copy the store selects takes.
    pub(super) const fn selected_chunks(self) -> usize {
        match self {
            Self::Whole => 0,
            Self::InPieces => 2,
        }
    }

    /// The chunks a copy takes that a newer one replaced.
    pub(super) const fn kept_chunks(self) -> usize {
        match self {
            Self::Whole => 1,
            Self::InPieces => 2,
        }
    }
}

/// The generations the branch publishes, one after each of its batches. Every value of a generation
/// is the number of its batch.
#[derive(Clone)]
pub(super) struct NumberedGenerations(Arc<GenerationSet>);

struct GenerationSet {
    plan: InferencerStatePlan,
    snapshot_bytes: u64,
    /// From the first batch on.
    after_batches: Vec<NumberedGeneration>,
}

struct NumberedGeneration {
    tensors: Arc<NativeGeneration>,
    /// Every byte of a whole copy.
    copy: Vec<u8>,
    /// What another node is told of that copy.
    description: StateSnapshotEnvelope,
}

impl NumberedGenerations {
    /// The generations after `batches` batches, whose copies the store keeps as `size` says.
    pub(super) fn after(batches: u8, size: CopySize) -> Self {
        let plan = Self::plan(size);
        let snapshot_bytes = plan
            .snapshot_bytes()
            .assured("one small tensor has a snapshot size");
        let mut after_batches = Vec::new();
        for batch in 1..=batches {
            after_batches.push(NumberedGeneration::of(batch, &plan, snapshot_bytes));
        }
        Self(Arc::new(GenerationSet {
            plan,
            snapshot_bytes,
            after_batches,
        }))
    }

    /// One carried field of one axis.
    fn plan(size: CopySize) -> InferencerStatePlan {
        let elements = size.values();
        let axis = u32::try_from(elements).assured("the tensor's axis fits u32");
        let bytes = elements
            .checked_mul(size_of::<f32>())
            .assured("the tensor is small");
        InferencerStatePlan {
            bytes_per_branch: u64::try_from(bytes).assured("the tensor is small"),
            bindings: vec![InferencerStatePortPlan {
                field: named("total"),
                sensitive: false,
                input: "state_in".into(),
                output: "state_out".into(),
                elements,
                schema: InferencerTensorSchema {
                    representation: InferencerTensorRepresentation::Dense,
                    element_type: InferencerTensorElementType::F32,
                    dimensions: vec![InferencerTensorDimension::Fixed(
                        NonZeroU32::new(axis).assured("the tensor holds values"),
                    )],
                },
                initial: InferencerStateInitial::Zeros,
            }],
        }
    }

    /// The generation at `revision`. A branch that starts as new publishes its first at one.
    fn at(&self, revision: u64) -> &NumberedGeneration {
        let index = revision
            .checked_sub(1)
            .assured("the branch published before anything was stored");
        self.0
            .after_batches
            .get(usize::try_from(index).assured("a test runs a handful of batches"))
            .assured("only the numbered generations are published")
    }
}

impl NumberedGeneration {
    fn of(batch: u8, plan: &InferencerStatePlan, snapshot_bytes: u64) -> Self {
        let cancellation = Cancellation::cooperative();
        let mut tensors = Vec::new();
        for binding in &plan.bindings {
            tensors.push(TensorSnapshot {
                shape: vec![binding.elements.arch_into()],
                values: Cow::Owned(vec![f32::from(batch); binding.elements]),
            });
        }
        let generation = NativeGeneration::restore(tensors, plan, &cancellation)
            .assured("the tensor has the planned shape");
        let copied = generation
            .snapshot(&cancellation)
            .assured("the tensor holds F32 values");
        let copy = Snapshot {
            revision: u64::from(batch),
            branch: Some(BranchSnapshot {
                incarnation: INCARNATION,
                tensors: copied,
            }),
        }
        .encode(snapshot_bytes, &cancellation)
        .assured("the copy fits the plan's snapshot size");
        let description = envelope_of(CheckpointMetadata::of(&PersistedRuntimeStateEntry {
            lineage: CheckpointLineage::new(0),
            lsm: u64::from(batch),
            payload: copy.clone(),
        }));
        Self {
            tensors: Arc::new(generation),
            copy,
            description,
        }
    }
}

/// [`OWNER`] before it runs the branch of [`TENANT`]. It names both [`REPLICAS`] for the branch.
pub(super) struct BranchOwner {
    runtime: Runtime,
    placement: RuntimeStatePlacement,
}

impl BranchOwner {
    /// The node over `database`, which holds nothing of the branch.
    pub(super) fn over(database: Database) -> Self {
        let runtime = Runtime::with_persistence(Some(database), SNAPSHOT_INTERVAL)
            .assured("the test's state store opens");
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: CheckpointLineage::new(0).into(),
            domain: domain(DOMAIN),
            state: RuntimeState::Inferencer {
                schema: SchemaFingerprint::from_digest([7; 32]),
                model: InferencerModelFingerprint::from_digest([9; 32]),
            },
            kind: ModelKind::Inferencer,
            identifier: named::<ModelName>(INFERENCER),
            unit: Unit::SINGLE,
            branch_key: string_branch_key("tenant", TENANT),
        };
        OwnedInference::assign(&runtime, &placement, &REPLICAS);
        Self { runtime, placement }
    }

    /// Store what the branch published after batch number `batch` under `revision`, as a unit does
    /// with the copy of a branch it takes over from another unit.
    pub(super) fn store_copy(&self, generations: &NumberedGenerations, batch: u8, revision: u64) {
        self.runtime
            .inner
            .state_store
            .as_ref()
            .assured("the runtime was started over a state store")
            .publish_sealed_snapshot(
                &self.placement,
                revision,
                &generations.at(u64::from(batch)).copy,
            )
            .assured("the state store takes every write of the test");
    }

    /// Run the branch from what the store holds of it.
    pub(super) async fn run(
        self,
        generations: NumberedGenerations,
    ) -> error_stack::Result<OwnedInference, RuntimePersistenceError> {
        let Self { runtime, placement } = self;
        let state = runtime
            .replicated_inferencer_state(placement.clone(), &generations.0.plan, runtime.executor())
            .await?;
        Ok(OwnedInference {
            runtime,
            placement,
            state,
            generations,
        })
    }
}

/// The branch of [`TENANT`] on [`OWNER`], which names both [`REPLICAS`] for it.
#[derive(Clone)]
pub(super) struct OwnedInference {
    pub(super) runtime: Runtime,
    placement: RuntimeStatePlacement,
    pub(super) state: Arc<ReplicatedInferencerState>,
    generations: NumberedGenerations,
}

impl OwnedInference {
    /// Start the branch over `database`, which holds nothing of it. It has published nothing yet.
    pub(super) async fn start(database: Database, generations: NumberedGenerations) -> Self {
        BranchOwner::over(database)
            .run(generations)
            .await
            .assured("the store holds nothing the branch could fail to restore")
    }

    /// Give the branch's unit to [`OWNER`] and its copies to `replicas`.
    fn assign(runtime: &Runtime, placement: &RuntimeStatePlacement, replicas: &[&str]) {
        let mut assigned = BTreeSet::new();
        for replica in replicas {
            assigned.insert(named::<ClusterNodeName>(replica));
        }
        runtime.publish_unit_state_assignment(
            placement.unit_ref(),
            ScheduledStateAssignment {
                checkpoint_lineage: CheckpointLineage::new(0),
                identity: ScheduledStateIdentity {
                    inferencer_model: Some(InferencerModelFingerprint::from_digest([9; 32])),
                    schema_fingerprint: SchemaFingerprint::from_digest([7; 32]),
                    wasm_state_generations: None,
                },
                checkpoint_owners: Some(CheckpointOwners {
                    primary: Some(named(OWNER)),
                    executors: BTreeSet::from([named(OWNER)]),
                    replicas: assigned,
                }),
            },
        );
    }

    /// Install a schedule that makes `replicas` the only replicas of the branch.
    pub(super) fn assign_replicas(&self, replicas: &[&str]) {
        Self::assign(&self.runtime, &self.placement, replicas);
    }

    pub(super) fn store(&self) -> &Arc<RuntimeStateStore> {
        self.runtime
            .inner
            .state_store
            .as_ref()
            .assured("the runtime was started over a state store")
    }

    /// Publish what the branch, which started as new, carries after batch number `batch`.
    pub(super) fn take_batch(&self, batch: u8) {
        assert_eq!(
            self.publish_batch(batch),
            u64::from(batch),
            "each batch publishes the next revision"
        );
    }

    /// Publish what the branch carries after batch number `batch`, and return the revision it is
    /// published at.
    pub(super) fn publish_batch(&self, batch: u8) -> u64 {
        let tensors = Arc::clone(&self.generations.at(u64::from(batch)).tensors);
        self.state.publish(Some(InferencerGeneration::new(
            INCARNATION,
            tensors,
            self.generations.0.snapshot_bytes,
        )));
        self.state.generations.load().revision
    }

    /// Check that the branch carries what it carried after batch number `batch`.
    pub(super) fn assert_carries(&self, batch: u8) {
        let newest = self.state.generations.load();
        let carried = newest
            .value
            .as_ref()
            .assured("the branch carries what it published or was restored with");
        assert_eq!(carried.incarnation, INCARNATION);
        let tensors = carried
            .generation
            .snapshot(&Cancellation::cooperative())
            .assured("the tensor holds F32 values");
        assert_eq!(tensors.len(), self.generations.0.plan.bindings.len());
        let value = f32::from(batch).to_bits();
        for tensor in &tensors {
            assert!(
                tensor
                    .values
                    .iter()
                    .all(|carried| carried.to_bits() == value),
                "the branch carries other values than after batch {batch}"
            );
        }
    }

    /// What this node admits a request for the branch's state from `node` as.
    fn request_of(&self, node: &str) -> StateReplicationRequest {
        self.runtime
            .inner
            .state_replication_routing
            .assigned_request(&self.placement, &named(OWNER))
            .assured("the node owns the branch")
            .asked_by(&named(node))
    }

    /// Ask for the state as `node` does that already holds `after`, and check that what it is told
    /// of is a whole generation.
    pub(super) async fn describe(
        &self,
        node: &str,
        after: Option<CheckpointRevision>,
    ) -> Option<StateSnapshotEnvelope> {
        let described = self
            .runtime
            .answer_state_sync_request(self.request_of(node), after)
            .await
            .assured("the state store takes every write of the test")?
            .describe()
            .await;
        assert_eq!(
            described,
            self.generations.at(described.lsm).description,
            "{node} was told of something else than a whole generation"
        );
        Some(described)
    }

    /// Fetch `described` as `node` does, and return whether the owner still had it. What it sends
    /// is checked to be that whole generation.
    pub(super) async fn fetch(&self, node: &str, described: &StateSnapshotEnvelope) -> bool {
        let source = self
            .runtime
            .owned_checkpoint_source(
                self.runtime.executor(),
                self.request_of(node),
                StateCheckpointRead::Published,
                described.revision(),
            )
            .await
            .assured("the state store reads what it holds");
        let Some(source) = source else {
            return false;
        };
        assert_eq!(&source.describe().await, described);
        let sent = source
            .read_whole(self.runtime.executor())
            .await
            .assured("an opened copy stays readable to its end");
        assert!(
            sent == self.generations.at(described.lsm).copy,
            "{node} was sent other bytes than revision {}",
            described.lsm
        );
        true
    }

    /// Write what the branch published last as its snapshot task does, and return the revision the
    /// task then offers the replicas.
    pub(super) async fn save(&self) -> Option<u64> {
        self.state
            .persist_published(
                self.store(),
                self.runtime.executor(),
                &self.runtime.inner.snapshot_staging,
            )
            .await
            .assured("the state store takes every write of the test")
    }

    /// The branch as a unit restores it that keeps the copy of batch number `batch` under
    /// `revision`.
    pub(super) async fn restored_under(
        &self,
        batch: u8,
        revision: u64,
    ) -> error_stack::Result<ReplicatedInferencerState, RuntimePersistenceError> {
        let executor = self.runtime.executor();
        let copy = PersistedRuntimeStateEntry {
            lineage: CheckpointLineage::new(0),
            lsm: revision,
            payload: self.generations.at(u64::from(batch)).copy.clone(),
        };
        let charge = executor.charge_nothing(nervix_execution::DataKind::Quiesce);
        ReplicatedInferencerState::new(
            self.placement.clone(),
            Some((copy, charge)),
            &self.generations.0.plan,
            executor,
        )
        .await
    }

    /// What `state` publishes now, whose values are those of batch number `batch`. Returns its
    /// revision.
    pub(super) fn published_batch(&self, state: &ReplicatedInferencerState, batch: u8) -> u64 {
        let newest = state.generations.load();
        let published = newest.value.as_ref().assured("the branch has not ended");
        assert_eq!(published.incarnation, INCARNATION);
        let tensors = published
            .generation
            .snapshot(&Cancellation::cooperative())
            .assured("the tensor holds F32 values");
        for tensor in &tensors {
            assert!(
                tensor.values.iter().all(|value| *value == f32::from(batch)),
                "the branch holds other values than those of batch number {batch}"
            );
        }
        newest.revision
    }

    /// The revision a backup states for the copy of batch number `batch` that this node keeps under
    /// `revision`.
    pub(super) async fn archived_revision(&self, batch: u8, revision: u64) -> u64 {
        let copy = &self.generations.at(u64::from(batch)).copy;
        self.store()
            .persist_latest_snapshot(&self.placement, revision, copy)
            .assured("the state store takes every write of the test");
        let listed = self
            .store()
            .snapshot_backup_domain(&self.placement.domain, &[RuntimeStateKind::Inferencer])
            .assured("the state store lists what it holds");
        let Ok([checkpoint]) = <[ListedCheckpoint; 1]>::try_from(listed.checkpoints) else {
            panic!("the node keeps one copy of the branch");
        };
        let checkpoint =
            StoredBranchCheckpoint::new(checkpoint).assured("the listed copy has a size");
        let room = self
            .runtime
            .snapshot_staging()
            .reserve(checkpoint.stored_bytes())
            .await
            .assured("the staging area holds the stored copy");
        CapturedInferencer::stored(
            checkpoint,
            room,
            self.runtime.executor(),
            self.generations.0.snapshot_bytes,
        )
        .await
        .assured("a backup reads the copy its node keeps")
        .assured("the branch has not ended")
        .revision()
    }

    /// Capture the branch for the next owner of its unit, once its last batch is published.
    pub(super) async fn hand_over(&self) -> StateSnapshotEnvelope {
        let described = self
            .runtime
            .store_inference_handoff_checkpoint(&self.placement)
            .await
            .assured("the state store takes every write of the test")
            .assured("the node runs the branch it hands over");
        assert_eq!(described, self.generations.at(described.lsm).description);
        described
    }

    /// The revision the store selects for the branch.
    pub(super) fn stored(&self) -> Option<u64> {
        let revision = self
            .store()
            .latest_checkpoint_revision(&self.placement)
            .assured("the state store reads what it holds")?;
        Some(revision.lsm)
    }

    /// The chunks the store keeps once everything nothing needs was reclaimed.
    pub(super) fn chunks_kept(&self) -> usize {
        self.store().chunks_after_a_sweep()
    }
}
