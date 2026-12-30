//! Opaque drivers for measuring runtime-state replication: a Kafka offset commit its replica
//! acknowledges, the check a replica makes before it installs a branch checkpoint, and the round a
//! replica makes to catch up the branch states of an entity it replicates.
//!
//! This module only exists with the `benchmarks` feature. Its public surface deliberately exposes
//! benchmark operations instead of Nervix runtime carriers, placements or stores.

use nervix_interconnect::BranchCheckpointCursor;
use nervix_models::{
    BranchWasmStates, ClusterNodeName, DomainName, DomainNodeRef, ModelKind, ModelName, Timestamp,
};
use nervix_primitives::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

use super::{
    replica_catch_up::{CatchUpRound, StateOwner},
    *,
};
use crate::runtime_schema::RuntimeValue;

const TOPIC: &str = "orders";

/// A runtime that originates Kafka offsets one replica must hold, and that replicates the branch
/// lifecycle of a deduplicator with a number of branches.
pub struct StateReplicationBenchmark {
    runtime: Runtime,
    offsets: StdArc<UnitOffsetOriginator>,
    offsets_placement: RuntimeStatePlacement,
    replica: ClusterNodeName,
    next_offset: i64,
    branch_checkpoints: Vec<RuntimeStatePlacement>,
    lifecycle: Arc<ReplicatedBranchLifecycle>,
}

impl StateReplicationBenchmark {
    /// Deliver one replica acknowledgement through the runtime's frame router, independently of
    /// the ingestor task and the offset commit it wakes.
    pub fn acknowledgement_frame(&self) {
        self.runtime.handle_state_replication_ack(
            &self.replica,
            StateSyncAck {
                placement: self.offsets_placement.clone(),
                revision: nervix_models::CheckpointRevision::new(
                    self.offsets_placement.checkpoint_lineage.current(),
                    1,
                ),
            },
        );
    }

    /// Route a checkpoint notification to its held state. This isolates state selection and
    /// wakeup from wire decoding, authentication and the network.
    pub fn announcement_frame(&self) {
        self.runtime
            .with_placement_replication(&self.offsets_placement, CheckpointReplication::announced);
    }

    /// A runtime whose replica branch lifecycle names `branches` deduplicator branches.
    pub fn new(branches: usize) -> Self {
        let runtime = Runtime::new();
        let domain = DomainName::parse("benchmark").assured("the benchmark domain name is valid");
        let owner = ClusterNodeName::parse("node-1").assured("the benchmark node name is valid");
        let replica = ClusterNodeName::parse("node-2").assured("the benchmark node name is valid");
        let offsets_placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(1).into(),
            domain: domain.clone(),
            state: RuntimeState::KafkaOffset,
            kind: ModelKind::Ingestor,
            identifier: ModelName::parse("source").assured("the benchmark ingestor name is valid"),
            unit: nervix_models::Unit::SINGLE,
            branch_key: None,
        };
        runtime.publish_state_assignment(
            offsets_placement.entity(),
            ScheduledStateAssignment {
                checkpoint_lineage: nervix_models::CheckpointLineage::new(1),
                identity: ScheduledStateIdentity {
                    inferencer_model: None,
                    schema_fingerprint: SchemaFingerprint::from_digest([7; 32]),
                    wasm_state_generations: None,
                },
                checkpoint_owners: Some(CheckpointOwners {
                    primary: Some(owner.clone()),
                    executors: BTreeSet::from([owner.clone()]),
                    replicas: BTreeSet::from([replica.clone()]),
                }),
            },
        );
        let mut assignment = runtime
            .replicated_kafka_offset_state(
                offsets_placement.clone(),
                Some(owner.clone()),
                vec![replica.clone()],
                1,
                Some(&owner),
            )
            .assured("an empty Kafka offset state initializes");
        let offsets = StdArc::new(UnitOffsetOriginator::new(
            assignment
                .originator
                .take()
                .assured("the primary originates the offsets"),
        ));

        let deduplicator =
            ModelName::parse("dedup").assured("the benchmark deduplicator name is valid");
        runtime.publish_state_assignment(
            DomainNodeRef::node_in(
                domain.clone(),
                ModelKind::Deduplicator,
                deduplicator.clone(),
            ),
            ScheduledStateAssignment {
                checkpoint_lineage: nervix_models::CheckpointLineage::new(1),
                identity: ScheduledStateIdentity {
                    inferencer_model: None,
                    schema_fingerprint: SchemaFingerprint::from_digest([7; 32]),
                    wasm_state_generations: None,
                },
                checkpoint_owners: None,
            },
        );
        let branch_lru = runtime
            .owner_state_placement_for_unit(
                &domain,
                RuntimeStateKind::BranchLru,
                ModelKind::Deduplicator,
                deduplicator.clone(),
                nervix_models::Unit::SINGLE,
                None,
            )
            .assured("the published identity places the branch lifecycle");
        let tenant = FieldName::parse("tenant").assured("the benchmark branch field is valid");
        let mut entries = Vec::with_capacity(branches);
        let mut branch_checkpoints = Vec::with_capacity(branches);
        for branch in 0..branches {
            let key = BranchKey::from_fields([(
                tenant.clone(),
                RuntimeValue::String(format!("tenant-{branch}")),
            )])
            .assured("a benchmark branch key names one field");
            branch_checkpoints.push(
                runtime
                    .owner_state_placement_for_unit(
                        &domain,
                        RuntimeStateKind::Deduplicator,
                        ModelKind::Deduplicator,
                        deduplicator.clone(),
                        nervix_models::Unit::SINGLE,
                        Some(key.clone()),
                    )
                    .assured("the published identity places the branch state"),
            );
            entries.push(BranchSnapshotEntry {
                key: Some(key),
                last_ingestion: Timestamp::from_unix_nanos(1),
                incarnation: 1,
                wasm: BranchWasmStates::none(),
                claimed_in: None,
            });
        }
        let lifecycle = PersistedRuntimeStateEntry {
            lineage: nervix_models::CheckpointLineage::new(1),
            lsm: 1,
            payload: encode_branch_lru_snapshot(&entries, None)
                .assured("the benchmark branch lifecycle encodes"),
        };
        let replicated = runtime.replicated_branch_lifecycle(&branch_lru);
        runtime
            .install_replica_branch_lru_snapshot(&branch_lru, &replicated, lifecycle)
            .assured("the benchmark branch lifecycle installs");
        Self {
            runtime,
            offsets,
            offsets_placement,
            replica,
            next_offset: 1,
            branch_checkpoints,
            lifecycle: replicated,
        }
    }

    /// Commit the next offset and deliver the replica's acknowledgement of it once the commit waits
    /// for its replica, as every acknowledged batch of a domain-offset Kafka ingestor does.
    pub async fn commit_acknowledged_offset(&mut self) {
        let lsm = self
            .offsets
            .current()
            .read()
            .current_lsm()
            .checked_add(1)
            .assured("a benchmark commits far fewer than 2^64 offsets");
        let position = DomainOffsetPosition {
            topic: TOPIC.to_string(),
            partition: 0,
            offset: self.next_offset,
        };
        let committing = nervix_primitives::task::spawn({
            let runtime = self.runtime.clone();
            let offsets = self.offsets.clone();
            async move { runtime.commit_domain_kafka_offset(&offsets, position).await }
        });
        nervix_primitives::task::yield_now().await;
        self.runtime.handle_state_replication_ack(
            &self.replica,
            StateSyncAck {
                placement: self.offsets_placement.clone(),
                revision: nervix_models::CheckpointRevision::new(
                    self.offsets_placement.checkpoint_lineage.current(),
                    lsm,
                ),
            },
        );
        committing
            .await
            .assured("the benchmark commit task does not panic")
            .assured("the replica's acknowledgement completes the commit");
        self.next_offset = self
            .next_offset
            .checked_add(1)
            .assured("a benchmark commits far fewer than 2^63 offsets");
    }

    /// Decide, for each branch checkpoint of the deduplicator, whether this replica's branch
    /// lifecycle holds its branch's state, as installing each of those checkpoints does. Returns how
    /// many it holds.
    pub fn check_every_branch_checkpoint(&self) -> usize {
        let mut named = 0_usize;
        for placement in &self.branch_checkpoints {
            let current = self
                .lifecycle
                .holds(placement)
                .assured("the benchmark branch lifecycle decodes");
            if current {
                named = named
                    .checked_add(1)
                    .assured("at most one count per benchmark branch");
            }
        }
        named
    }
}

/// An owner and a replica of one deduplicator whose branch lifecycle names a number of branches,
/// with the replica already holding every checkpoint the owner holds: a replica's steady state while
/// no branch changes.
pub struct ReplicaCatchUpBenchmark {
    replica: Runtime,
    owner: InProcessStateOwner,
    branch_lru: RuntimeStatePlacement,
    lifecycle: Arc<ReplicatedBranchLifecycle>,
    checkpoints: ReplicaBranchCheckpoints,
}

/// An owner runtime that a replica reaches in the same process, counting the requests it answers.
struct InProcessStateOwner {
    runtime: Runtime,
    node: ClusterNodeName,
    /// The replica whose store a fetched checkpoint is received into.
    replica: Runtime,
    replica_node: ClusterNodeName,
    requests: AtomicUsize,
}

impl StateOwner for InProcessStateOwner {
    fn node(&self) -> &ClusterNodeName {
        &self.node
    }

    fn replica(&self) -> &ClusterNodeName {
        &self.replica_node
    }

    async fn checkpoint_after(
        &self,
        placement: &RuntimeStatePlacement,
        after: Option<nervix_models::CheckpointRevision>,
    ) -> error_stack::Result<Option<ReceivedCopy>, StateReplicationError> {
        self.requests.fetch_add(1, AtomicOrdering::Relaxed);
        let Some(source) = self
            .runtime
            .capture_state_checkpoint(placement, after.map(|revision| revision.lsm))
            .await?
        else {
            return Ok(None);
        };
        self.replica
            .receive_in_process(placement, source)
            .await
            .map(Some)
    }

    async fn lifecycle_after(
        &self,
        placement: &RuntimeStatePlacement,
        after: Option<nervix_models::CheckpointRevision>,
    ) -> error_stack::Result<
        Option<(PersistedRuntimeStateEntry, nervix_execution::Reservation)>,
        StateReplicationError,
    > {
        self.requests.fetch_add(1, AtomicOrdering::Relaxed);
        let Some(source) = self
            .runtime
            .capture_state_checkpoint(placement, after.map(|revision| revision.lsm))
            .await?
        else {
            return Ok(None);
        };
        self.runtime
            .read_in_process(source)
            .await
            .change_context(StateReplicationError::Capture {
                placement: placement.clone(),
            })
            .map(Some)
    }

    async fn checkpoint_listing(
        &self,
        lifecycle: &RuntimeStatePlacement,
        after: Option<BranchCheckpointCursor>,
    ) -> error_stack::Result<OwnerCheckpointListing, StateReplicationError> {
        self.requests.fetch_add(1, AtomicOrdering::Relaxed);
        Ok(self.runtime.branch_checkpoint_listing(lifecycle, after))
    }

    /// No interconnect joins the two runtimes, so nothing carries an acknowledgement.
    fn acknowledge(
        &self,
        _placement: &RuntimeStatePlacement,
        _revision: nervix_models::CheckpointRevision,
    ) {
    }
}

impl ReplicaCatchUpBenchmark {
    /// An owner holding `branches` deduplicator branch states and the lifecycle naming them, and a
    /// replica holding that lifecycle and a copy of every one of those states.
    pub fn new(branches: usize) -> Self {
        let domain = DomainName::parse("benchmark").assured("the benchmark domain name is valid");
        let owner_node =
            ClusterNodeName::parse("node-1").assured("the benchmark node name is valid");
        let replica_node =
            ClusterNodeName::parse("node-2").assured("the benchmark node name is valid");
        let deduplicator =
            ModelName::parse("dedup").assured("the benchmark deduplicator name is valid");
        let owner = Runtime::new();
        let replica = Runtime::new();
        let identity = DomainNodeRef::node_in(
            domain.clone(),
            ModelKind::Deduplicator,
            deduplicator.clone(),
        );
        for runtime in [&owner, &replica] {
            runtime.publish_state_assignment(
                identity.clone(),
                ScheduledStateAssignment {
                    checkpoint_lineage: nervix_models::CheckpointLineage::new(1),
                    identity: ScheduledStateIdentity {
                        inferencer_model: None,
                        schema_fingerprint: SchemaFingerprint::from_digest([7; 32]),
                        wasm_state_generations: None,
                    },
                    checkpoint_owners: None,
                },
            );
        }
        let branch_lru = owner
            .owner_state_placement_for_unit(
                &domain,
                RuntimeStateKind::BranchLru,
                ModelKind::Deduplicator,
                deduplicator.clone(),
                nervix_models::Unit::SINGLE,
                None,
            )
            .assured("the published identity places the branch lifecycle");
        let lifecycle = replica.replicated_branch_lifecycle(&branch_lru);
        let tenant = FieldName::parse("tenant").assured("the benchmark branch field is valid");
        let mut entries = Vec::with_capacity(branches);
        for branch in 0..branches {
            let key = BranchKey::from_fields([(
                tenant.clone(),
                RuntimeValue::String(format!("tenant-{branch}")),
            )])
            .assured("a benchmark branch key names one field");
            let placement = owner
                .owner_state_placement_for_unit(
                    &domain,
                    RuntimeStateKind::Deduplicator,
                    ModelKind::Deduplicator,
                    deduplicator.clone(),
                    nervix_models::Unit::SINGLE,
                    Some(key.clone()),
                )
                .assured("the published identity places the branch state");
            let state = owner
                .replicated_deduplicator_state(placement.clone())
                .assured("an empty deduplicator state initializes");
            let checkpoint = state
                .latest_snapshot()
                .assured("an empty deduplicator state encodes");
            lifecycle.hold_passive_checkpoint(&placement, checkpoint.revision());
            entries.push(BranchSnapshotEntry {
                key: Some(key),
                last_ingestion: Timestamp::from_unix_nanos(1),
                incarnation: 1,
                wasm: BranchWasmStates::none(),
                claimed_in: None,
            });
        }
        let lifecycle_snapshot = PersistedRuntimeStateEntry {
            lineage: nervix_models::CheckpointLineage::new(1),
            lsm: 1,
            payload: encode_branch_lru_snapshot(&entries, None)
                .assured("the benchmark branch lifecycle encodes"),
        };
        owner
            .replicated_branch_lifecycle(&branch_lru)
            .publish(lifecycle_snapshot.clone());
        replica
            .install_replica_branch_lru_snapshot(&branch_lru, &lifecycle, lifecycle_snapshot)
            .assured("the benchmark branch lifecycle installs");
        Self {
            replica: replica.clone(),
            owner: InProcessStateOwner {
                runtime: owner,
                node: owner_node,
                replica,
                replica_node,
                requests: AtomicUsize::new(0),
            },
            branch_lru,
            lifecycle,
            checkpoints: ReplicaBranchCheckpoints::default(),
        }
    }

    /// One round in which the replica catches up the deduplicator's branch states. Returns how many
    /// requests the round sent to the owner. The first round learns the owner's catalog and reads
    /// what the replica holds of every branch; every later one finds that no branch changed.
    pub async fn catch_up_once(&mut self) -> usize {
        let before = self.owner.requests.load(AtomicOrdering::Relaxed);
        self.replica
            .catch_up_replica_branches(
                &self.owner,
                &self.branch_lru,
                &self.lifecycle,
                &mut self.checkpoints,
                Some(RuntimeStateKind::Deduplicator),
                CatchUpRound::First,
            )
            .await;
        self.owner
            .requests
            .load(AtomicOrdering::Relaxed)
            .checked_sub(before)
            .assured("the request count only rises")
    }
}
