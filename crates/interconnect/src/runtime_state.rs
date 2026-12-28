//! The runtime state one node persists, and the envelopes that name and carry it between nodes.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The runtime state kinds and their storage-key tags, the placement and snapshot
//!   envelopes, the synchronization, acknowledgement and checkpoint messages built from them, the
//!   listing through which a replica learns which branch checkpoints of an entity changed, and the
//!   held request through which a node learns that the branches holding a row in a materialized
//!   relay unit another node owns changed.
//! - **Depends on.** The vocabulary a placement names and the typed request contract.
//! - **Must not know.** How a runtime encodes, stores, fences or restores the state it names.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use nervix_models::{
    ClusterNodeIncarnation, DomainName, InferencerModelFingerprint, ModelKind, ModelName, NodeRef,
    OwnershipStateComponent, SchemaFingerprint, Unit, WasmStateGeneration,
};
use rkyv::{Archive, Deserialize, Serialize};
use strum::{FromRepr, IntoStaticStr};

use crate::{
    InterconnectRequest, InterconnectStreamRequest, PoolClass, RemoteOperationFailure,
    RequestAnswer, RequestSubquota,
};

macro_rules! declare_runtime_state_kinds {
    ($($Kind:ident = $tag:literal,)+) => {
        /// The kinds of runtime state a node persists, and the byte each one occupies in a
        /// storage key.
        #[derive(
            Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq, Hash, FromRepr,
            IntoStaticStr,
        )]
        #[repr(u8)]
        #[strum(serialize_all = "snake_case")]
        pub enum RuntimeStateKind {
            $($Kind = $tag,)+
        }

        impl RuntimeStateKind {
            /// This kind's name, as diagnostics and remote operation subjects spell it.
            pub fn as_str(self) -> &'static str {
                self.into()
            }
        }

        impl From<RuntimeStateKind> for u8 {
            fn from(value: RuntimeStateKind) -> Self {
                match value {
                    $(RuntimeStateKind::$Kind => $tag,)+
                }
            }
        }
    };
}

declare_runtime_state_kinds! {
    BranchAggregated = 0,
    Correlator = 1,
    Deduplicator = 2,
    KafkaOffset = 3,
    MaterializedRelay = 4,
    WasmProcessor = 5,
    Inferencer = 6,
    WindowProcessor = 8,
    BranchLru = 7,
    Reorderer = 9,
}

impl RuntimeStateKind {
    /// The kind a node stores and its replicas copy `component` as, or `None` for a state the
    /// declaration holds without a replica, which no kind stores.
    pub fn of_component(component: OwnershipStateComponent) -> Option<Self> {
        let kind = match component {
            OwnershipStateComponent::BranchAggregated => Self::BranchAggregated,
            OwnershipStateComponent::BranchLifecycle => Self::BranchLru,
            OwnershipStateComponent::Deduplicator => Self::Deduplicator,
            OwnershipStateComponent::KafkaOffsets => Self::KafkaOffset,
            OwnershipStateComponent::MaterializedRelay => Self::MaterializedRelay,
            OwnershipStateComponent::WasmProcessor => Self::WasmProcessor,
            OwnershipStateComponent::WindowProcessor => Self::WindowProcessor,
            OwnershipStateComponent::Inferencer => Self::Inferencer,
            OwnershipStateComponent::CorrelatorRecords => Self::Correlator,
            OwnershipStateComponent::ReordererRows => Self::Reorderer,
            OwnershipStateComponent::RequiredWaitMessages
            | OwnershipStateComponent::EmitterUncommittedRecords
            | OwnershipStateComponent::IcebergStagedRows
            | OwnershipStateComponent::RateLimitAllowances => return None,
        };
        Some(kind)
    }

    /// Whether state of this kind belongs to one branch of its entity, which a placement names by
    /// the branch key's fingerprint. Every other kind is state of the whole entity.
    pub fn is_branch_local(self) -> bool {
        matches!(
            self,
            Self::Correlator
                | Self::Deduplicator
                | Self::WasmProcessor
                | Self::WindowProcessor
                | Self::Inferencer
                | Self::Reorderer
        )
    }
}

/// One runtime state a placement names, together with the lifetime that state belongs to.
///
/// Branch-aggregated metrics and Kafka offsets depend on no schema: they name nothing beyond their
/// kind and live as long as their entity does. Every other kind is laid out by the schemas its
/// entity depends on and names the fingerprint of those schemas, so a placement written under a
/// replaced schema never addresses the current state. WASM guest state also names the generation it
/// was saved in, so a placement of an earlier lifetime never addresses the current state.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub enum RuntimeState {
    Inferencer {
        schema: SchemaFingerprint,
        model: InferencerModelFingerprint,
    },
    BranchAggregated,
    Correlator {
        schema: SchemaFingerprint,
    },
    Deduplicator {
        schema: SchemaFingerprint,
    },
    KafkaOffset,
    MaterializedRelay {
        schema: SchemaFingerprint,
    },
    WasmProcessor {
        schema: SchemaFingerprint,
        generation: WasmStateGeneration,
    },
    WindowProcessor {
        schema: SchemaFingerprint,
    },
    BranchLru {
        schema: SchemaFingerprint,
    },
    Reorderer {
        schema: SchemaFingerprint,
    },
}

/// Whether one runtime state's encoding depends on the schemas of its entity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateSchema {
    /// The state names no schema, so it outlives every schema change of its entity.
    Independent,
    /// The state is laid out by the schemas this fingerprint covers, and is current only under it.
    Fingerprinted(SchemaFingerprint),
}

impl RuntimeState {
    /// The kind of runtime state this names.
    pub const fn kind(self) -> RuntimeStateKind {
        match self {
            Self::Inferencer { .. } => RuntimeStateKind::Inferencer,
            Self::BranchAggregated => RuntimeStateKind::BranchAggregated,
            Self::Correlator { .. } => RuntimeStateKind::Correlator,
            Self::Deduplicator { .. } => RuntimeStateKind::Deduplicator,
            Self::KafkaOffset => RuntimeStateKind::KafkaOffset,
            Self::MaterializedRelay { .. } => RuntimeStateKind::MaterializedRelay,
            Self::WasmProcessor { .. } => RuntimeStateKind::WasmProcessor,
            Self::WindowProcessor { .. } => RuntimeStateKind::WindowProcessor,
            Self::BranchLru { .. } => RuntimeStateKind::BranchLru,
            Self::Reorderer { .. } => RuntimeStateKind::Reorderer,
        }
    }

    /// The schemas this state's encoding depends on.
    pub const fn schema(self) -> StateSchema {
        match self {
            Self::BranchAggregated | Self::KafkaOffset => StateSchema::Independent,
            Self::Inferencer { schema, .. }
            | Self::Correlator { schema }
            | Self::Deduplicator { schema }
            | Self::MaterializedRelay { schema }
            | Self::WasmProcessor { schema, .. }
            | Self::WindowProcessor { schema }
            | Self::BranchLru { schema }
            | Self::Reorderer { schema } => StateSchema::Fingerprinted(schema),
        }
    }
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct StatePlacementEnvelope {
    pub domain: DomainName,
    pub state: RuntimeState,
    pub kind: ModelKind,
    pub identifier: ModelName,
    pub unit: Unit,
    pub branch_key: nervix_models::RemoteBranchKey,
}

/// The exact checkpoint of the state a placement names. Its bytes travel through the bulk pool;
/// the receiving node verifies their length and digest before installing them.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct StateSnapshotEnvelope {
    pub lineage: nervix_models::CheckpointLineage,
    pub lsm: u64,
    pub length: u64,
    pub digest: [u8; 32],
}

impl StateSnapshotEnvelope {
    pub fn revision(&self) -> nervix_models::CheckpointRevision {
        nervix_models::CheckpointRevision::new(self.lineage, self.lsm)
    }
}

/// Fetch the checkpoint selected by a preceding state-sync or handoff description. An owner
/// refuses a revision it no longer holds rather than substituting newer state.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum StateCheckpointRead {
    /// Use the state selected at request admission, or storage when it has no live state.
    Published,
    /// Use the exact checkpoint the source persisted while capturing a planned handoff.
    HandoffCapture,
    /// Project a frozen ingestor checkpoint into one target instance before transferring it.
    IngestorUnits(crate::IngestorUnitSelection),
    /// One initializer's retained candidate, before the canonical start is selected.
    KafkaStartOffer,
    /// Immutable, unclaimed start positions for a unit. Its generation is independent of
    /// the coordinator unit's continuously advancing committed-offset revision.
    KafkaStartSeed {
        generation: u64,
        selection: crate::IngestorUnitSelection,
    },
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct FetchStateCheckpoint {
    pub placement: StatePlacementEnvelope,
    pub lineage: nervix_models::CheckpointLineage,
    pub lsm: u64,
    pub read: StateCheckpointRead,
}

/// Kafka checkpoints may exceed the replication message limit or the memory a transfer can use.
/// The request selects a retained state handle once, and its response streams the current native
/// checkpoint rather than carrying that checkpoint inside a control response.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct SyncKafkaOffsets {
    pub placement: StatePlacementEnvelope,
    pub after: Option<nervix_models::CheckpointRevision>,
}

/// A typed admission and revision check precedes the bulk transfer. An unchanged checkpoint
/// requires neither encoding nor a Snapshot stream, and ordinary absence remains distinct from a
/// failed checkpoint read.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct DescribeKafkaOffsets {
    pub placement: StatePlacementEnvelope,
    pub after: nervix_models::CheckpointRevision,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum KafkaOffsetRevision {
    Current,
    Advanced(nervix_models::CheckpointRevision),
}

impl InterconnectRequest for DescribeKafkaOffsets {
    type Response = Result<KafkaOffsetRevision, RemoteOperationFailure>;
    const NAME: &'static str = "describe_kafka_offsets";
    const CLASS: PoolClass = PoolClass::Commands;
}

impl InterconnectStreamRequest for SyncKafkaOffsets {
    const NAME: &'static str = "sync_kafka_offsets";
    const CLASS: PoolClass = PoolClass::Bulk;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Transfer;
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct StateSyncRequest {
    pub placement: StatePlacementEnvelope,
    pub after: Option<nervix_models::CheckpointRevision>,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct StateSyncResponse {
    pub result: Result<Option<StateSnapshotEnvelope>, RemoteOperationFailure>,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct StateReplicationAck {
    pub placement: StatePlacementEnvelope,
    pub lineage: nervix_models::CheckpointLineage,
    pub lsm: u64,
}

/// The owner's offer of a newer checkpoint of a placement to a replica that does not hold it yet.
/// A replica that can take it pulls the checkpoint and acknowledges it; one that cannot answers
/// with [`StateReplicaReadiness`].
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct StateCheckpointAvailable {
    pub placement: StatePlacementEnvelope,
    pub checkpoint: OfferedCheckpoint,
}

/// What an offer says of the checkpoint it offers.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum OfferedCheckpoint {
    /// The revision of the checkpoint, which the replica describes before it fetches it.
    Revision(nervix_models::CheckpointRevision),
    /// The stored checkpoint whole: its revision, length and digest, which the replica fetches
    /// without describing it first.
    Described(StateSnapshotEnvelope),
}

impl OfferedCheckpoint {
    /// The revision of the checkpoint offered.
    pub fn lsm(&self) -> u64 {
        match self {
            Self::Revision(revision) => revision.lsm,
            Self::Described(snapshot) => snapshot.lsm,
        }
    }

    pub fn revision(&self) -> nervix_models::CheckpointRevision {
        match self {
            Self::Revision(revision) => *revision,
            Self::Described(snapshot) => {
                nervix_models::CheckpointRevision::new(snapshot.lineage, snapshot.lsm)
            }
        }
    }
}

/// The owner's offer of what changed among the branches of a branch-keyed entity: the revision of
/// the entity's branch lifecycle it tells its replicas of, and how far the owner's catalog of the
/// entity's branch checkpoints reached. A replica that already holds that lifecycle, or already
/// read the catalog that far, asks for neither.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct BranchCheckpointsChanged {
    /// The placement of the entity's branch lifecycle.
    pub lifecycle: StatePlacementEnvelope,
    /// The revision of the lifecycle the owner tells its replicas of, or nothing while it has told
    /// them of none. The owner can hold a newer one that it saved for its own node alone.
    pub lifecycle_lsm: Option<u64>,
    pub lifecycle_lineage: nervix_models::CheckpointLineage,
    /// How far the owner's catalog reached.
    pub catalog: BranchCheckpointCursor,
}

/// A replica's switch between taking a placement's offers and not, sent to the placement's owner.
/// A replica that cannot take an offer says so, and says when it can again.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct StateReplicaReadiness {
    /// The placement whose offers the replica takes or not: for the branch states of a
    /// branch-keyed entity, the placement of the entity's branch lifecycle.
    pub placement: StatePlacementEnvelope,
    pub readiness: ReplicaReadiness,
    /// The run of the replica's node that made the switch.
    pub incarnation: ClusterNodeIncarnation,
    /// The number the run gave the switch; a run numbers its switches in the order it makes them.
    pub counter: u64,
}

/// Whether a replica takes a placement's offers.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum ReplicaReadiness {
    /// The replica takes offers again: the owner offers it its newest checkpoint.
    Ready,
    /// The replica cannot take offers: the owner offers it nothing until it is ready again.
    NotReady,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct OwnershipHandoffCheckpoint {
    pub placement: StatePlacementEnvelope,
    pub snapshot: StateSnapshotEnvelope,
}
/// Where a replica stands in the catalog of branch checkpoints an owner keeps for one branch-keyed
/// entity: the catalog it read, and how many of that catalog's changes it has learned.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct BranchCheckpointCursor {
    /// Chosen when the owner created the catalog, so a cursor of another catalog is never taken
    /// for one of its own.
    pub epoch: u64,
    /// How many of the catalog's changes the replica has learned.
    pub sequence: u64,
}

/// A replica's request for what changed in the owner's catalog of one entity's branch checkpoints
/// after `after`, or for the catalog from its beginning when it has no cursor yet.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct BranchCheckpointListingRequest {
    /// The placement of the entity's branch lifecycle, which names the entity and the schemas its
    /// branch states are laid out by.
    pub lifecycle: StatePlacementEnvelope,
    pub after: Option<BranchCheckpointCursor>,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct BranchCheckpointListingResponse {
    pub result: Result<BranchCheckpointListing, RemoteOperationFailure>,
}

/// What an owner answers a listing request with.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub enum BranchCheckpointListing {
    /// The owner holds no branch state of the entity.
    Absent,
    /// The replica's cursor could not be served, so it forgets what it knew of the catalog and
    /// learns it from its beginning, starting with this page.
    Restarted(BranchCheckpointPage),
    /// The next changes after the replica's cursor.
    Continued(BranchCheckpointPage),
}

/// Changes of one catalog in the order they happened, up to a bounded number of them.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct BranchCheckpointPage {
    /// Where the replica stands once it applied this page.
    pub cursor: BranchCheckpointCursor,
    /// The branches whose state went away.
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "this branch collection supports checkpoints, partition transfers or state recovery; use the owning partition in https://app.clickup.com/t/86bd1z3ng"
        )
    )]
    pub removed: Vec<nervix_models::RemoteBranchKey>,
    /// The branch checkpoints that changed, each at its newest revision. A branch whose state went
    /// away and was registered again appears in both lists, and its checkpoint is the newer fact.
    pub revised: Vec<BranchCheckpointRevision>,
    /// Whether further changes follow the cursor.
    pub more: bool,
}

/// The newest checkpoint revision of one branch state.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct BranchCheckpointRevision {
    pub branch_key: nervix_models::RemoteBranchKey,
    pub state: RuntimeState,
    pub lineage: nervix_models::CheckpointLineage,
    pub lsm: u64,
    /// Whether the owner waits until its replicas have told it that they hold this checkpoint. A
    /// replica says so then even when it held the checkpoint already.
    pub awaited: bool,
}

impl InterconnectRequest for BranchCheckpointListingRequest {
    type Response = BranchCheckpointListingResponse;

    const NAME: &'static str = "branch_checkpoint_listing";
    const CLASS: PoolClass = PoolClass::Replication;
}

impl InterconnectRequest for StateSyncRequest {
    type Response = StateSyncResponse;

    const NAME: &'static str = "state_sync";
    const CLASS: PoolClass = PoolClass::Replication;
}

/// Which branches hold a row in the state of one materialized relay unit on the answering node.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum MaterializedUnitBranches {
    /// The node holds no state of the unit.
    Absent,
    /// The node holds the state it numbers `instance`, after `branch_changes` changes of which
    /// branches hold a row in it: each branch's first row, each removal and each installed
    /// snapshot of another branch generation or owner run counts once. Both numbers belong to the
    /// node's current run, within which two equal values describe the same branches.
    Held { instance: u64, branch_changes: u64 },
}

/// One materialized relay unit a [`MaterializedUnitsAwaitedRequest`] names, with what the asking
/// node last learned of its branches. The unit is named by its domain, relay and unit; the
/// answering node finds the unit's state from its own assignments.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct AwaitedMaterializedUnit {
    pub domain: DomainName,
    /// The relay whose unit this is.
    pub entity: NodeRef,
    pub unit: Unit,
    /// What the asking node learned of the unit; absent when it learned nothing yet, which the
    /// owner answers at once.
    pub known: Option<MaterializedUnitBranches>,
}

/// Asks the addressed node to answer once the branches holding a row in one of `units` differ
/// from what the asking node learned of them, at once when they do now.
///
/// A node whose `REQUIRED WAIT` reads park on a materialized relay unit another node owns keeps at
/// most one such request outstanding to that node, naming every such unit, so the waits hold one
/// shared command slot per pair of nodes however many messages wait. The request has no deadline
/// of its own: like every typed request it ends with its answer, with the asking node that
/// withdraws it, or when liveness or membership end the peer.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct MaterializedUnitsAwaitedRequest {
    pub units: Vec<AwaitedMaterializedUnit>,
}

/// One unit of a [`MaterializedUnitsAwaitedRequest`] whose branches differ from what the request
/// named, as the answering node holds them.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChangedMaterializedUnit {
    pub domain: DomainName,
    /// The relay whose unit this is.
    pub entity: NodeRef,
    pub unit: Unit,
    pub branches: MaterializedUnitBranches,
}

/// The units of a [`MaterializedUnitsAwaitedRequest`] whose branches changed. It is never empty:
/// the node answers only once one of them changed.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct MaterializedUnitsAwaitedResponse {
    pub changed: Vec<ChangedMaterializedUnit>,
}

impl InterconnectRequest for MaterializedUnitsAwaitedRequest {
    type Response = MaterializedUnitsAwaitedResponse;

    const NAME: &'static str = "materialized_units_awaited";
    const CLASS: PoolClass = PoolClass::Commands;
    // The answer waits for as long as the awaited branches do not change, so it takes a shared
    // slot and never one kept for a short exchange.
    const SUBQUOTA: RequestSubquota = RequestSubquota::Shared;
    const ANSWER: RequestAnswer = RequestAnswer::Held;
}

impl InterconnectStreamRequest for FetchStateCheckpoint {
    const NAME: &'static str = "fetch_state_checkpoint";
    const CLASS: PoolClass = PoolClass::Bulk;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Transfer;
}

#[cfg(all(
    test,
    not(any(feature = "shuttle", feature = "turmoil", feature = "loom"))
))]
#[path = "runtime_state_properties.rs"]
mod replication_properties;

#[cfg(test)]
#[path = "runtime_state_tests.rs"]
mod tests;

#[cfg(all(test, not(any(feature = "shuttle", feature = "turmoil"))))]
mod wire_properties {
    use meticulous::ResultExt as _;
    use nervix_execution::Executor;

    use super::*;
    use crate::request::RkyvMessage;

    #[derive(Debug, bolero::TypeGenerator)]
    struct CheckpointDescriptionCase {
        lineage: u64,
        lsm: u64,
        length: u32,
        digest: [u8; 32],
        present: bool,
    }

    #[test]
    fn bolero_checkpoint_descriptions_round_trip_through_the_replication_wire() {
        let runtime = nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("the ordinary test runtime builds");
        bolero::check!()
            .with_iterations(256)
            .with_max_len(64)
            .with_type::<CheckpointDescriptionCase>()
            .for_each(|case| {
                runtime.block_on(async {
                    let executor = Executor::default();
                    let response = StateSyncResponse {
                        result: Ok(case.present.then_some(StateSnapshotEnvelope {
                            lineage: nervix_models::CheckpointLineage::new(case.lineage),
                            lsm: case.lsm,
                            length: u64::from(case.length),
                            digest: case.digest,
                        })),
                    };
                    let class = StateSyncRequest::CLASS;
                    let (encoded, _reservation) = response
                        .clone()
                        .encode_rkyv(executor.clone(), class, class.payload_limit(&executor))
                        .await
                        .assured("a bounded checkpoint description encodes");
                    let (decoded, _reservation) =
                        StateSyncResponse::decode_rkyv(executor, class, encoded)
                            .await
                            .assured("the encoded checkpoint description decodes");
                    assert_eq!(decoded, response);
                });
            });
    }
}
