//! Typed node-to-node requests for a domain backup cut and restore state installation.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The capture, staging room, inventory, section fetch, and state install wire
//!   contracts and their pool, quota, deadline, and coordination identity declarations, and the
//!   drain questions and view the drain exchange carries for a cut.
//! - **Depends on.** The authenticated request surface and typed vocabulary identities.
//! - **Must not know.** Archive encoding, owner staging, or how a restored graph runs.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use nervix_models::{CoordinationIdentity, DomainName, RestoreStateAuthority};
use rkyv::{Archive, Deserialize, Serialize};
use thiserror::Error;

/// The complete checkpoint set a receiving node must validate before replacing domain state.
#[derive(Debug, Clone, Copy, Default, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct RestoreStateInventory {
    pub checkpoints: u64,
    pub payload_bytes: u64,
}

use crate::{
    InterconnectRequest, InterconnectStreamRequest, PoolClass, RemoteOperationFailure,
    RequestAnswer, RequestSubquota, StatePlacementEnvelope,
};

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct CaptureDomainStateRequest {
    pub coordination: CoordinationIdentity,
    pub domain: DomainName,
    pub revision: u64,
    pub quiesced: bool,
    pub purpose: CapturePurpose,
}

/// What a node does with its share of a cut.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum CapturePurpose {
    /// Stage its sections, which the coordinator then fetches.
    Stage,
    /// Only count them, so that the coordinator learns how much staging room they take. The
    /// inventory names the counted sections, and none of them can be fetched.
    Measure,
}

/// What came of a node's share of a cut.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum DomainStateCapture {
    /// The node staged the sections its inventory names.
    Staged,
    /// The node counted the sections its inventory names. Staging them takes `room`.
    Measured { room: CaptureRoom },
    /// The node's staging area has no room for the sections now. The node keeps none of them.
    NoRoomNow,
}

/// The files a node's share of a cut stages, and how much the node's whole staging area holds.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct CaptureRoom {
    /// The length of the one file that holds every section.
    pub sections_bytes: u64,
    /// The length of the largest stored checkpoint the node copies out of its store to read it,
    /// absent when it reads none. One such copy exists at a time, beside the sections.
    pub largest_copy_bytes: Option<u64>,
    /// A share that needs more than this never fits on the node.
    pub area_bytes: u64,
}

/// A backup's coordinator asks a node to keep `room_bytes` of its staging area for what
/// `coordination` captures there. The node answers once the room is promised, however long whoever
/// holds it now needs it, and keeps it until the coordinator releases it.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReserveCaptureRoom {
    pub coordination: CoordinationIdentity,
    pub room_bytes: u64,
}

impl InterconnectRequest for ReserveCaptureRoom {
    type Response = Result<(), StagingRoomRefusal>;
    const NAME: &'static str = "backup_reserve_capture_room";
    const CLASS: PoolClass = PoolClass::Commands;
    const SUBQUOTA: RequestSubquota = RequestSubquota::StagingRoom;
    const ANSWER: RequestAnswer = RequestAnswer::Held;

    fn coordination_identity(&self) -> Option<&CoordinationIdentity> {
        Some(&self.coordination)
    }
}

/// Why a node promises a backup no staging room. Waiting changes neither answer.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "the fixed wire response says why a node promised no staging room"
    )
)]
pub enum StagingRoomRefusal {
    #[error("the asking node is not the current leader")]
    NotLeader,
    #[error("{asked_bytes} bytes are more than its whole staging area of {area_bytes} bytes")]
    LargerThanArea { asked_bytes: u64, area_bytes: u64 },
    #[error("the asking node has released what it reserves the room for")]
    Released,
}

/// A node's complete admitted-work view during the backup's domain drain.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct BackupDrainStatus {
    pub admitting_ingestors: u64,
    pub active_generators: u64,
    pub admitted_acks: u64,
    /// Relays that admitted a batch while the node read this view, so work may have reached a
    /// count after the read that would have counted it.
    pub admitting_relays: u64,
    pub buffered_relay_batches: u64,
    pub node_work_items: u64,
    pub buffered_emitter_messages: u64,
    pub publishing_emitters: u64,
    pub parked_required_waits: u64,
    pub force_flush_obligations: u64,
}

impl BackupDrainStatus {
    /// Parked dependency waits and the confirming flush do not constitute admitted records.
    pub fn holds_admitted_work(&self) -> bool {
        self.admitting_ingestors != 0
            || self.active_generators != 0
            || self.admitted_acks != 0
            || self.admitting_relays != 0
            || self.buffered_relay_batches != 0
            || self.node_work_items != 0
            || self.buffered_emitter_messages != 0
            || self.publishing_emitters != 0
    }
}

/// One step of a backup cut's drain that the coordinator asks every node.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub enum BackupCutDrainStep {
    /// Stands: the node announces its admitted work of the domain until the coordinator withdraws
    /// the question. While it holds some, it releases it: it starts a force-flush generation
    /// unless one is already running, and again once work moved. A node that holds none starts
    /// none.
    Quiet,
    /// The node starts the force-flush generation that confirms nothing is still moving, and
    /// answers once that generation finished on it.
    Confirm,
    /// The node still holds no admitted work once the confirming generations finished. It answers
    /// at once, or, while a later generation is still running on it, once that one finished or
    /// the node holds work again.
    StillQuiet,
}

/// Asks a node to answer once it reached one step of a backup cut's drain.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct BackupCutDrainRequest {
    pub coordination: CoordinationIdentity,
    pub domain: DomainName,
    pub step: BackupCutDrainStep,
}

impl InterconnectRequest for CaptureDomainStateRequest {
    type Response = Result<DomainStateCapture, RemoteOperationFailure>;
    const NAME: &'static str = "backup_capture_domain_state";
    const CLASS: PoolClass = PoolClass::Management;

    fn coordination_identity(&self) -> Option<&CoordinationIdentity> {
        Some(&self.coordination)
    }
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct CaptureInventoryRequest {
    pub coordination: CoordinationIdentity,
    pub domain: DomainName,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct CapturedSectionInventory {
    pub path: String,
    pub length: u64,
    pub digest: [u8; 32],
    pub kind: CapturedStateSectionKind,
}

#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum CapturedStateSectionKind {
    WasmDescriptor,
    KafkaOffsets,
    BranchLifecycle,
    WasmGuestBlob,
    MaterializedDescriptor,
    MaterializedIdentities,
    MaterializedColumns,
    DeduplicatorDescriptor,
    DeduplicatorKeys,
    WindowDescriptor,
    WindowInputRows,
    WindowArgumentColumns,
    InferencerDescriptor,
    InferencerTensorValues,
}

impl InterconnectRequest for CaptureInventoryRequest {
    type Response = Result<Vec<CapturedSectionInventory>, RemoteOperationFailure>;
    const NAME: &'static str = "backup_capture_inventory";
    const CLASS: PoolClass = PoolClass::Management;

    fn coordination_identity(&self) -> Option<&CoordinationIdentity> {
        Some(&self.coordination)
    }
}

/// A coordinator needs what `coordination` keeps on the node no longer, so the node gives its
/// staging room back at once.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReleaseCapturedSections {
    pub coordination: CoordinationIdentity,
    pub released: ReleasedCapture,
}

/// What a coordinator needs no longer.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum ReleasedCapture {
    /// The sections of one domain, which it fetched or no longer wants. The room reserved for the
    /// coordination stays for the domains that follow.
    Domain(DomainName),
    /// The sections of every domain, and the room reserved for them.
    Everything,
}

impl InterconnectRequest for ReleaseCapturedSections {
    type Response = ();
    const NAME: &'static str = "backup_release_captured_sections";
    const CLASS: PoolClass = PoolClass::Management;

    fn coordination_identity(&self) -> Option<&CoordinationIdentity> {
        Some(&self.coordination)
    }
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct FetchCapturedSection {
    pub coordination: CoordinationIdentity,
    pub domain: DomainName,
    pub path: String,
}

impl InterconnectStreamRequest for FetchCapturedSection {
    const NAME: &'static str = "backup_fetch_captured_section";
    const CLASS: PoolClass = PoolClass::Bulk;
    /// The bulk pool's shared stream and admission rather than the Snapshot subquota. A quiesced
    /// cut publishes new checkpoint revisions, and a replica catching up one above the bulk budget
    /// holds the peer connection's one Snapshot stream for as long as its transfer takes, which
    /// would otherwise keep the coordinator from opening a completed cut's sections.
    const SUBQUOTA: RequestSubquota = RequestSubquota::Shared;
    const WAIT_FOR_INBOUND_SLOT: bool = true;

    fn coordination_identity(&self) -> Option<&CoordinationIdentity> {
        Some(&self.coordination)
    }
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct InstallRestoredStateRequest {
    pub coordination: CoordinationIdentity,
    pub domain: DomainName,
    pub authority: RestoreStateAuthority,
    pub action: InstallRestoredStateAction,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub enum InstallRestoredStateAction {
    Publish { inventory: RestoreStateInventory },
    Chunk { offset: u64, payload: Vec<u8> },
    Finish,
}

/// Starts the upload of one restored checkpoint, whose chunks follow under the same coordination.
/// The node answers once its staging area has room for the whole checkpoint, so an upload that
/// started never stops for room. The request waits among the shared commands rather than in the
/// bulk pool, whose one Snapshot stream carries the state other nodes read meanwhile.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct BeginRestoredStateUpload {
    pub coordination: CoordinationIdentity,
    pub domain: DomainName,
    pub authority: RestoreStateAuthority,
    pub placement: StatePlacementEnvelope,
    pub branch_fingerprint: Option<[u8; 32]>,
    pub revision: u64,
    pub length: u64,
    pub digest: [u8; 32],
}

impl InterconnectRequest for BeginRestoredStateUpload {
    type Response = Result<(), RemoteOperationFailure>;
    const NAME: &'static str = "backup_begin_restored_state_upload";
    const CLASS: PoolClass = PoolClass::Commands;
    const ANSWER: RequestAnswer = RequestAnswer::Held;

    fn coordination_identity(&self) -> Option<&CoordinationIdentity> {
        Some(&self.coordination)
    }
}

impl InterconnectRequest for InstallRestoredStateRequest {
    type Response = Result<(), RemoteOperationFailure>;
    const NAME: &'static str = "backup_install_restored_state";
    const CLASS: PoolClass = PoolClass::Bulk;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Snapshot;

    fn coordination_identity(&self) -> Option<&CoordinationIdentity> {
        Some(&self.coordination)
    }
}

#[cfg(all(test, not(any(feature = "shuttle", feature = "turmoil"))))]
pub(crate) mod capture_properties;

#[cfg(all(test, not(any(feature = "shuttle", feature = "turmoil"))))]
mod wire_properties {
    use meticulous::ResultExt as _;
    use nervix_execution::Executor;
    use nervix_models::{
        ClusterNodeName, CommandExecutionReference, InferencerModelFingerprint, ModelKind,
        ModelName, RemoteRuntimeField, RemoteRuntimeValue, SchemaFingerprint, WasmStateGeneration,
    };

    use super::{capture_properties::assert_round_trip, *};
    use crate::{RemoteOperationSubject, RuntimeState};

    #[derive(Debug, bolero::TypeGenerator)]
    struct RestoreWireCase {
        term: u64,
        lease: u64,
        generation: u64,
        revision: u64,
        value: i64,
        byte: u8,
        length: u8,
        declared_length: u64,
        digest: [u8; 32],
    }

    #[test]
    fn bolero_restore_installation_requests_round_trip() {
        let runtime = nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("the ordinary test runtime builds");
        bolero::check!()
            .with_iterations(128)
            .with_max_len(128)
            .with_type::<RestoreWireCase>()
            .for_each(|case| {
                runtime.block_on(async {
                    let executor = Executor::default();
                    let leader = ClusterNodeName::parse(&format!("node-{}", case.byte))
                        .assured("the generated node name is valid");
                    let domain = DomainName::parse("orders").assured("the domain is valid");
                    let authority = RestoreStateAuthority {
                        leader: leader.clone(),
                        term: case.term.max(1),
                        execution: CommandExecutionReference::parse(format!(
                            "restore-{}",
                            case.generation
                        ))
                        .assured("the generated reference is valid"),
                        mutation_revision: case.lease.max(1),
                        generation: case.generation.max(1),
                    };
                    let json = serde_json::to_vec(&authority).assured("the authority encodes");
                    assert_eq!(
                        serde_json::from_slice::<RestoreStateAuthority>(&json)
                            .assured("the authority decodes"),
                        authority
                    );
                    let schema = SchemaFingerprint::from_digest(case.digest);
                    let states = [
                        RuntimeState::BranchAggregated,
                        RuntimeState::Correlator { schema },
                        RuntimeState::Deduplicator { schema },
                        RuntimeState::KafkaOffset,
                        RuntimeState::MaterializedRelay { schema },
                        RuntimeState::Inferencer {
                            schema,
                            model: InferencerModelFingerprint::from_digest(case.digest),
                        },
                        RuntimeState::WasmProcessor {
                            schema,
                            generation: WasmStateGeneration::try_from(case.generation.max(1))
                                .assured("the generated state generation is positive"),
                        },
                        RuntimeState::WindowProcessor { schema },
                        RuntimeState::BranchLru { schema },
                        RuntimeState::Reorderer { schema },
                    ];
                    let mut uploads = Vec::new();
                    for state in states {
                        nervix_primitives::task::consume_budget().await;
                        let kind = match state {
                            RuntimeState::BranchAggregated
                            | RuntimeState::MaterializedRelay { .. }
                            | RuntimeState::BranchLru { .. } => ModelKind::Relay,
                            RuntimeState::Correlator { .. } => ModelKind::Correlator,
                            RuntimeState::Deduplicator { .. } => ModelKind::Deduplicator,
                            RuntimeState::KafkaOffset => ModelKind::Ingestor,
                            RuntimeState::WasmProcessor { .. } => ModelKind::WasmProcessor,
                            RuntimeState::WindowProcessor { .. } => ModelKind::WindowProcessor,
                            RuntimeState::Inferencer { .. } => ModelKind::Inferencer,
                            RuntimeState::Reorderer { .. } => ModelKind::Reorderer,
                        };
                        for scope in 0..3 {
                            let fields = vec![RemoteRuntimeField {
                                name: "tenant".to_string(),
                                value: RemoteRuntimeValue::I64(case.value),
                            }]
                            .into_boxed_slice();
                            let branch_key = match scope {
                                0 => nervix_models::RemoteBranchKey::Unparametrized,
                                1 => nervix_models::RemoteBranchKey::Direct(fields),
                                _ => nervix_models::RemoteBranchKey::parametrized(
                                    fields,
                                    Some(nervix_models::InheritedPartitionOrigin {
                                        partition: nervix_models::ExternalPartition::new(0),
                                        epoch: nervix_models::PartitionEpochNumber::FIRST,
                                        unit: nervix_models::Unit::SINGLE,
                                    }),
                                ),
                            };
                            for length in [0, u64::MAX, case.declared_length] {
                                uploads.push(BeginRestoredStateUpload {
                                    coordination: CoordinationIdentity::new(
                                        leader.clone(),
                                        case.term.max(1),
                                        case.revision,
                                    ),
                                    domain: domain.clone(),
                                    authority: authority.clone(),
                                    placement: StatePlacementEnvelope {
                                        domain: domain.clone(),
                                        state,
                                        kind,
                                        identifier: ModelName::parse("accumulator")
                                            .assured("the processor name is valid"),
                                        unit: nervix_models::Unit::SINGLE,
                                        branch_key: branch_key.clone(),
                                    },
                                    branch_fingerprint: branch_key
                                        .is_parametrized()
                                        .then_some(case.digest),
                                    revision: case.revision,
                                    length,
                                    digest: case.digest,
                                });
                            }
                        }
                    }
                    for upload in uploads {
                        nervix_primitives::task::consume_budget().await;
                        assert_round_trip(&executor, BeginRestoredStateUpload::CLASS, upload).await;
                    }
                    let actions = [
                        InstallRestoredStateAction::Chunk {
                            offset: case.revision,
                            payload: vec![case.byte; usize::from(case.length)],
                        },
                        InstallRestoredStateAction::Finish,
                        InstallRestoredStateAction::Publish {
                            inventory: RestoreStateInventory {
                                checkpoints: case.revision,
                                payload_bytes: u64::from(case.length),
                            },
                        },
                    ];
                    for action in actions {
                        nervix_primitives::task::consume_budget().await;
                        let request = InstallRestoredStateRequest {
                            coordination: CoordinationIdentity::new(
                                leader.clone(),
                                case.term.max(1),
                                case.revision,
                            ),
                            domain: domain.clone(),
                            authority: authority.clone(),
                            action,
                        };
                        assert_round_trip(&executor, InstallRestoredStateRequest::CLASS, request)
                            .await;
                    }
                    for class in [
                        InstallRestoredStateRequest::CLASS,
                        BeginRestoredStateUpload::CLASS,
                    ] {
                        nervix_primitives::task::consume_budget().await;
                        let accepted = Ok::<(), RemoteOperationFailure>(());
                        assert_round_trip(&executor, class, accepted).await;
                        let subject = RemoteOperationSubject::domain(&domain);
                        for failure in [
                            RemoteOperationFailure::rejected(subject.clone()),
                            RemoteOperationFailure::unavailable(subject.clone()),
                            RemoteOperationFailure::not_ready(subject.clone()),
                            RemoteOperationFailure::failed(
                                subject,
                                format!("restore-{}", case.value),
                            ),
                        ] {
                            assert_round_trip(&executor, class, Err::<(), _>(failure)).await;
                        }
                    }
                });
            });
    }
}

#[cfg(test)]
mod tests {
    use super::BackupDrainStatus;

    #[test]
    fn parked_waits_and_flush_completion_are_separate_from_admitted_work() {
        let mut status = BackupDrainStatus {
            admitting_ingestors: 0,
            active_generators: 0,
            admitted_acks: 0,
            admitting_relays: 0,
            buffered_relay_batches: 0,
            node_work_items: 0,
            buffered_emitter_messages: 0,
            publishing_emitters: 0,
            parked_required_waits: 2,
            force_flush_obligations: 1,
        };
        assert!(!status.holds_admitted_work());
        status.admitted_acks = 1;
        assert!(status.holds_admitted_work());
        status.admitted_acks = 0;
        status.admitting_relays = 1;
        assert!(status.holds_admitted_work());
        status.admitting_relays = 0;
        status.node_work_items = 1;
        assert!(status.holds_admitted_work());
        status.node_work_items = 0;
        status.publishing_emitters = 1;
        assert!(status.holds_admitted_work());
    }
}
