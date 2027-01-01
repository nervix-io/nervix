//! The authenticated HTTP/2 transport between Nervix nodes.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Mutual TLS, class-isolated HTTP/2 pools, bounded rkyv messages, flow control,
//!   deadlines, relay transfer admission, reconciliation, and cancellation.
//! - **Depends on.** Execution admission and the vocabulary carried by internal operations.
//! - **Must not know.** Runtime graphs, schedules, or the semantic outcome of an operation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{collections::BTreeMap, io, net::SocketAddr, time::Duration};

use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_dns::{DnsLookupError, DnsLookupFailure};
use nervix_execution::{ChargedBytes, Executor, Reservation};
use nervix_models::{
    ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName, CodecName, ConnectorKind,
    CoordinationIdentity, DomainClockProgress, DomainName, EmitterName, FieldName, GateOperation,
    IngestorName, LookupName, ModelKind, ModelName, MoveStep, NodeEndpoint, NodePrerequisites,
    NodeRef, OwnershipStateRecoveryOutcome, OwnershipStateReset, PrerequisiteMismatch, RelayName,
    RemoteAckRegistration, RemoteAckResolution, RemoteRuntimeRecordMetadata, ReportedError,
    ResourceName, SHORTEST_POSITIVE_DURATION, SubscriptionBinding, Timestamp, Unit,
    WasmStateResetScope,
};
use nervix_primitives::sync::watch;
use rkyv::{Archive, Deserialize, Serialize};
use strum::IntoStaticStr;
use thiserror::Error;

mod application_progress;
mod authentication;
mod branch_counts;
pub use branch_counts::{CountBranchesRequest, CountBranchesResponse, PartitionBranchCount};
mod branch_ownership;
pub use branch_ownership::{
    AskedStanding, BranchDecisionChange, BranchDecisionKind, BranchExchangeRefusal,
    BranchOwnershipAnswer, BranchOwnershipRequest, BranchOwnershipResponse, BranchPartitionSubject,
    BranchPlaceMode, BranchPublicationRequest, BranchPublicationResponse, BranchReference,
    BranchTableEntryWire, BranchTablePageRequest, BranchTablePublication, BranchTableStanding,
    BranchWorkReport, HeldBranchTable,
};
pub mod backup;
mod capability_publication;
mod client_endpoints;
mod client_producer_rows;
mod domain_memory;
pub mod domain_stop;
pub mod domain_sync;
pub mod entity_drop;
mod relay_message_span;
mod relay_parts_memory;
mod remote_ack_watch_charge;
pub use relay_message_span::{RelayMessagePosition, RelayMessageSpan};
pub use relay_parts_memory::{RelayPartsHold, RelayPartsMemory};
pub use remote_ack_watch_charge::RemoteAckWatchCharge;
mod connection;
mod entropy;
mod handoff_releases;
mod health;
mod identity;
mod inferencer_description;
mod kafka_start;
mod listener;
mod node_drain;
mod node_memory;
mod observation;
mod operation;
mod partition_transition;
mod peer_resolver;
mod peer_target;
mod pool;
mod publication_rehearsal;
mod request;
mod retry;
mod runtime_state;
mod settings;
#[cfg(all(test, feature = "turmoil"))]
#[path = "../tests/simulation/runner.rs"]
mod simulation_runner;
#[cfg(all(test, feature = "turmoil"))]
#[path = "../tests/simulation/utc.rs"]
mod simulation_utc;
pub mod state_change;
mod wasm_state;
mod wire;

pub use application_progress::{
    ApplicationCompletionPeersRequest, ApplicationCompletionPeersResponse, ApplicationProgress,
    ApplicationProgressPhase, ApplicationProgressReceipt, ApplicationProgressReport,
    ApplicationRevisionRequest, HttpsListenerInstallation, RuntimeApplicationFailure,
};
pub use authentication::TransportClock;
pub use client_endpoints::{
    ClientEndpoint, ClientEndpointEntity, ClientEndpointsAwaitedRequest,
    ClientEndpointsAwaitedResponse,
};
pub use client_producer_rows::{ForwardedProducerRows, ForwardedProducerRowsPart};
#[cfg(feature = "shuttle")]
pub use connection::IncomingQueue;
pub use connection::{
    AcknowledgementUnderWay, ChargedItem, DuplexCodec, DuplexItems, DuplexReceiver,
    DuplexResponses, DuplexSendProgress, DuplexSender, EncodedMessage, IncomingByteStream,
    IncomingEnvelopes, MemberLink, ReceivedChunk, RelayAdmission, RelayCancellationGuard,
    RelayQuestion, RelayQuestionWrite, RelaySendProgress, RelayUndecidedRun,
    relay_channel_watermark_bytes,
};
pub use domain_memory::{DescribeDomainMemoryRequest, DescribeDomainMemoryResponse};
pub use entropy::TransportEntropy;
pub use handoff_releases::{
    HandoffRelease, HandoffReleaseCount, HandoffReleasesAnswer, HandoffReleasesRequest,
};
pub use health::{
    HealthProbeAnswer, LossRuling, ProbeEvidence, ProbeFinding, ProbeHistory, ProbeStanding,
    RunProbes, RunStanding,
};
pub use identity::{
    ClusterIdError, JoinTerms, MAX_CLUSTER_ID_BYTES, TlsConfigBundle, TransportIdentity,
    validate_cluster_id,
};
pub use inferencer_description::DescribeInferencerRequest;
pub use kafka_start::{KafkaStartAction, KafkaStartRequest, KafkaStartResponse};
pub use listener::{AcceptRetryDelay, AcceptRetryDelayError, is_connection_accept_failure};
pub use node_drain::{
    StoppingNodeDrainAction, StoppingNodeDrainRequest, StoppingNodeDrainResponse,
    StoppingNodeUnmoved,
};
pub use node_memory::{DescribeNodeMemoryRequest, DescribeNodeMemoryResponse};
pub use observation::{
    ConnectionDirection, ConnectionFailureReason, RelayAdmissionOutcome, RequestAnswer,
    RequestOutcome, StreamResetReason, TransferDirection, TransportCounters, TransportSnapshot,
};
pub use operation::{RemoteOperationFailure, RemoteOperationFailureKind, RemoteOperationSubject};
pub use partition_transition::{
    AwaitedUnitHoldings, BranchClaimRequest, ChangedUnitHoldings, KeyTakeover,
    PartitionCatalogEntry, PartitionCatalogKey, PartitionCatalogShard, PartitionCatalogStatus,
    PartitionClaimOutcome, PartitionClaimSubject, PartitionForgetConfirmation,
    PartitionHoldingsAwaitedRequest, PartitionHoldingsAwaitedResponse, PartitionHoldingsRequest,
    PartitionHoldingsResponse, PartitionKeyDemandRequest, PartitionKeyDemandResponse,
    PartitionKeyLocation, PartitionKeyOfferEnd, PartitionKeyOfferRequest,
    PartitionKeyOfferResponse, PartitionKeyTakeover, PartitionReleaseTime,
    PartitionTransitionAnswer, PartitionTransitionDrainRequest, PartitionTransitionDrainStatus,
    PartitionTransitionRequest, PartitionTransitionResponse, ProcessorClaimRequest,
    ProcessorForgetRequest, ReleasedBranch, ReleasedCheckpoint, ReleasedKey, ReleasedRow,
    StateClaimRequest, UnitHoldingsRevision, UnitPartitionHoldings,
};
pub use peer_resolver::PeerResolver;
pub use peer_target::PeerTarget;
pub use pool::PoolClass;
pub use publication_rehearsal::{
    PublicationRehearsalRequest, PublicationRehearsalStep, RehearsedParkedRecords, RehearsedShare,
};
use request::RequestState;
// This is already the public supertrait and response bound of the typed request contracts.
// Keep that same bounded codec nameable by callers crossing the engine boundary.
#[doc(hidden)]
pub use request::RkyvMessage;
pub use request::{
    ApplicationHealthProbe, DomainClockAttachReceipt, DomainClockAttachRequest,
    HandlerRegistrationError, InterconnectDuplexRequest, InterconnectRequest,
    InterconnectStreamRequest, MemberReturns, RemoteRequestFailure, RequestContext, RequestError,
    RequestFitError, RequestSubquota, StreamHandlerError, StreamingResponse,
};
pub use retry::{LinkState, PeerRetry, PeerRunChanges, RetryEnd, Undelivered};
pub use runtime_state::{
    AwaitedMaterializedUnit, BranchCheckpointCursor, BranchCheckpointListing,
    BranchCheckpointListingRequest, BranchCheckpointListingResponse, BranchCheckpointPage,
    BranchCheckpointRevision, BranchCheckpointsChanged, ChangedMaterializedUnit,
    DescribeKafkaOffsets, FetchStateCheckpoint, KafkaOffsetRevision, MaterializedUnitBranches,
    MaterializedUnitsAwaitedRequest, MaterializedUnitsAwaitedResponse, OfferedCheckpoint,
    OwnershipHandoffCheckpoint, ReplicaReadiness, RuntimeState, RuntimeStateKind,
    StateCheckpointAvailable, StateCheckpointRead, StatePlacementEnvelope, StateReplicaReadiness,
    StateReplicationAck, StateSchema, StateSnapshotEnvelope, StateSyncRequest, StateSyncResponse,
    SyncKafkaOffsets,
};
pub use settings::{
    BulkChunkBytes, BulkReceiveWindow, BulkReceiveWindowError, ConcurrentHandshakes,
    ConnectionReceiveWindow, ConnectionSetupTimeout, DuplexSetupDeadline, ExchangeDeadline,
    ExchangeDeadlineKind, HTTP2_INITIAL_CONNECTION_WINDOW_BYTES, IncomingQueueCapacity,
    InterconnectLiveness, MAX_HTTP2_WINDOW_BYTES, MaxReconnectBackoff, PeerReceiveOverrides,
    PeerReceiveSettings, PeerReceiveSettingsError, PingInterval, PingTimeout, ReconnectBackoff,
    ReconnectJitterPermille, RelayBatchBytes, RelayChannelRetention, RelayDecodedBytes,
    StreamReceiveWindow, StreamRequestWait, TransportSettingValues, TransportSettings,
    TransportSettingsError,
};
pub use wasm_state::{
    CoordinateWasmStateResetRequest, CoordinateWasmStateResetResponse,
    RecoverWasmProcessorStateRequest, RecoverWasmProcessorStateResponse,
    WasmStateResetRuntimeAction, WasmStateResetRuntimeRequest, WasmStateResetRuntimeResponse,
    WasmStateResetTarget,
};
pub use wire::WIRE_CONTRACT;

/// Maximum header block carried by the interconnect's fixed request envelope.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "bounds the fixed internal HTTP/2 header envelope")
)]
const DEFAULT_MAX_HEADER_BYTES: u32 = 16 * 1024;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "receiver-enforced slack for the typed record envelope"
    )
)]
pub(crate) const RKYV_RECORD_OVERHEAD_BYTES: u64 = 4 * 1024;

#[derive(Debug, Clone)]
pub struct TransportOptions {
    pub reconnect_jitter_permille: u16,
    /// Positive pause after a node-local accept failure.
    pub accept_retry_delay: nervix_models::Setting<AcceptRetryDelay>,
    /// Explicit receiver claims; absence derives each limit from the supplied executor.
    pub peer_receive: Option<settings::PeerReceiveSettings>,
    pub max_concurrent_handshakes: usize,
    pub incoming_queue_capacity: usize,
    /// The HTTP/2 receive windows of every pool but bulk: what one stream, and one connection,
    /// may receive before its reader returns any of it.
    pub initial_stream_window_bytes: u32,
    pub initial_connection_window_bytes: u32,
    /// The receive window each stream of a bulk connection grants its sender. A bulk connection
    /// grants all of its streams this window at once, and every stream it leases backs its window
    /// with a Transfer reservation for as long as it is open.
    pub max_header_bytes: u32,
    pub connection_setup_timeout: Duration,
    pub reconnect_backoff: Duration,
    pub max_reconnect_backoff: Duration,
    /// The source of this transport's process epoch and relay grant identifiers.
    pub entropy: TransportEntropy,
}

impl Default for TransportOptions {
    fn default() -> Self {
        TransportSettings::default().options(None)
    }
}

impl TransportOptions {
    /// Jitter never increases the configured retry ceiling and consumes no entropy when disabled.
    pub(crate) fn retry_delay(&self, base: Duration) -> Duration {
        if self.reconnect_jitter_permille == 0 {
            return base;
        }
        let fraction = self.entropy.next_u64() % (u64::from(self.reconnect_jitter_permille) + 1);
        let fraction = u32::try_from(fraction)
            .verified("validated jitter contains at most one thousand parts");
        let thousandth = nervix_primitives::expect_lint!(
            nervix::hidden_tunable,
            "the jitter setting counts thousandths of the delay, so a thousandth of the delay is \
             the setting's unit, not a chosen ratio: the setting chooses the fraction",
            base / 1000
        );
        let reduction = thousandth
            .checked_mul(fraction)
            .verified("at most one thousand thousandths fit the original delay");
        base.checked_sub(reduction)
            .verified("a jitter fraction of at most one thousand cannot exceed its base")
            .max(SHORTEST_POSITIVE_DURATION)
    }

    pub(crate) fn validate(&self) -> Result<(), Report<TransportError>> {
        if self.reconnect_jitter_permille > 1000 {
            return Err(Report::new(TransportSettingsError::Jitter(
                self.reconnect_jitter_permille,
            ))
            .change_context(TransportError::Settings));
        }
        let nonzero = [
            (self.max_concurrent_handshakes, "max_concurrent_handshakes"),
            (self.incoming_queue_capacity, "incoming_queue_capacity"),
        ];
        for (value, name) in nonzero {
            if value == 0 {
                return Err(Report::new(TransportError::InvalidOptions {
                    reason: format!("{name} must be greater than zero"),
                }));
            }
        }
        if self.initial_stream_window_bytes == 0
            || self.initial_connection_window_bytes == 0
            || self.max_header_bytes == 0
        {
            return Err(Report::new(TransportError::InvalidOptions {
                reason: "HTTP/2 windows and header limit must be greater than zero".to_string(),
            }));
        }
        if self.connection_setup_timeout.is_zero() || self.reconnect_backoff.is_zero() {
            return Err(Report::new(TransportError::InvalidOptions {
                reason: "transport deadlines must be greater than zero".to_string(),
            }));
        }
        if self.max_reconnect_backoff < self.reconnect_backoff {
            return Err(Report::new(TransportError::InvalidOptions {
                reason: "max_reconnect_backoff must not be below reconnect_backoff".to_string(),
            }));
        }
        TransportSettings::validate_deadline(
            "interconnect-connection-setup-timeout",
            self.connection_setup_timeout,
        )
        .change_context(TransportError::Settings)?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub enum Envelope {
    RelayPayload(RelayPayload),
    Ack(RemoteAckResolution),
    Control(ControlEnvelope),
}

#[derive(Debug, Clone, PartialEq)]
pub struct RelayPayload {
    /// The sender's validated policy, retained for this delivery across live updates.
    pub ack_timing: nervix_models::RemoteAckTiming,
    /// Logical decoded bytes measured by the canonical runtime batch owner.
    pub decoded_bytes: u64,
    pub delivery: RelayDelivery,
    pub route: RelayPayloadRoute,
    pub domain: DomainName,
    pub relay: RelayName,
    /// The unit of `relay` this payload is addressed to: the partition its key lands in for a relay
    /// of a partitioned parametrizer, and the relay's one `Single` unit otherwise. An owner admits
    /// an ingress payload only for a unit it owns whose key lands there.
    pub unit: Unit,
    /// The branch the rows belong to. The receiver counts them in it before it admits them, unless
    /// they are a session's, for which it only follows how long the branch lasts. `None` when the
    /// sender knows no branch that has them.
    pub branch: Option<RelayPayloadBranch>,
    pub key: nervix_models::RemoteBranchKey,
    /// The batch's Arrow IPC body, encoded once and shared. Every destination in a fanout and
    /// every retry of one delivery carries this same allocation, charged once, and writes a slice
    /// of it to its socket.
    pub batch_ipc: ChargedBytes,
    pub metadata: Vec<RemoteRuntimeRecordMetadata>,
    pub acks: Vec<Option<RemoteAckRegistration>>,
    pub admission: Option<RemoteAckRegistration>,
}

/// The lifetime of the branch that a payload's rows belong to, and where the rows came from.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct RelayPayloadBranch {
    /// Which of the key's successive branches holds the rows.
    pub incarnation: u64,
    pub origin: RelayRowsOrigin,
}

/// Where a branch's rows came from, which decides whether they keep its `TTL` from counting.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum RelayRowsOrigin {
    /// The branch accepted them, or made them of what it accepted.
    Accepted,
    /// The branch made them by itself, as a generator does.
    Generated,
}

/// The stable position of one relay batch in its sender-owned logical channel.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct RelayDelivery {
    /// The channel's identity. A sender process creates the incarnations of its channels in
    /// increasing byte order; a receiver relies on that to refuse a channel it no longer retains
    /// anything for, because every such channel lies at or below the greatest one it forgot.
    pub channel_incarnation: [u8; 16],
    pub sequence: u64,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum RelayAdmissionStatus {
    Reserved,
    BodyReceived,
    Admitted,
    Rejected(String),
    Cancelled,
    Retired,
    Unknown,
    Indeterminate,
    /// The receiver ended the body stream before taking the batch. This position cannot admit it.
    BodyInterrupted,
}

impl RelayAdmissionStatus {
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::Admitted
                | Self::Rejected(_)
                | Self::Cancelled
                | Self::Retired
                | Self::BodyInterrupted
        )
    }
}

/// Why a receiver did not issue a relay grant.
///
/// A capacity refusal is temporary: the receiver answered, and it has no room for the delivery at
/// the moment, so its sender asks again. Every other refusal is permanent for the grant that asked:
/// asking again with the same grant is refused the same way.
#[derive(
    Debug,
    Clone,
    Copy,
    Archive,
    Serialize,
    Deserialize,
    PartialEq,
    Eq,
    strum::AsRefStr,
    strum::Display,
    strum::EnumCount,
    strum::EnumIter,
)]
#[strum(serialize_all = "snake_case")]
pub enum RelayGrantRefusal {
    /// The receiver had no room for the grant within the wait its sender declared: room in Data for
    /// the request, or for the body, the largest decoded batch, the decode scratch and the
    /// acknowledgement watches a grant reserves together, or a worker to decode the request.
    Memory,
    /// The application queue has no item left for another delivery, or the application that reads it
    /// has ended, as a stopping node's does before its transport.
    QueueItem,
    /// The capacity kept for the terminal admission outcomes of granted deliveries is taken.
    TerminalOutcome,
    /// The delivery's channel still has an unadmitted batch.
    ChannelBusy,
    /// The grant names a sender process epoch other than its authenticated connection's.
    SenderEpoch,
    /// The grant names a body or a decoded batch beyond the receiver's bounds. The receiver answers
    /// with the bounds it asks for the batch's parts within.
    ReceiveBounds,
    /// The grant is about more rows than the receiver takes in one delivery, whatever their body
    /// takes. Its request, which describes every one of them, is longer than the receiver reads for
    /// one relay operation. Or the receiver's relay memory could never hold the delivery with what
    /// it keeps about every row until the row is answered: at all, or beside the batches the
    /// receiver itself sends in parts, whose rows this delivery can be bringing back. The sender
    /// asks for fewer of the rows instead.
    RowDescriptions,
    /// The grant carries no admission registration.
    MissingAdmission,
    /// The grant's admission registration names a node other than its authenticated sender.
    ForeignRegistrar,
    /// The grant names content other than what its delivery identity was first granted with.
    ContentConflict,
    /// The grant's sequence is out of order in a channel the receiver retains.
    OutOfOrder,
    /// The grant's admission registration is already active for another delivery.
    AdmissionActive,
    /// The receiver has never opened this channel, so its nonzero continuation was not admitted.
    ChannelUnopened,
}

impl RelayGrantRefusal {
    /// Whether the refusal is temporary: the receiver has no room for the delivery at the moment, or
    /// takes none until the run that replaces it.
    pub fn is_capacity(self) -> bool {
        matches!(
            self,
            Self::Memory | Self::QueueItem | Self::TerminalOutcome | Self::ChannelBusy
        )
    }

    pub const fn index(self) -> usize {
        match self {
            Self::Memory => 0,
            Self::QueueItem => 1,
            Self::TerminalOutcome => 2,
            Self::ChannelBusy => 3,
            Self::SenderEpoch => 4,
            Self::ReceiveBounds => 5,
            Self::MissingAdmission => 6,
            Self::ForeignRegistrar => 7,
            Self::ContentConflict => 8,
            Self::OutOfOrder => 9,
            Self::AdmissionActive => 10,
            Self::ChannelUnopened => 11,
            Self::RowDescriptions => 12,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelayAdmissionDecision {
    Admitted,
    Cancelled,
}

#[derive(
    Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash,
)]
pub enum RelayPayloadKind {
    Routed,
    SubscriptionFanout,
    Ingress,
}

/// Where a relay payload goes, with the original message position for runtime fan-out.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum RelayPayloadRoute {
    Routed(#[rkyv(with = rkyv::with::AsBox)] RelayMessagePosition),
    SubscriptionFanout,
    /// The rows enter the relay at the owner of their unit, which the sender's route names.
    ///
    /// Every node installs a route change on its own, so the receiver can still be on the route the
    /// change replaced. `installed_by` is the committed runtime revision that installed the
    /// sender's route, by which a receiver that does not own the unit tells which of the two is
    /// behind. It is absent for a route no committed revision installed.
    Ingress {
        #[rkyv(with = rkyv::with::AsBox)]
        installed_by: Option<u64>,
    },
}

impl RelayPayloadRoute {
    /// The per-destination delivery channel class. Positions within a batch share this channel.
    pub const fn kind(self) -> RelayPayloadKind {
        match self {
            Self::Routed(_) => RelayPayloadKind::Routed,
            Self::SubscriptionFanout => RelayPayloadKind::SubscriptionFanout,
            Self::Ingress { .. } => RelayPayloadKind::Ingress,
        }
    }

    /// Preserve the original positions when a batch travels in parts.
    pub fn at_offset(self, rows: u64) -> Option<Self> {
        match self {
            Self::Routed(first) => Some(Self::Routed(first.offset(rows)?)),
            Self::SubscriptionFanout | Self::Ingress { .. } => Some(self),
        }
    }
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub enum ControlEnvelope {
    Terminate,
    StateReplicationAck(StateReplicationAck),
    StateCheckpointAvailable(StateCheckpointAvailable),
    BranchCheckpointsChanged(BranchCheckpointsChanged),
    StateReplicaReadiness(StateReplicaReadiness),
    RuntimeErrorEvent(RuntimeErrorEvent),
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct SubscriptionInterestVisibilityRequest {
    pub subscriber: ClusterNodeIdentity,
    pub domain: DomainName,
    pub relay: RelayName,
    /// The renewed interest must be visible even if an earlier advertisement is still present.
    pub minimum_version: u64,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct SubscriptionInterestVisibilityResponse {
    pub result: Result<(), RemoteOperationFailure>,
}

/// A failure a node recovered from, as it reaches every peer's sessions: its display text and, when
/// it reports an error of a graph node, that error's class and producing node as typed fields.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct RuntimeErrorEvent {
    pub message: String,
    pub error: Option<ReportedError>,
}

/// One replaceable report from the committed authority for a domain clock.
///
/// The typed request contract assigns these reports to the bounded progress subquota. A response
/// confirms that the authenticated receiver evaluated the report against its current fence; it
/// does not establish or replace the receiver's committed clock mapping.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct DomainClockProgressRequest {
    pub domain_id: DomainName,
    pub progress: DomainClockProgress,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct CaptureOwnershipHandoffStateRequest {
    pub step: MoveStep,
    pub source: ClusterNodeName,
    pub source_incarnation: ClusterNodeIncarnation,
    pub domain: DomainName,
    pub entity: NodeRef,
    pub unit: Unit,
    pub selection: OwnershipHandoffSelection,
}

/// The part of a frozen intake's state that belongs to one published instance layout.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct IngestorUnitSelection {
    pub unit: Unit,
    pub count: std::num::NonZeroU64,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub enum OwnershipHandoffSelection {
    Unit,
    IngestorUnits {
        selection: IngestorUnitSelection,
        checkpoints: Vec<OwnershipHandoffCheckpoint>,
    },
}

/// One frozen source unit, before the coordinator publishes a replacement intake layout.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct OwnershipHandoffSource {
    pub node: ClusterNodeName,
    pub incarnation: ClusterNodeIncarnation,
    pub unit: Unit,
    pub checkpoints: Vec<OwnershipHandoffCheckpoint>,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub enum OwnershipHandoffInput {
    Unit(Vec<OwnershipHandoffCheckpoint>),
    IngestorUnits {
        selection: IngestorUnitSelection,
        schema_fingerprint: nervix_models::SchemaFingerprint,
        kafka_offsets: bool,
        recipient: ClusterNodeName,
        recipient_incarnation: ClusterNodeIncarnation,
        sources: Vec<OwnershipHandoffSource>,
    },
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct PrepareOwnershipHandoffStateRequest {
    pub step: MoveStep,
    pub source: ClusterNodeName,
    pub destination: ClusterNodeName,
    pub source_incarnation: ClusterNodeIncarnation,
    pub destination_incarnation: ClusterNodeIncarnation,
    pub domain: DomainName,
    pub entity: NodeRef,
    pub unit: Unit,
    pub input: OwnershipHandoffInput,
}

impl PrepareOwnershipHandoffStateRequest {
    pub fn recipient(&self) -> (&ClusterNodeName, ClusterNodeIncarnation) {
        match &self.input {
            OwnershipHandoffInput::Unit(_) => (&self.destination, self.destination_incarnation),
            OwnershipHandoffInput::IngestorUnits {
                recipient,
                recipient_incarnation,
                ..
            } => (recipient, *recipient_incarnation),
        }
    }
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum OwnershipHandoffParticipant {
    Source {
        node: ClusterNodeName,
        incarnation: ClusterNodeIncarnation,
        units: Vec<Unit>,
    },
    Destination,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct ConfirmOwnershipHandoffStateRequest {
    pub step: MoveStep,
    pub source: ClusterNodeName,
    pub destination: ClusterNodeName,
    pub source_incarnation: ClusterNodeIncarnation,
    pub destination_incarnation: ClusterNodeIncarnation,
    pub domain: DomainName,
    pub entity: NodeRef,
    pub unit: Unit,
    pub participant: OwnershipHandoffParticipant,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct ForcedOwnershipRecoveryRound {
    pub leader_term: u64,
    pub coordination: CoordinationIdentity,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct PrepareForcedOwnershipRecoveryRequest {
    pub round: ForcedOwnershipRecoveryRound,
    /// The coordinator captures this budget from the policy that planned the transition.
    pub recovery_budget: nervix_models::ClusterParameterDuration,
    pub operation_id: String,
    pub source: ClusterNodeName,
    pub destination: ClusterNodeName,
    pub destination_incarnation: ClusterNodeIncarnation,
    pub domain: DomainName,
    pub entity: NodeRef,
    pub unit: Unit,
    pub base_schedule_fingerprint: [u8; 32],
    pub target_schedule_fingerprint: [u8; 32],
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct DiscardForcedOwnershipRecoveryRequest {
    pub preparation: PrepareForcedOwnershipRecoveryRequest,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct ForcedOwnershipRecoveryPreparation {
    pub state_recovery: OwnershipStateRecoveryOutcome,
    pub resets: Vec<OwnershipStateReset>,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "the fixed handoff wire response carries its remote rejection outcome"
    )
)]
pub enum OwnershipHandoffFailure {
    #[error("{reason}")]
    Rejected { reason: String },
    /// The destination refused to become a new placement destination because its own process
    /// incarnation advertised that it is terminating, whatever its coordinator's view still shows.
    #[error("destination node '{node}' is terminating")]
    DestinationTerminating { node: ClusterNodeName },
    /// The operation's own budget passed before the participant finished, while every node it
    /// waited for still lived. The operation fails and every node keeps what it held.
    #[error("the operation's budget passed before the participant finished")]
    BudgetPassed,
    /// The destination of a move that switched holds no copy of the moved state, so it does not
    /// run the unit. The move's executor records an explicit reset of the unit, which the
    /// destination then starts without its state; the unit never starts silently empty.
    #[error("node '{node}' holds no copy of the state its move switched to it")]
    CopyMissing { node: ClusterNodeName },
}

impl OwnershipHandoffFailure {
    pub fn rejected(reason: impl Into<String>) -> Self {
        Self::Rejected {
            reason: reason.into(),
        }
    }
}

pub type OwnershipHandoffResponse<T> = Result<T, OwnershipHandoffFailure>;

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct ActivateOwnershipHandoffStateRequest {
    pub step: MoveStep,
    pub source: ClusterNodeName,
    pub destination: ClusterNodeName,
    pub source_incarnation: ClusterNodeIncarnation,
    pub destination_incarnation: ClusterNodeIncarnation,
    pub domain: DomainName,
    pub entity: NodeRef,
    pub unit: Unit,
    pub activation_budget: Duration,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct KafkaDomainOffsetDescribeEnvelope {
    pub topic: String,
    pub instances: u64,
    pub observed_partitions: Vec<i32>,
    pub rebalance_epoch: u64,
    pub instance_assignments: Vec<Vec<i32>>,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct IngestorDescribeEnvelope {
    pub source_metrics: Vec<String>,
    pub running: bool,
    pub ready: bool,
    pub quiesce_state: Option<String>,
    pub quiesce_buffered_records: u64,
    pub quiesce_buffered_bytes: u64,
    pub quiesce_dropped_total: u64,
    pub quiesce_rejected_total: u64,
    pub transport_redeliveries_total: u64,
    pub decode_rejections_total: u64,
    pub last_decode_rejection: Option<DecodeRejectionEnvelope>,
    pub oversized_payloads_total: u64,
    pub memory_backpressure_paused: bool,
    pub connection_error: Option<String>,
    pub misconfigured: bool,
    pub reconnect_backoff: Option<String>,
    pub reconnect_wait_millis: Option<u64>,
    /// The outside system's back-off hint the unit honours for its transient error: the field it
    /// was stated in and the wait it asked for.
    pub server_backoff: Option<String>,
    pub kafka_domain_offsets: Option<KafkaDomainOffsetDescribeEnvelope>,
    pub client_producers: Option<ClientProducersDescribeEnvelope>,
    /// What the unit's `RATE LIMIT` allowance held back and rejected on the node that executes it,
    /// for an ingestor whose running plan writes one.
    pub rate_limit: Option<IngestorRateLimitDescribeEnvelope>,
    pub metrics: Vec<String>,
}

/// The latest payload an ingestor's codec or connector refused to decode on the node that executes
/// the ingestor, as that node reports it. Its code and operation are the same for every decode
/// rejection, so they do not cross.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct DecodeRejectionEnvelope {
    /// The rejection's UUID reference, as its 128 bits.
    pub reference: u128,
    pub refused_by: DecodeRefuserEnvelope,
    pub position: Option<TransportPositionEnvelope>,
    /// The field paths the codec named at fault, sorted.
    pub fields: Vec<String>,
    /// The refusal's rendered diagnostic, which names no payload value.
    pub message: String,
    pub occurred_at: Timestamp,
}

/// What refused to decode a payload.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum DecodeRefuserEnvelope {
    /// The ingestor's codec.
    Codec(CodecName),
    /// The ingestor's connector, which could not decode one message of its source's answer.
    Connector(ConnectorKind),
}

/// Where on its transport a refused payload was read.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum TransportPositionEnvelope {
    Kafka {
        topic: String,
        partition: i32,
        offset: i64,
    },
    Syslog {
        peer: SocketAddr,
    },
}

/// What one ingestor unit's `RATE LIMIT` allowance paused and rejected on the node that executes
/// the unit.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct IngestorRateLimitDescribeEnvelope {
    /// How many times the unit paused its source.
    pub paused_total: u64,
    /// Messages returned unconsumed to their transport or answered not taken by a `PAUSE` clause.
    pub returned_total: u64,
    /// Payloads consumed because a `SKIP` allowance had no room at arrival.
    pub throttled_total: u64,
    /// How long it paused its source, in milliseconds of the physical clock.
    pub pause_millis_total: u64,
    /// Payloads consumed because they cost more than a clause's burst.
    pub rejected_total: u64,
    /// Payloads consumed because a clause's measure failed on them.
    pub program_rejections_total: u64,
}

/// The producers attached to a client ingestor on the node that executes it.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct ClientProducersDescribeEnvelope {
    pub producers: u64,
    pub forwarded_producers: u64,
    pub outstanding_batches: u64,
    pub outstanding_bytes: u64,
    /// Batches holding a slot of the ingestor's acknowledgement window.
    pub admitted_batches: u64,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct DataflowNodeStatusEnvelope {
    pub status: String,
    pub detail: Option<String>,
    pub transient_error: Option<String>,
    /// Whether the failure is a destination refusing writes as it is configured, which the node
    /// retries until an operator repairs it, rather than a transient error.
    pub misconfigured: bool,
    pub reconnect_backoff: Option<String>,
    pub reconnect_wait_millis: Option<u64>,
    /// How long until the emitter gives up the oldest unit it retries, absent while no unit's
    /// `GIVE UP AFTER` clock runs.
    pub give_up_wait_millis: Option<u64>,
    /// The outside system's back-off hint the node honours for the failure: the field it was
    /// stated in and the wait it asked for.
    pub server_backoff: Option<String>,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct DataflowNodeStatusRequest {
    pub domain: DomainName,
    pub kind: ModelKind,
    pub name: ModelName,
    /// The execution unit asked about: the node's `Single` unit, or one instance of an emitter
    /// with several, which its owner reports as unavailable while that instance has no task.
    pub unit: Unit,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct DataflowNodeStatusResponse {
    pub result: Result<DataflowNodeStatusEnvelope, RemoteOperationFailure>,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct DomainDrainStatusEnvelope {
    pub active_ingestors: u64,
    pub active_generators: u64,
    pub outstanding_acks: u64,
    pub buffered_emitter_messages: u64,
    pub emitter_publishing: Vec<EmitterPublishingDrainStatusEnvelope>,
    /// What the node also reads while the domain's processor units rest, in answer to
    /// [`PausedDrainStep::Rest`] alone.
    pub rest: Option<DomainRestEnvelope>,
}

/// What a node reads of a paused domain only while the domain's processor units rest.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct DomainRestEnvelope {
    /// What the units that start results as time passes, windows and WASM guests, have in hand on
    /// the node: turns under way, what they collected or buffered, and flushes they owe. A message
    /// that such a unit parked on `REQUIRED WAIT` is not part of it.
    pub unit_work: u64,
    /// Whether a record waits on the node for what only another record brings, while its source waits
    /// for the answer: on `REQUIRED WAIT` for a state, in a correlator for its partner, or in a WASM
    /// guest that has not decided it.
    pub waiting_record: bool,
    /// Every row that the domain's graph on the node ever started itself, as a window starts its
    /// results. It only tells whether two readings are the same: if they differ here, such a row
    /// started between them.
    pub new_rows: u64,
}

impl DomainDrainStatusEnvelope {
    /// Whether the paused domain's work in flight on the node is gone.
    pub fn is_drained(&self) -> bool {
        self.active_ingestors == 0
            && self.active_generators == 0
            && self.outstanding_acks == 0
            && self.buffered_emitter_messages == 0
    }

    /// Whether the paused domain's work in flight on the node is gone while the domain's units rest,
    /// and none of those that start results as time passes has anything in hand to make one from.
    pub fn is_still(&self) -> bool {
        let Some(rest) = &self.rest else {
            return false;
        };
        self.is_drained() && rest.unit_work == 0
    }

    /// Whether the node, whose units rest, holds a record that waits for another one while its
    /// outcome is open. A wait on `REQUIRED WAIT` can outlast the outcome, so one without any
    /// outstanding acknowledgement holds nothing up.
    pub fn holds_waiting_record(&self) -> bool {
        let Some(rest) = &self.rest else {
            return false;
        };
        rest.waiting_record && self.outstanding_acks != 0
    }
}

#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub enum EmitterPublishingDrainStateEnvelope {
    AwaitingConfirmation,
    RetryingInfrastructure,
    RetryingCommit,
}

impl EmitterPublishingDrainStateEnvelope {
    pub fn as_str(self) -> &'static str {
        self.into()
    }
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct EmitterPublishingDrainStatusEnvelope {
    pub emitter: EmitterName,
    /// The unit of the emitter that publishes: its single unit, or one of its instances.
    pub unit: Unit,
    pub state: EmitterPublishingDrainStateEnvelope,
    pub pending_messages: u64,
    pub retry_backoff_millis: Option<u64>,
    pub retry_wait_millis: Option<u64>,
}

#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum EntityGatePurpose {
    ModelAlteration,
    /// A change of a parametrizer's partition count. It gates and holds its entities as a model
    /// alteration does, while every processor unit hands its branches to its next supervisor in
    /// place, so the shares and messages a unit keeps parked travel with them, as in an ownership
    /// handoff.
    PartitionChange,
    OwnershipHandoff,
    /// An `ALTER` that changes an ingestor's `INSTANCES` layout. It freezes and transfers unit
    /// ownership state like [`Self::OwnershipHandoff`], while surviving ingestor instances keep
    /// honoring their declared `ON QUIESCE` mode (`BUFFER`, `DROP`, `SUSPEND`).
    IngestorLayoutChange,
    /// Disables quiesce buffering on ingestor instances about to be removed or moved off their
    /// node by an `ALTER` that changes `INSTANCES`, before surviving instances pause, so departing
    /// instances unsubscribe and drain into the still-running graph.
    DepartingIngestorUnits,
    WasmStateReset(WasmStateResetScope),
}

impl EntityGatePurpose {
    pub const fn operation_name(self) -> &'static str {
        match self {
            Self::ModelAlteration => "model alteration",
            Self::PartitionChange => "partition count change",
            Self::OwnershipHandoff => "ownership handoff",
            Self::IngestorLayoutChange => "ingestor layout change",
            Self::DepartingIngestorUnits => "departing ingestor drain",
            Self::WasmStateReset(_) => "WASM state reset",
        }
    }

    /// Whether this gate freezes drained units for ownership-handoff state capture and transfer.
    pub const fn is_ownership_handoff(self) -> bool {
        matches!(self, Self::OwnershipHandoff | Self::IngestorLayoutChange)
    }

    /// Whether the units this gate holds keep what they park, a share a window retains or a
    /// message waiting on materialized state, so a drain does not wait for it.
    pub const fn keeps_parked_work(self) -> bool {
        matches!(
            self,
            Self::OwnershipHandoff | Self::IngestorLayoutChange | Self::PartitionChange
        )
    }
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct EntityGateRequest {
    pub operation: GateOperation,
    pub domain: DomainName,
    pub relays: Vec<RelayName>,
    pub targets: nervix_models::EntityGateTargets,
    pub purpose: EntityGatePurpose,
    pub deadline_millis: u64,
    pub reason: String,
    /// When present, the participant must have admitted and prepared at least this runtime
    /// revision before closing relays for the statement. This prevents a returning server that has
    /// not yet applied a preceding change from closing relays in front of an ingestor that change
    /// already dropped.
    pub required_revision: Option<u64>,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct EntityGateResponse {
    pub result: Result<(), RemoteOperationFailure>,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct EntityDrainStatusEnvelope {
    pub buffered_relay_batches: u64,
    pub node_work_items: u64,
    pub outstanding_acks: u64,
    pub emitter_publishing: Vec<EmitterPublishingDrainStatusEnvelope>,
}

impl EntityDrainStatusEnvelope {
    pub fn is_drained(&self) -> bool {
        self.buffered_relay_batches == 0 && self.node_work_items == 0 && self.outstanding_acks == 0
    }
}

/// One step of the drain of an entity gate's hold, which the coordinator asks every participant.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub enum EntityDrainStep {
    /// The relays the hold closed handed on every batch they had accepted. What the units that read
    /// them hold does not count.
    EmptyRelays,
    /// The node's share of the hold handed on everything it held. The acknowledgements its ingestors
    /// still wait for do not count, since other nodes settle them. Nothing freezes: until every
    /// participant answered this step, another one can still hand a batch on to the share.
    HandOn,
    /// The share holds nothing and no acknowledgement of its ingestors is outstanding. The units a
    /// planned move takes from the node freeze with that reading, and no deadline ends the hold from
    /// then on.
    Settle,
}

/// Asks a participant of an entity gate's hold to drain its share of it, up to one step.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct EntityDrainRequest {
    /// This question's own identity.
    pub coordination: CoordinationIdentity,
    /// What the hold the question asks about is kept for: an operation of the same coordinator, or
    /// a step of a recorded move, which only that step's leader asks about.
    pub operation: GateOperation,
    pub domain: DomainName,
    pub step: EntityDrainStep,
}

/// What the processor units of a paused domain do with the results that fall due in them while the
/// domain drains. A window and a WASM guest start results as time passes, and a paused domain's
/// clock runs on.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub enum PausedDrainStep {
    /// They send them, because a record in motion can wait for a state that only such a result
    /// brings.
    Release,
    /// They leave them for the unit that goes on from their state once the domain runs on, so that
    /// everything in motion comes to an end.
    Rest,
}

/// Asks a node to drain its part of a paused domain under a state that includes the pause, and to
/// announce each new reading of it until the coordinator withdraws the question.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct PausedDomainDrainRequest {
    pub coordination: CoordinationIdentity,
    pub domain: DomainName,
    /// The runtime revision whose application paused the domain on the asking node. The node
    /// announces a reading only once it applied this revision itself.
    pub revision: u64,
    pub step: PausedDrainStep,
    /// The processors whose state no unit goes on from after the change that paused the domain, each
    /// named once. A reorderer among them releases the rows it holds, in the order of the key that
    /// admitted them, before the node's part drains, and every row that reaches it during the pause at
    /// once. A window or a WASM processor among them sends what falls due in it at either step.
    pub ending_processors: Vec<NodeRef>,
}

/// Asks a node to deliver the rows the named graph nodes hold on it, and those that reach them
/// later, until the coordinator withdraws the question. The coordinator's hold waits until an
/// ingestor's records are finished, and these graph nodes can hold them. The node announces
/// nothing: the coordinator reads what is left from the node that runs the ingestor.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct RecordDeliveryRequest {
    pub coordination: CoordinationIdentity,
    pub domain: DomainName,
    /// The graph nodes that can hold the records, and the relays they read them from.
    pub graph_nodes: Vec<NodeRef>,
}

/// What a coordinator asks a node about a drain. Each question has its own coordination identity,
/// which its readings and its answer carry back. A question either settles, and the node answers
/// it once it reaches the asked state, or stands, and the node announces each new reading until
/// the coordinator withdraws it: only the coordinator sees every node's readings, and a node whose
/// part drained still releases work that reaches it later.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum DrainWatch {
    /// Settles once the node's part of an entity gate's hold reached the asked step of its drain.
    Entity(EntityDrainRequest),
    /// Stands: the node's part of a paused domain.
    PausedDomain(PausedDomainDrainRequest),
    /// One step of a backup cut's drain, which stands or settles as the step says.
    BackupCut(backup::BackupCutDrainRequest),
    /// Settles once the node applied a drop, with what it discarded.
    DropReport(entity_drop::DropReportRequest),
    /// One step of a stopping domain's drain, which stands or settles as the step says.
    StopDrain(domain_stop::StopDrainRequest),
    /// Settles once the node's teardown of a stopped domain ended, with what it cut.
    StopReport(domain_stop::StopReportRequest),
    /// Settles once the node's units of a parametrizer's partition transition hold, claim and park
    /// nothing outside their partition, with their holdings.
    PartitionTransition(partition_transition::PartitionTransitionDrainRequest),
    /// Stands, with no reading: the node keeps delivering the rows of the graph nodes it names.
    RecordDelivery(RecordDeliveryRequest),
    /// Settles once a run of a statement's state change ended on the node, with what it changed.
    StateChange(state_change::StateChangeRunRequest),
    /// Settles once the node carried out one step of the rehearsal of a failed partition topology
    /// publication, while its ingestors kept running.
    PublicationRehearsal(publication_rehearsal::PublicationRehearsalRequest),
    /// Stands: how far the node is with saving a unit it owns and having the unit's replicas copy
    /// it. It settles only when the node can no longer answer for the unit.
    UnitSync(domain_sync::UnitSyncRequest),
    /// Stands: whether the node's copy of a unit has reached what the unit's owner saved.
    UnitCopy(domain_sync::UnitCopyRequest),
}

/// What a drain question names beside its own identity: the operation a hold is kept for, or the
/// run of a statement's state change, both of which the asking coordinator must own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AskedHold<'a> {
    /// The operation an entity gate's hold is kept for.
    Operation(&'a GateOperation),
    /// The run of a statement's state change, under the same coordinator.
    Run(&'a CoordinationIdentity),
}

impl DrainWatch {
    /// What the hold or the run the question asks about is kept for, when it names one beside its
    /// own identity.
    pub fn asked_hold(&self) -> Option<AskedHold<'_>> {
        match self {
            Self::Entity(request) => Some(AskedHold::Operation(&request.operation)),
            Self::StateChange(request) => Some(AskedHold::Run(&request.run)),
            Self::PausedDomain(_)
            | Self::BackupCut(_)
            | Self::DropReport(_)
            | Self::StopDrain(_)
            | Self::StopReport(_)
            | Self::PartitionTransition(_)
            | Self::RecordDelivery(_)
            | Self::PublicationRehearsal(_)
            | Self::UnitSync(_)
            | Self::UnitCopy(_) => None,
        }
    }

    pub fn coordination(&self) -> &CoordinationIdentity {
        match self {
            Self::Entity(request) => &request.coordination,
            Self::PausedDomain(request) => &request.coordination,
            Self::BackupCut(request) => &request.coordination,
            Self::DropReport(request) => &request.coordination,
            Self::StopDrain(request) => &request.coordination,
            Self::StopReport(request) => &request.coordination,
            Self::PartitionTransition(request) => &request.coordination,
            Self::RecordDelivery(request) => &request.coordination,
            Self::StateChange(request) => &request.coordination,
            Self::PublicationRehearsal(request) => &request.coordination,
            Self::UnitSync(request) => &request.coordination,
            Self::UnitCopy(request) => &request.coordination,
        }
    }

    pub fn domain(&self) -> &DomainName {
        match self {
            Self::Entity(request) => &request.domain,
            Self::PausedDomain(request) => &request.domain,
            Self::BackupCut(request) => &request.domain,
            Self::DropReport(request) => &request.domain,
            Self::StopDrain(request) => &request.domain,
            Self::StopReport(request) => &request.domain,
            Self::PartitionTransition(request) => &request.domain,
            Self::RecordDelivery(request) => &request.domain,
            Self::StateChange(request) => &request.domain,
            Self::PublicationRehearsal(request) => &request.domain,
            Self::UnitSync(request) => &request.domain,
            Self::UnitCopy(request) => &request.domain,
        }
    }
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum DrainQuestion {
    Watch(DrainWatch),
    Cancel(CoordinationIdentity),
}

/// What a node reports about one question, as a reading or as its answer. The kind follows the
/// question's.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum DrainStatus {
    Entity(EntityDrainStatusEnvelope),
    PausedDomain(DomainDrainStatusEnvelope),
    BackupCut(backup::BackupDrainStatus),
    DropReport(entity_drop::DropReportAnswer),
    StopDrain(domain_stop::StopDrainStatus),
    StopReport(domain_stop::StopReportAnswer),
    PartitionTransition(partition_transition::PartitionTransitionDrainStatus),
    StateChange(state_change::StateChangeRunAnswer),
    /// The node carried out the step it was asked for.
    PublicationRehearsal,
    UnitSync(domain_sync::UnitSyncStatus),
    UnitCopy(domain_sync::UnitCopyStatus),
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub enum DrainUpdate {
    /// A reading the node announces while it holds the question: what it still holds while it has
    /// not reached the state a settling question asks, or each new reading of a standing one. A
    /// later update for the same question replaces it.
    Pending(DrainStatus),
    /// The node reached the state a settling question asks, or refused the question. Nothing
    /// follows it.
    Answered(Result<DrainStatus, RemoteOperationFailure>),
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct DrainProgress {
    pub coordination: CoordinationIdentity,
    pub update: DrainUpdate,
}

/// Carries every drain a coordinator asks one peer about in a single flow-controlled exchange.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct DrainExchange;

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct EntityGateReleaseRequest {
    pub operation: GateOperation,
    pub domain: DomainName,
    /// The revision by which what became of the hold's planned move is settled. The hold lasts
    /// until this node has applied it and runs the held units where the committed schedule places
    /// them. Absent for a hold nothing was proposed under, which ends at once.
    pub settled_at: Option<u64>,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct EntityGateReleaseResponse {
    pub result: Result<(), RemoteOperationFailure>,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct DescribeMetricsRequest {
    pub domain: DomainName,
    pub kind: ModelKind,
    pub name: ModelName,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct DescribeMetricsResponse {
    pub result: Result<Vec<String>, RemoteOperationFailure>,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct DescribeIngestorRequest {
    pub domain: DomainName,
    pub name: IngestorName,
    pub unit: Unit,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct DescribeRelayRequest {
    pub domain: DomainName,
    pub relay: RelayName,
    pub bindings: Vec<SubscriptionBinding>,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct DescribeRelayResponse {
    pub result: Result<bool, RemoteOperationFailure>,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct LookupDescribeEnvelope {
    pub resource: ResourceName,
    pub resource_version: u64,
    pub path: String,
    pub decode_using_codec: CodecName,
    pub key_field: FieldName,
    pub entry_count: u64,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct DescribeLookupRequest {
    pub domain: DomainName,
    pub name: LookupName,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct DescribeLookupResponse {
    pub result: Result<LookupDescribeEnvelope, RemoteOperationFailure>,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub struct LookupRequest {
    pub domain: DomainName,
    pub name: LookupName,
    pub key: String,
}

#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub struct LookupResponse {
    pub result: Result<Option<Vec<u8>>, RemoteOperationFailure>,
}

impl InterconnectRequest for DataflowNodeStatusRequest {
    type Response = DataflowNodeStatusResponse;

    const NAME: &'static str = "dataflow_node_status";
    const CLASS: PoolClass = PoolClass::Management;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Liveness;
}

impl InterconnectRequest for EntityGateRequest {
    type Response = EntityGateResponse;

    const NAME: &'static str = "entity_gate";
    const CLASS: PoolClass = PoolClass::Management;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Admission;

    fn coordination_identity(&self) -> Option<&CoordinationIdentity> {
        self.operation.coordination()
    }

    fn move_step(&self) -> Option<&MoveStep> {
        self.operation.move_step()
    }
}

impl InterconnectDuplexRequest for DrainExchange {
    type Item = DrainQuestion;
    type Response = DrainProgress;

    const NAME: &'static str = "drain";
    const CLASS: PoolClass = PoolClass::Management;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Drain;
    const SETUP_DEADLINE: DuplexSetupDeadline = DuplexSetupDeadline::Liveness;
}

impl InterconnectRequest for EntityGateReleaseRequest {
    type Response = EntityGateReleaseResponse;

    const NAME: &'static str = "entity_gate_release";
    const CLASS: PoolClass = PoolClass::Management;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Cancellation;

    fn coordination_identity(&self) -> Option<&CoordinationIdentity> {
        self.operation.coordination()
    }

    fn move_step(&self) -> Option<&MoveStep> {
        self.operation.move_step()
    }
}

impl InterconnectRequest for DescribeMetricsRequest {
    type Response = DescribeMetricsResponse;

    const NAME: &'static str = "describe_metrics";
}

impl InterconnectRequest for DescribeRelayRequest {
    type Response = DescribeRelayResponse;

    const NAME: &'static str = "describe_relay";
}

impl InterconnectRequest for DescribeLookupRequest {
    type Response = DescribeLookupResponse;

    const NAME: &'static str = "describe_lookup";
}

impl InterconnectRequest for LookupRequest {
    type Response = LookupResponse;

    const NAME: &'static str = "lookup";
}

impl InterconnectRequest for SubscriptionInterestVisibilityRequest {
    type Response = SubscriptionInterestVisibilityResponse;

    const NAME: &'static str = "subscription_interest_visibility";
    const CLASS: PoolClass = PoolClass::Management;
    // Gossip convergence can keep this request open, so it must not occupy capacity reserved for
    // short liveness probes.
    const SUBQUOTA: RequestSubquota = RequestSubquota::Shared;
    // This request spans gossip convergence during membership changes; target departure and
    // node shutdown end it.
}

#[derive(Debug)]
pub struct ReceivedEnvelope {
    pub peer_addr: SocketAddr,
    pub peer_node_id: ClusterNodeName,
    pub envelope: Envelope,
    pub relay_admission: Option<RelayAdmission>,
    _decoded: Option<Reservation>,
}

impl ReceivedEnvelope {
    pub(crate) fn new(
        peer_addr: SocketAddr,
        peer_node_id: ClusterNodeName,
        envelope: Envelope,
        decoded: Option<Reservation>,
    ) -> Self {
        Self {
            peer_addr,
            peer_node_id,
            envelope,
            relay_admission: None,
            _decoded: decoded,
        }
    }

    pub(crate) fn new_relay(
        peer_addr: SocketAddr,
        peer_node_id: ClusterNodeName,
        payload: RelayPayload,
        relay_admission: RelayAdmission,
    ) -> Self {
        Self {
            peer_addr,
            peer_node_id,
            envelope: Envelope::RelayPayload(payload),
            relay_admission: Some(relay_admission),
            _decoded: None,
        }
    }
}

#[derive(Clone)]
pub struct Transport {
    pub(crate) inner: connection::TransportState,
}

/// Owns the registrations of a transport running on one simulated host.
#[cfg(feature = "turmoil")]
#[must_use = "hold the binding for the lifetime of the simulated host"]
pub struct SimulatedHostBinding(connection::TransportState);

#[cfg(feature = "turmoil")]
impl Drop for SimulatedHostBinding {
    fn drop(&mut self) {
        self.0.release_host_registrations();
    }
}

#[derive(Debug, Error)]
#[error("this process exhausted its coordination identity sequence")]
pub struct CoordinationIdentityAllocationError;

impl Transport {
    /// Give a simulated host's future ownership of its transport registrations. When Turmoil
    /// drops the host, release callbacks that hold its services and those services' store handles.
    #[cfg(feature = "turmoil")]
    pub fn bind_to_simulated_host(&self) -> SimulatedHostBinding {
        SimulatedHostBinding(self.inner.clone())
    }

    /// Arm one test transport to reset its next nonempty relay body after the receiver grants it.
    #[cfg(feature = "testing")]
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            key = "one test transport and domain",
            bound = "one fault arm per test call, consumed by one matching relay body",
            reason = "the test harness installs one bounded relay body reset"
        )
    )]
    pub fn interrupt_next_relay_body_for_test(&self, domain: DomainName) {
        *self.inner._relay_body_faults.interrupt_domain.lock() = Some(domain);
    }

    /// Number of relay body streams this test transport reset after a grant.
    #[cfg(feature = "testing")]
    pub fn interrupted_relay_bodies_for_test(&self) -> usize {
        self.inner
            ._relay_body_faults
            .interruptions
            .load(nervix_primitives::sync::atomic::Ordering::Acquire)
    }

    /// Arm one test transport to cancel its next relay grant before sending the body.
    #[cfg(feature = "testing")]
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            key = "one test transport and domain",
            bound = "one fault arm per test call, consumed by one matching relay grant",
            reason = "the test harness installs one bounded relay grant cancellation"
        )
    )]
    pub fn cancel_next_relay_body_for_test(&self, domain: DomainName) {
        *self.inner._relay_body_faults.cancel_domain.lock() = Some(domain);
    }

    /// Number of relay grants this test transport cancelled before sending their body.
    #[cfg(feature = "testing")]
    pub fn cancelled_relay_bodies_for_test(&self) -> usize {
        self.inner
            ._relay_body_faults
            .cancellations
            .load(nervix_primitives::sync::atomic::Ordering::Acquire)
    }

    /// Arm one test transport to close the connection the next request `M` to `node` leases,
    /// before the request is sent, as a link that breaks while the request is on its way.
    /// `broken` is cancelled once that connection has closed.
    #[cfg(feature = "testing")]
    pub fn break_link_on_next_request_for_test<M: InterconnectRequest>(
        &self,
        node: ClusterNodeName,
        broken: nervix_primitives::sync::CancellationToken,
    ) {
        self.inner
            .break_link_on_next_request_for_test(node, M::NAME, broken);
    }

    /// Stream slots one connection of `class` carries on this transport.
    pub fn stream_slots_per_connection(&self, class: PoolClass) -> usize {
        self.inner.stream_slots_for_class(class)
    }

    /// Concurrent bulk transfer slots per peer, bounded by the node's transfer memory and HTTP/2.
    pub fn bulk_transfer_stream_capacity(&self) -> usize {
        self.inner.bulk_transfer_streams()
    }

    /// Arm one test transport to close the connection under its acknowledgement stream to `node`
    /// before the next acknowledgement is written to it, as a link that breaks while the
    /// acknowledgement is on its way. `broken` is cancelled once that connection has closed.
    #[cfg(feature = "testing")]
    pub fn break_link_on_next_acknowledgement_for_test(
        &self,
        node: ClusterNodeName,
        broken: nervix_primitives::sync::CancellationToken,
    ) {
        self.inner.break_link_on_next_request_for_test(
            node,
            connection::ACKNOWLEDGEMENT_LINK_BREAK,
            broken,
        );
    }

    /// Listen on `listen_addr` as `identity`. Peers' advertised endpoints are resolved through
    /// `resolver`, which belongs to this node for as long as the transport runs.
    pub async fn bind(
        listen_addr: SocketAddr,
        identity: TransportIdentity,
        tls: TlsConfigBundle,
        options: TransportOptions,
        executor: Executor,
        resolver: PeerResolver,
    ) -> Result<(Self, IncomingEnvelopes), Report<TransportError>> {
        let (inner, incoming) = connection::TransportState::bind(
            listen_addr,
            identity,
            tls,
            options,
            executor,
            resolver,
        )
        .await?;
        Ok((Self { inner }, incoming))
    }

    /// Every target `endpoint` resolves to now through this transport's resolver, within the
    /// connection setup timeout. A successful result holds at least one target.
    pub async fn resolve(
        &self,
        endpoint: &NodeEndpoint,
    ) -> Result<Vec<PeerTarget>, Report<DnsLookupError>> {
        PeerTarget::resolve(
            self.inner.resolver(),
            endpoint,
            self.inner.connection_setup_timeout(),
        )
        .await
    }

    /// Install the committed member-liveness policy on established and future connections, and the
    /// relay channel retention the committed parameters give a delivery that starts now.
    pub fn install_cluster_parameters(&self, values: nervix_models::ClusterParameterValues) {
        self.inner
            .install_liveness(settings::InterconnectLiveness::from_parameters(&values));
        self.inner
            .install_relay_retention(RelayChannelRetention::committed(&values));
    }

    /// What one relay channel watermark a receiver retains is reserved in its total,
    /// besides the text of a rejection reason it keeps. The grant that opens a channel reserves it
    /// with the delivery's own memory, and the receiver holds it for the watermark's retention.
    pub fn relay_channel_watermark_bytes() -> u64 {
        connection::RelayChannelWatermarks::watermark_charge()
    }

    pub fn liveness(&self) -> settings::InterconnectLiveness {
        self.inner.liveness()
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.inner.local_addr()
    }

    pub fn node_id(&self) -> &ClusterNodeName {
        self.inner.node_id()
    }

    /// Everything this node brings to the cluster as its handshakes carry it now: the trust root
    /// is that of the credentials the transport currently holds.
    pub fn local_prerequisites(&self) -> NodePrerequisites {
        self.inner.local_prerequisites()
    }

    /// How far this node has come in joining the cluster through the connections it dials.
    pub fn join_progress(&self) -> watch::Receiver<JoinProgress> {
        self.inner.subscribe_join_progress()
    }

    /// Allocates one operation identity bound to this transport process.
    pub fn next_coordination_identity(
        &self,
    ) -> Result<CoordinationIdentity, Report<CoordinationIdentityAllocationError>> {
        self.inner.next_coordination_identity()
    }

    /// Send one operation. Its semantic type selects the pool; callers cannot select a class.
    pub async fn send(
        &self,
        peer_node_id: &ClusterNodeName,
        envelope: Envelope,
    ) -> Result<(), Report<TransportError>> {
        self.inner.send(peer_node_id, envelope).await
    }

    /// Hands `acknowledgement` to the stream that returns this node's acknowledgements to
    /// `peer_node_id`, without waiting until that node has applied it: what is returned tells when
    /// it has. The stream takes one acknowledgement after the other, so this waits while it has no
    /// room for the next one, while the peer cannot be reached included. It arms no timer and
    /// follows no membership, so its caller ends a wait for a peer that left.
    pub async fn hand_over_acknowledgement(
        &self,
        peer_node_id: &ClusterNodeName,
        acknowledgement: RemoteAckResolution,
    ) -> Result<AcknowledgementUnderWay, Report<TransportError>> {
        self.inner
            .hand_over_acknowledgement(peer_node_id, acknowledgement)
            .await
    }

    /// How much of this node's relay memory the batches it sends in parts hold. Whoever sends them
    /// counts it here, and this transport asks other nodes for deliveries that fit beside it.
    pub fn relay_parts_memory(&self) -> &RelayPartsMemory {
        self.inner.relay_parts_memory()
    }

    /// The question `payload` asks its receiver, written into `room`, relay memory its delivery
    /// took for it together with its body and its records. A question longer than this node writes
    /// in one message, or one that needs more than `room` and what the relay class can add at once,
    /// is not kept, and `room` comes back untouched rather than the writing waiting while the
    /// delivery holds memory.
    pub async fn relay_question(
        &self,
        payload: &RelayPayload,
        room: Reservation,
    ) -> Result<RelayQuestionWrite, Report<TransportError>> {
        self.inner.relay_question(payload, room).await
    }

    /// The bytes the question `payload` asks its receiver takes, counted without keeping them, so
    /// that its delivery takes room for it in its one charge before it writes it. The length
    /// depends only on the payload's shape: its position, registrations and body length are
    /// integers of a fixed width.
    pub async fn relay_question_len(
        &self,
        payload: &RelayPayload,
    ) -> Result<u64, Report<TransportError>> {
        self.inner.relay_question_len(payload).await
    }

    /// The question `payload` asks its receiver, written into relay memory of its own, which the
    /// writing waits for as every message does. Only a caller that holds no other relay memory may
    /// wait so; the node's deliveries write their questions with [`Self::relay_question`].
    pub async fn relay_question_charged(
        &self,
        payload: &RelayPayload,
    ) -> Result<RelayQuestion, Report<TransportError>> {
        self.inner.relay_question_charged(payload).await
    }

    /// Send one relay payload, asking its receiver with `question`, the question the payload asks,
    /// and record in `progress` whether the send started an exchange with `peer_node_id`. A sender
    /// that must learn whether a failed or abandoned delivery can have reached its receiver keeps
    /// one `progress` across every send of that delivery and reads it afterwards. The question's
    /// bytes go as they are, so asking again writes nothing and takes no memory.
    pub async fn send_relay(
        &self,
        peer_node_id: &ClusterNodeName,
        payload: RelayPayload,
        question: &RelayQuestion,
        progress: &RelaySendProgress,
    ) -> Result<(), Report<TransportError>> {
        self.inner
            .send_relay(peer_node_id, payload, question, progress)
            .await
    }

    /// Ask `peer_node_id` to cancel `delivery`, whose sender captured `timing`. A cancellation
    /// that fences a position the receiver never granted keeps that delivery's retention there.
    pub async fn cancel_relay(
        &self,
        peer_node_id: &ClusterNodeName,
        delivery: RelayDelivery,
        timing: nervix_models::RemoteAckTiming,
    ) -> Result<RelayAdmissionStatus, Report<TransportError>> {
        self.inner
            .cancel_relay(peer_node_id, delivery, timing)
            .await
    }

    /// Ask `peer_node_id` for the status of `delivery`, whose sender captured `timing`.
    pub async fn relay_admission_status(
        &self,
        peer_node_id: &ClusterNodeName,
        delivery: RelayDelivery,
        timing: nervix_models::RemoteAckTiming,
    ) -> Result<RelayAdmissionStatus, Report<TransportError>> {
        self.inner
            .relay_admission_status(peer_node_id, delivery, timing)
            .await
    }

    /// A guard that, unless disarmed, asks `peer_node_id` to cancel `delivery` once dropped, for
    /// at most the cancellation window of `timing`, the timing the delivery captured.
    pub fn relay_cancellation_guard(
        &self,
        peer_node_id: ClusterNodeName,
        delivery: RelayDelivery,
        timing: nervix_models::RemoteAckTiming,
    ) -> RelayCancellationGuard {
        RelayCancellationGuard::new(self.inner.clone(), peer_node_id, delivery, timing)
    }

    /// Make `endpoints` the complete set of peers this node dials, each at its advertised endpoint,
    /// beside the ones [`Self::keep_outbound_targets`] keeps. Every connection attempt resolves the
    /// endpoint again, so a changed DNS answer reaches the next connection without retiring the
    /// established ones.
    pub fn replace_outbound_targets(&self, endpoints: &BTreeMap<ClusterNodeName, NodeEndpoint>) {
        self.inner.replace_outbound_targets(endpoints);
    }

    /// Make `kept` the nodes this node goes on dialling although membership does not hold them live,
    /// which lets an exchange that requires no live target reach them. Each keeps the target it has,
    /// with its connections, and gets one at its endpoint only when it has none. A replaced live set
    /// and a replaced set of targets retire none of them, and a target published for one takes its
    /// place. Every exchange that requires a live target still ends once membership removes it.
    pub fn keep_outbound_targets(&self, kept: &BTreeMap<ClusterNodeName, NodeEndpoint>) {
        self.inner.keep_outbound_targets(kept);
    }

    /// Authenticate an endpoint whose node identity is not known yet, then add its pool target.
    /// Bootstrap discovery uses the identity in the peer certificate as the result, and judges a
    /// certificate of another cluster by what `expectation` says the endpoint serves.
    pub async fn bootstrap_target(
        &self,
        target: PeerTarget,
        expectation: BootstrapExpectation,
    ) -> Result<ClusterNodeName, Report<TransportError>> {
        self.inner.bootstrap_target(target, expectation).await
    }

    /// Add one discovered peer at its advertised endpoint. Every pool connection still verifies
    /// that its certificate names `node_id` and the endpoint's host before the target becomes
    /// usable. No count limits the peers a transport dials, so registering always succeeds.
    pub fn register_outbound_target(&self, node_id: ClusterNodeName, endpoint: NodeEndpoint) {
        self.inner.register_outbound_target(node_id, endpoint);
    }

    /// Take `target`'s address as the one `node_id` announced for itself in an exchange that
    /// authenticated it.
    ///
    /// While membership holds the node live and dialling its registered endpoint does not lead to
    /// it, its pool dials this address too, and authenticates the node there against the same
    /// endpoint. An address announced for an endpoint the node is not registered at changes
    /// nothing.
    pub fn note_announced_address(&self, node_id: &ClusterNodeName, target: &PeerTarget) {
        self.inner.note_announced_address(node_id, target);
    }

    /// Take `target`'s address as the one gossip lists `run` at. The pool uses it as
    /// [`Self::note_announced_address`] describes, unless it already knows where the node's present
    /// run is reached: an earlier run than the one it knows of changes nothing, and neither does any
    /// run while gossip does not list the address the node announced itself.
    pub fn note_reported_address(&self, run: &ClusterNodeIdentity, target: &PeerTarget) {
        self.inner.note_reported_address(run, target);
    }

    /// Add `node_id`'s pool target at `endpoint` only when the node has no target, and return the
    /// endpoint the node is dialled at afterwards: `endpoint`, or the one it already had. Unlike
    /// [`Self::register_outbound_target`], this never moves a node, so restoring the route to an
    /// address one of its earlier runs advertised cannot take its target from where it runs now.
    pub fn restore_outbound_target(
        &self,
        node_id: ClusterNodeName,
        endpoint: NodeEndpoint,
    ) -> NodeEndpoint {
        self.inner.restore_outbound_target(node_id, endpoint)
    }

    /// Waits until this node's application applied everything its peers were told had arrived
    /// before this call.
    ///
    /// A peer's envelope arrived once it has a place in the application's queue, so for a moment
    /// neither its sender nor this node's application counts what it does. A caller that reads
    /// what this node holds after this wait finds the effect of every such envelope. The wait ends
    /// as well once the application takes no more envelopes, which happens only as the node stops.
    pub async fn wait_until_incoming_applied(&self) {
        self.inner.wait_until_incoming_applied().await;
    }

    /// Reports whether every outbound pool except bulk is ready for node traffic.
    pub fn is_connected_to(&self, node_id: &ClusterNodeName) -> bool {
        self.inner.is_connected_to(node_id)
    }

    /// Register before sending a request. Connection changes during the attempt already count
    /// if the request fails and its caller has to wait for a usable link again.
    pub fn connection_changes(&self) -> impl Future<Output = ()> + '_ {
        self.inner.connection_changes()
    }

    pub async fn active_outbound_connections(&self) -> usize {
        self.inner.active_outbound_connections()
    }

    /// Everything this transport is holding and everything it has counted, in one consistent read.
    ///
    /// The node's metric exposition is the only caller. Levels are derived from the state that
    /// owns them rather than mirrored into a counter, so a series can never disagree with the
    /// pools it describes.
    pub fn snapshot(&self) -> TransportSnapshot {
        self.inner.snapshot()
    }

    pub async fn replace_tls(&self, tls: TlsConfigBundle) -> Result<(), Report<TransportError>> {
        self.inner.replace_tls(tls).await
    }

    /// Stop this transport: no new exchange is admitted, and the ones in flight finish before it
    /// returns. Only `ceiling`, the teardown budget its caller passes, if any, forces the rest
    /// closed: a node passes the task grace period of its terminal teardown.
    pub async fn shutdown(&self, ceiling: Option<ExchangeDeadline>) {
        self.inner.shutdown(ceiling).await;
    }
}

/// The teardown ceiling a test passes to [`Transport::shutdown`]: the streams a test still holds
/// open are closed at most this long after it stops the transport.
#[cfg(test)]
pub(crate) fn test_teardown_ceiling() -> Option<ExchangeDeadline> {
    Some(ExchangeDeadline::OperationCeiling(
        nervix_primitives::time::Instant::now()
            .checked_add(Duration::from_secs(10))
            .expect("a ten-second teardown ceiling fits the monotonic clock"),
    ))
}

impl Envelope {
    pub(crate) fn pool_class(&self) -> PoolClass {
        match self {
            Self::RelayPayload(_) => PoolClass::Relay,
            Self::Ack(_) => PoolClass::Management,
            Self::Control(control) => control.pool_class(),
        }
    }

    /// What the envelope carries, as a log names it: a control envelope by its own kind.
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            Self::Control(control) => control.into(),
            Self::RelayPayload(_) | Self::Ack(_) => self.into(),
        }
    }
}

impl ControlEnvelope {
    pub(crate) fn pool_class(&self) -> PoolClass {
        match self {
            Self::RuntimeErrorEvent(_) => PoolClass::Management,
            Self::StateReplicationAck(_)
            | Self::StateCheckpointAvailable(_)
            | Self::BranchCheckpointsChanged(_)
            | Self::StateReplicaReadiness(_) => PoolClass::Replication,
            Self::Terminate => PoolClass::Commands,
        }
    }
}

#[derive(Debug, Error)]
pub enum TransportError {
    #[error("invalid relay acknowledgement timing policy")]
    RelayAckTiming,
    #[error("invalid transport settings")]
    Settings,
    #[error(
        "peer HTTP/2 SETTINGS advertises {advertised} streams for {class:?}; preserving its \
         traffic reserves requires at least {minimum}"
    )]
    Http2StreamCapacity {
        class: PoolClass,
        advertised: usize,
        minimum: usize,
    },
    #[error(
        "node '{peer}' now runs process {actual}, but this request requires process {expected}"
    )]
    PeerProcessChanged {
        peer: ClusterNodeName,
        expected: u64,
        actual: u64,
    },
    #[error("invalid transport options: {reason}")]
    InvalidOptions { reason: String },
    #[error("io error: {0}")]
    Io(#[from] io::Error),
    #[error("tls error: {0}")]
    Tls(#[from] rustls::Error),
    #[error("HTTP/2 error: {0}")]
    Http2(#[from] h2::Error),
    #[error("invalid DNS or IP server name '{0}'")]
    InvalidServerName(String),
    #[error("wire encode failed: {0}")]
    Encode(String),
    #[error("wire decode failed: {0}")]
    Decode(String),
    #[error("HTTP/2 request construction failed: {0}")]
    Http(String),
    #[error("payload exceeds its {class:?} limit: {size} > {limit}")]
    PayloadTooLarge {
        class: PoolClass,
        size: u64,
        limit: u64,
    },
    #[error("interconnect connection capacity is exhausted")]
    PoolExhausted,
    #[error("peer selected slot {slot} outside its {class:?} connection pool")]
    InvalidConnectionSlot { class: PoolClass, slot: usize },
    #[error("connection setup with {peer} timed out after {timeout:?}")]
    ConnectionSetupTimeout {
        peer: NodeEndpoint,
        timeout: Duration,
    },
    #[error("resolving {endpoint} failed: {failure}")]
    Resolution {
        endpoint: NodeEndpoint,
        failure: DnsLookupFailure,
    },
    #[error("an exchange with node '{peer}' reached its {deadline} deadline")]
    DeadlinePassed {
        peer: ClusterNodeName,
        deadline: ExchangeDeadlineKind,
    },
    #[error("no bulk receive window was reserved for a stream to node '{peer}'")]
    BulkReceiveWindowRefused { peer: ClusterNodeName },
    #[error("transport is shutting down")]
    ShuttingDown,
    /// What this node sent was never taken: `end` ended its delivery first, as the member leaving
    /// ends the delivery of an acknowledgement still owed to it.
    #[error("what was sent to node '{peer}' was not delivered: {end}")]
    Undeliverable {
        peer: ClusterNodeName,
        end: retry::RetryEnd,
    },
    #[error("connection to {0} is closed")]
    Closed(NodeEndpoint),
    /// The report beneath names what ended the stream for every request on it.
    #[error("the stream this request shared with others ended before its answer")]
    JointStreamEnded,
    #[error("peer handshake is invalid: {0}")]
    InvalidHandshake(String),
    /// A refused stream opening: the status the peer answered and its diagnostic text. The text is
    /// display-only; [`Self::refused_until_later`] reads the status.
    #[error("peer returned HTTP status {status}: {message}")]
    RemoteRejected { status: u16, message: String },
    #[error("relay transfer grant was refused: {0}")]
    RelayGrant(String),
    #[error("the receiver refused the relay grant: {0}")]
    RelayGrantRefused(RelayGrantRefusal),
    #[error("the peer's receive bounds require a smaller relay batch: {0:?}")]
    RelayBoundsRefused(nervix_models::PeerReceiveBounds),
    /// This node's grant request for the batch, which describes each of its rows, outgrew what this
    /// node encodes for one relay operation. Nothing was sent.
    #[error("describing the rows of the relay batch takes more than {limit} bytes")]
    RelayRowDescriptions { limit: u64 },
    #[error("relay delivery was cancelled before runtime admission")]
    RelayCancelled,
    /// The peer holds no verdict on the delivery: a newer run of it replaced the one that was
    /// asked, its record of the attempt is gone, or one of the two nodes does not list the other as
    /// a live member yet.
    #[error("the peer cannot tell what became of the relay delivery")]
    RelayIndeterminate,
    #[error("relay delivery was rejected before runtime admission: {0}")]
    RelayRejected(String),
    #[error("relay body transfer ended before runtime admission")]
    RelayBodyInterrupted,
    /// The dialed node answered this node's handshake with a refusal. The mismatch is seen from
    /// this node: its own value is the local one.
    #[error("node '{peer}' refused this node at join: {mismatch}")]
    RefusedByPeer {
        peer: ClusterNodeName,
        mismatch: PrerequisiteMismatch,
    },
    /// This node refused a peer whose prerequisites it cannot run beside.
    #[error("this node refused node '{peer}' at join: {mismatch}")]
    IncompatiblePeer {
        peer: ClusterNodeName,
        mismatch: PrerequisiteMismatch,
    },
    /// The endpoint the stored membership recorded for `member` now serves a node of another
    /// cluster that is not `member`, so it no longer leads to the member; the report beneath names
    /// the node that answered. It refuses no one.
    #[error("the endpoint {endpoint} recorded for node '{member}' leads to another cluster")]
    StaleRoute {
        endpoint: NodeEndpoint,
        member: ClusterNodeName,
    },
}

/// What a node expects to find at an endpoint it bootstraps through, before a certificate names
/// the node that answers there.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BootstrapExpectation {
    /// A bootstrap host an operator named: any member of this cluster may answer there, and one of
    /// another cluster is a cluster-identity refusal.
    AnyMember,
    /// The endpoint the stored membership recorded for this member, which may have moved since.
    /// A node of another cluster that answers there under another name is a stale route.
    RecordedMember(ClusterNodeName),
}

impl BootstrapExpectation {
    /// `error`, the failure of a handshake with `endpoint`, as this expectation reads it: a
    /// cluster-identity refusal from a node other than the recorded member is a stale route.
    pub(crate) fn judge_handshake_failure(
        &self,
        endpoint: NodeEndpoint,
        error: Report<TransportError>,
    ) -> Report<TransportError> {
        let Self::RecordedMember(member) = self else {
            return error;
        };
        let TransportError::IncompatiblePeer {
            peer,
            mismatch: PrerequisiteMismatch::ClusterIdentity { .. },
        } = error.current_context()
        else {
            return error;
        };
        if peer == member {
            return error;
        }
        error.change_context(TransportError::StaleRoute {
            endpoint,
            member: member.clone(),
        })
    }
}

/// How far this node has come in joining the cluster through the connections it dials.
///
/// It leaves `Joining` exactly once: for the first outbound connection this process completes, or
/// for the first one that ends in a prerequisite refusal, whichever comes first. A connection a
/// peer dials never moves it, so a node that has joined never leaves because a newcomer is
/// incompatible with it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JoinProgress {
    Joining,
    Joined { through: ClusterNodeName },
    Refused(JoinRefusal),
}

/// The prerequisite that keeps this node apart from a peer, seen from this node.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("node '{peer}' cannot run beside this node: {mismatch}")]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "a judged incompatibility is the outcome of a join, not a failure of the \
                  transport"
    )
)]
pub struct JoinRefusal {
    pub peer: ClusterNodeName,
    pub mismatch: PrerequisiteMismatch,
}

impl TransportError {
    /// Whether sending again can succeed while the peer stays live: a connection that failed or
    /// closed is set up anew, and a full queue or pool has room again later. This node's own
    /// shutdown, an envelope it cannot encode or that exceeds its class limit, a relay batch with
    /// more rows than it can describe, invalid settings and a refused join fail every later send
    /// the same way.
    pub fn is_transient(&self) -> bool {
        match self {
            Self::Io(_)
            | Self::Tls(_)
            | Self::Http2(_)
            | Self::Decode(_)
            | Self::PoolExhausted
            | Self::ConnectionSetupTimeout { .. }
            | Self::Resolution { .. }
            | Self::DeadlinePassed { .. }
            | Self::BulkReceiveWindowRefused { .. }
            | Self::Closed(_)
            | Self::JointStreamEnded
            | Self::RemoteRejected { .. }
            | Self::RelayGrant(_)
            | Self::RelayGrantRefused(_)
            | Self::RelayBoundsRefused(_)
            | Self::RelayCancelled
            | Self::RelayIndeterminate
            | Self::RelayRejected(_)
            | Self::RelayBodyInterrupted
            | Self::PeerProcessChanged { .. }
            | Self::StaleRoute { .. } => true,
            Self::RelayAckTiming
            | Self::Settings
            | Self::InvalidOptions { .. }
            | Self::InvalidServerName(_)
            | Self::Encode(_)
            | Self::Http(_)
            | Self::PayloadTooLarge { .. }
            | Self::RelayRowDescriptions { .. }
            | Self::Http2StreamCapacity { .. }
            | Self::InvalidConnectionSlot { .. }
            | Self::InvalidHandshake(_)
            | Self::ShuttingDown
            | Self::Undeliverable { .. }
            | Self::RefusedByPeer { .. }
            | Self::IncompatiblePeer { .. } => false,
        }
    }

    /// Whether this is a stream opening the peer refused in a way a later send of the same opening
    /// may avoid: it has not registered the stream's handler yet, its memory budget or execution
    /// pool closed as it stops, or its connection carries as many streams as it has places for. The
    /// first two, and no other refusal it answers, answer 503 Service Unavailable, as
    /// [`RemoteRequestFailure`] declares. A full connection resets the stream with `REFUSED_STREAM`
    /// before it takes anything of the opening.
    pub fn refused_until_later(&self) -> bool {
        match self {
            Self::RemoteRejected { status, .. } => {
                *status == http::StatusCode::SERVICE_UNAVAILABLE.as_u16()
            }
            Self::Http2(error) => error.reason() == Some(h2::Reason::REFUSED_STREAM),
            _ => false,
        }
    }

    /// Whether the connection under an exchange ended: its socket failed, one of its ends closed
    /// it, or it had closed before the exchange began. It leaves open how much of the exchange the
    /// peer took. Every other failure is of the exchange itself, as a reset of its stream is, and
    /// says nothing about the connection.
    pub(crate) fn is_connection_loss(&self) -> bool {
        match self {
            Self::Io(_) | Self::Closed(_) => true,
            Self::Http2(error) => error.is_io() || error.is_go_away(),
            _ => false,
        }
    }

    /// Whether the peer reset the stream this failed on. A peer does so to a stream of its own once
    /// nobody there waits for what the stream still owes it.
    pub(crate) fn is_peer_reset(&self) -> bool {
        match self {
            Self::Http2(error) => error.is_reset() && error.is_remote(),
            _ => false,
        }
    }

    /// Preserve a typed cause while retaining the transport's existing failure wording.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies a synchronous typed error classifier; no internal \
                      runtime ownership is inferred"
        )
    )]
    pub(crate) fn with_cause<C: error_stack::Context>(
        cause: Report<C>,
        classify: impl FnOnce(String) -> Self,
    ) -> Report<Self> {
        let message = cause.to_string();
        cause.change_context(classify(message))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub enum TlsPemFileKind {
    #[strum(serialize = "cluster CA certificate")]
    CaCertificate,
    #[strum(serialize = "node certificate")]
    NodeCertificate,
    #[strum(serialize = "node private key")]
    NodePrivateKey,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum TlsPemFailureKind {
    #[error("no PEM items found")]
    NoItemsFound,
    #[error("missing section end marker")]
    MissingSectionEnd,
    #[error("invalid section start")]
    IllegalSectionStart,
    #[error("invalid base64")]
    Base64Decode,
    #[error("I/O error: {0:?}")]
    Io(io::ErrorKind),
    #[error("section exceeds size limit")]
    SectionTooLarge,
    #[error("unclassified PEM failure")]
    Unclassified,
}

/// The side of a TLS session a node certificate serves. Every interconnect connection
/// authenticates both of its ends, so a node certificate must serve both.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub enum TlsRole {
    #[strum(serialize = "client")]
    Client,
    #[strum(serialize = "server")]
    Server,
}

/// Why a node certificate's path to its trust anchors does not verify, by category and never with
/// the certificates' contents.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum CertificatePathFailure {
    #[error(
        "no trust anchor in the cluster CA certificate file issued it or an intermediate that \
         follows it in the node certificate file"
    )]
    UnknownIssuer,
    #[error("a certificate on its path has expired")]
    Expired,
    #[error("a certificate on its path is not valid yet")]
    NotValidYet,
    #[error("its extended key usage does not permit this role")]
    InvalidPurpose,
    #[error(
        "a signature on its path does not verify, as when the cluster CA certificate file holds \
         another key under its issuer's name"
    )]
    BadSignature,
    #[error(
        "a certificate on its path uses a signature algorithm the interconnect does not permit"
    )]
    UnsupportedSignatureAlgorithm,
    #[error("a certificate on its path is malformed or breaks its constraints")]
    Invalid,
}

#[derive(Debug, Error)]
pub enum TlsConfigError {
    #[error("interconnect TLS algorithm policy is invalid")]
    AlgorithmPolicy,
    #[error("every certificate in {file} must use ML-DSA-65 for its key and signature")]
    FipsCertificateAlgorithm { file: TlsPemFileKind },
    #[error(
        "the node certificate cannot authenticate this node as a TLS {role} to peers that trust \
         the cluster CA certificate file: {failure}"
    )]
    LocalCertificatePath {
        role: TlsRole,
        failure: CertificatePathFailure,
    },
    #[error("io error: {0}")]
    Io(#[from] io::Error),
    #[error("tls error: {0}")]
    Tls(#[from] rustls::Error),
    #[error("missing certificate in {file}")]
    MissingCertificate { file: TlsPemFileKind },
    #[error("missing private key in {file}")]
    MissingPrivateKey { file: TlsPemFileKind },
    #[error("invalid {file} PEM: {kind}")]
    MalformedPem {
        file: TlsPemFileKind,
        kind: TlsPemFailureKind,
    },
    #[error("certificate is invalid: {0}")]
    InvalidCertificate(String),
    #[error("certificate has no subjectAltName extension")]
    MissingSubjectAlternativeName,
    #[error("certificate has no nervix cluster/node URI SAN")]
    MissingIdentityUri,
    #[error("certificate has more than one nervix cluster/node URI SAN")]
    MultipleIdentityUris,
    #[error("certificate has an invalid identity URI '{uri}': {reason}")]
    InvalidIdentityUri { uri: String, reason: String },
    #[error("certificate cluster identity is '{actual}', expected '{expected}'")]
    ClusterIdentityMismatch { expected: String, actual: String },
    #[error("certificate node identity is '{actual}', expected '{expected}'")]
    NodeIdentityMismatch {
        expected: ClusterNodeName,
        actual: ClusterNodeName,
    },
    #[error("certificate does not identify advertised endpoint '{endpoint}'")]
    EndpointIdentityMismatch { endpoint: String },
    #[error("certificate contains an invalid IP subject alternative name")]
    InvalidEndpointSan,
    #[error("certificate has expired")]
    Expired,
    #[error("certificate is not valid yet")]
    NotYetValid,
    #[error("the certificate clock has no current time")]
    ClockUnavailable,
    #[error("the certificate clock reads outside the representable certificate time range")]
    ClockOutOfRange,
}

#[cfg(test)]
mod answer_admission_tests;
#[cfg(test)]
mod tests;

#[cfg(all(test, not(any(feature = "shuttle", feature = "turmoil"))))]
mod dataflow_node_status_properties;
#[cfg(all(test, not(any(feature = "shuttle", feature = "turmoil"))))]
mod runtime_error_event_properties;

mod state_inspection;
pub use state_inspection::{
    CountMaterializedState, CountProcessorState, MaterializedKeyCatalogResponse,
    MaterializedPartitionFilter, ReadMaterializedKeyCatalog, StateCountBasis, StateCountsResponse,
};

mod state_table_read;
pub use state_table_read::{
    ReadStateTablePage, StatePageBody, StateTableCopies, StateTableDescriptorRoom,
    StateTablePageDescriptor, StateTablePageRefusal, StateTablePageReply, StateTableRunTransfer,
};

mod wasm_state_inspection;
pub use wasm_state_inspection::{DescribeWasmProcessorUnits, WasmProcessorDescriptionFrame};
