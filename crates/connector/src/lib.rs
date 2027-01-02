//! The contract between the Nervix host and the connector crates it drives.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The ingestor and emitter contracts, including the rule a row, row request or row write
//!   emitter divides mapped rows into requests by, the host handles a connector may call, the
//!   registration a host service hands a connector for the next announcement of a fact the host
//!   keeps, and the value types that cross the boundary: a client's resolved configuration entries
//!   and the resource mounts they read files from, the deadline keys read from them with the one
//!   meaning every connector gives them, the TLS material and HTTP client settings built from those
//!   entries, service URL parsing, the parsed retry policy, the back-off hint an outside system
//!   states with a transient answer and the one reading of an HTTP `Retry-After` field, physical
//!   deadlines and the actual-UTC read an ingestor stamps arrival with, the transport-header and
//!   declared-metadata traits an ingestor message implements, the ingest metadata row with its
//!   retained copy and transport position, and the confirmation window a brokered emitter awaits
//!   its broker's answers through.
//! - **Depends on.** The vocabulary, Arrow, `error-stack` and Tokio, the node's bounded executor a
//!   emitter host hands a connector, and the TLS, HTTP client, URL and template libraries a client
//!   configuration is built with.
//! - **Must not know.** Relays, branches, schedules, Models, the registry or the runtime. A
//!   connector receives a typed plan and one host handle, and reaches nothing past them. Its
//!   plan carries configuration only: the node's resolver, executor, outward TLS policy, pooled
//!   clients and recorders reach it through the handle, as the services it declares. It never
//!   resolves a resource mount: the host resolves one and hands in the resolved paths.
//!
//! Every external integration belongs in its own crate under `crates/connectors/`, which implements
//! the ingestor contract, the emitter contract, or both. A connector crate is an engine: the host drives
//! it, and it decides nothing about the graph. It names this crate, the vocabulary, Arrow,
//! `error-stack`, Tokio and its own driver, and never the server or another connector crate. The
//! host keeps task lifecycle, branch routing, acknowledgement tracking, quiesce, retry and flush
//! cadence, buffering, metrics and events.
//!
//! The server is the composition root and the only crate that names every connector. It implements
//! the host handles and converts Models into the typed plan each connector receives, so no
//! connector reads a Model. Capabilities the registry validates live in the vocabulary, where
//! validation reads them without naming a connector crate.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "the host supplies a validated connector plan")
)]

mod backoff_hint;
mod bounded_body;
mod buffer_owners;
mod client_config;
mod client_deadline;
mod client_places;
mod client_stop;
mod confirmation_window;
mod connector_events;
mod domain_offsets;
mod host_service;
mod http_client;
mod ingest_metadata;
// Reached through its own path rather than re-exported here, so the owner the clock-boundary check
// declares stays the only file in this crate that names the capability constructor and UTC read.
mod emitter;
mod emitter_observation;
mod external_entity;
mod host_announcement;
mod ingestor;
mod partition_inspector;
pub mod physical_time;
mod pool_minimum;
mod pooled_client;
mod row_requests;
mod row_writes;
mod service_url;
mod session_retirement;
mod sql_decimal;
mod tls;
mod websocket_signaling;

pub use backoff_hint::{BackoffHint, BackoffHintSource};
pub use bounded_body::{BodyChunk, BoundedBody, ReadBody};
pub use buffer_owners::{BufferOwnerLease, BufferOwnerTally};
pub use client_config::{
    ClientConfigError, ClientConfigReaderExt, ClientConfigResult, ClientResourceMounts,
    ClientTlsPaths, OfflineClientConfigError, ParsedRetryPolicy, ResolvedClientConfig, TlsFile,
    UnreadHostTrust, client_tls_paths, next_retry_delay, read_tls_file,
    render_client_config_template,
};
pub use client_deadline::{ConfiguredDeadline, DeadlineElapsed};
pub use client_places::{
    ClientCapacityWait, ClientPlaces, ClientPlacesUsed, measure_client_capacity_wait,
};
pub use client_stop::{ClientReceiveLimitExceeded, ClientReceiveStop};
pub use confirmation_window::{
    BrokerAnswer, BrokerVerdict, ConfirmationGroup, ConfirmationGroupEnd, ConfirmationReply,
    ConfirmationWindow, ConfirmationWindowError, EmitterConfirmation,
    EmitterConfirmationSettlement,
};
pub use connector_events::{
    ConnectorEventCounter, ConnectorEventProvider, UndeclaredConnectorEvent,
};
pub use domain_offsets::{
    DomainOffsetError, DomainOffsetInitialization, DomainOffsetPosition, DomainOffsetResult,
    DomainOffsetServices, DomainOffsetStart, DomainOffsets,
};
pub use emitter::{
    AckConfirmation, BrokerPublishingMode, EmitterBatchFailureHandler, EmitterBoundedExecution,
    EmitterCommitReport, EmitterConnector, EmitterEventReporter, EmitterFinish, EmitterFinishError,
    EmitterFinishResult, EmitterHost, EmitterHostServices, EmitterHttpRequest, EmitterLifecycle,
    EmitterLifecycleError, EmitterLifecycleResult, EmitterLifecycleStep, EmitterNameResolution,
    EmitterOpenError, EmitterOutwardTls, EmitterReadiness, EmitterRecord,
    EmitterRecordAcknowledgementServices, EmitterRecordAcknowledgements, EmitterRecordId,
    EmitterRecordPosition, EmitterResume, EmitterRowRequest, EmitterStagedCommit,
    EmitterStagingDirectory, EmitterStartResult, EmitterTaskEnd, EmitterTransientErrorStatus,
    EmitterWriteError, EmitterWriteResult, HttpRequestEmitter, MappedEmitterCarrier,
    MappedEmitterMember, MappedEmitterRows, PerRecordOutcome, PerRecordOutcomeParts,
    PreparedRowRequest, PropertyValue, RecordDestination, RecordEmitter, RecordEnvelope, RecordKey,
    RecordProperty, RejectedEmitterMember, RowEmitter, RowRequestDivision, RowRequestEmitter,
    RowRequestOutcome, RowRequestOutcomeParts, RowRequestPart, RowRequestPreparation,
    RowRequestWriteEnd, TypedRecordHeader, UnavailableRowRequest,
};
pub use emitter_observation::{
    EmitterPayloadMeasurement, EmitterPayloadObserver, EmitterSignInObserver, SignInAttempt,
};
pub use external_entity::{
    EntityVerification, EntityVerificationError, EntityVerificationResult, MissingExternalEntity,
};
pub use host_announcement::HostAnnouncement;
pub use host_service::HostServiceError;
pub use http_client::{DeclaredProxy, Http2Windows, HttpClientConfig, HttpClientConfigError};
pub use ingest_metadata::{
    ArrivingIngestMetadata, IngestMessageHeaders, IngestMessageMetadata, IngestMetadataFailure,
    IngestMetadataRow, IngestMetadataValues, IngestRowHeaders, IngestTransportPosition,
    NoIngestHeaders, NoIngestMetadata, RetainedIngestHeaders, RetainedIngestMetadata,
    RetainedIngestMetadataValue,
};
pub use ingestor::{
    ArrivingPollMessage, BrokerIngestorConnector, IndividualIntakeOutcome, IngestorAckPolicy,
    IngestorAcknowledgementOutcome, IngestorAcknowledgementSupport, IngestorBatch,
    IngestorBatchAcknowledgement, IngestorBatchAcknowledgementServices, IngestorBatchRequest,
    IngestorCapabilities, IngestorConnector, IngestorError, IngestorHost, IngestorHostServices,
    IngestorIntakeError, IngestorIntakeMessage, IngestorIntakeResult, IngestorLoopHost,
    IngestorLoopServices, IngestorMessage, IngestorPlan, IngestorPoll, IngestorPollAnswer,
    IngestorPollBody, IngestorPollMessage, IngestorRateLimitSplit, IngestorReadCancellation,
    IngestorReadHold, IngestorReadOutcome, IngestorResult, IngestorResume, IngestorResumeOutcome,
    IngestorSettlement, IngestorSettlementOperation, IngestorSettlementOutcome,
    IngestorSuspendCause, IngestorSuspendDrain, IngestorTransportReports, PacedIngestorConnector,
    RefusedPollAnswer, SplitAcknowledgedIntake, SplitIndividualIntake,
};
pub use nervix_connector_declarations::{
    ClientConfigKey, ClientConfigReader, ClientConfigSchema, ConnectorDeclarations,
    ConnectorDefinedNames, InvalidDeclaredBool, MissingDeclaredKey, MissingSecretKey,
};
pub use nervix_execution::{HeldBytes, HeldLine};
pub use nervix_tls::{OutwardTlsPolicy, PemDamage};
pub use partition_inspector::{PartitionInspector, PartitionInspectorHost};
pub use pool_minimum::{KeptPool, PoolMinimum};
pub use pooled_client::{
    PooledClient, PooledClientBounds, PooledClientHost, PooledClientLease, PooledClientWait,
    PooledClientWaits, WithoutPool,
};
pub use row_requests::{
    ExceededLimit, MeasuredRequest, RowOversize, RowRequest, RowRequestLimits, RowRequests,
};
pub use row_writes::{
    AnsweredRowWrite, EmitterRowWrite, EmitterRowWriteKey, PreparedRowWrite, RowWriteAnswer,
    RowWriteEmitter, RowWriteOutcome, RowWriteOutcomeParts, RowWritePreparation,
};
pub use service_url::{ServiceUrl, ServiceUrlError};
pub use session_retirement::{
    SessionRetirement, SessionRetirementRecordError, SessionRetirementServices,
};
pub use sql_decimal::{MappedSqlDecimal, SqlDecimalDigits, SqlDecimalRefusal, SqlDecimalShape};
pub use tls::{
    AnchoredClientConfig, DriverTlsFiles, DriverTrust, HostTrustReading, ReplacementCaTls,
    RustlsClientConfigProvider, ServerCertificateTrust, TlsClientConfigError,
};
pub use websocket_signaling::{
    WebsocketDataFrame, WebsocketSignalingDelivery, WebsocketSignalingHost,
};

mod retry_settings;
pub use retry_settings::{
    ConnectorRetryJitterPercent, ConnectorRetryMultiplier, RetryBackoffSettings, RetrySettingsError,
};
