//! A client session against a Nervix server.
//!
//! Layer: edges.
//!
//! - **Owns.** Connecting to the session service, TLS selection, the dispatcher that pairs every
//!   reply of a session exchange with the request it answers, submitting statements, transaction
//!   state, completion suggestions, subscription streams, the domain clocks the session follows,
//!   the producers it opens against client ingestors, resource upload, backup download and
//!   restore.
//! - **Depends on.** The session wire contract, the language layer — an edge may name the parser,
//!   and this one does so for client-side parsing and completion — and the vocabulary.
//! - **Must not know.** The registry, the runtime, or anything else inside the server. Everything
//!   it learns about server state arrives over the session protocol.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "native client session and attachment ownership belongs to the client edge"
    )
)]

mod backup;
mod call_deadline;
mod cancellation;
pub mod capabilities;
mod client;
mod connection;
mod consumer;
mod domain_clock;
mod error;
mod events;
mod exchange;
mod leader_retry;
mod outcome;
mod poison;
mod producer;
mod recovery_turns;
mod refused_opens;
mod restoration;
mod restore;
mod session_open;
mod subscriptions;
mod upload;

pub use backup::BackupDownloadError;
pub use capabilities::ClientCapabilities;
pub use client::{Client, ExecutionHandle};
pub use connection::{ConnectDns, ConnectOptions, TlsRequirement};
#[cfg(feature = "arrow")]
pub use consumer::EmitterBatchDecodeError;
pub use consumer::{ConsumerConnection, ConsumerReopenReason, EmitterConsumer, EmitterDelivery};
pub use domain_clock::{
    AttachedDomainClock, DomainClockEvent, DomainClockInterruption, DomainClockReadError,
    DomainClockRestorationCause, DomainClockRestorationFailure,
};
pub use error::{ClientError, EventStreamKind, RequestKind};
use error_stack::ResultExt as _;
pub use events::{
    AutocompleteOutcome, AutocompleteSuggestion, ServerEvent, SubscriptionEvent,
    SubscriptionRequest, SubscriptionRowsEvent,
};
pub use nervix_client_wire as wire;
pub use nervix_client_wire::{
    Choice, ChoiceLookupRequest, ChoiceOutcome, ChoicePresentation, ChoiceSelection, ChoiceStatus,
    ChoiceTarget, ChoiceValue, CommandDisposition, Diagnostic, DomainClockAttachDisposition,
    DomainClockAttachOutcome, DomainClockAttachRefusal, DomainClockAttachmentEndReason,
    DomainClockAttachmentEnded, DomainClockDetachDisposition, DomainClockDetachOutcome,
    DomainClockObserved, DomainClockTicked, DomainInfo, DomainPaceChoice, EmitterSettlement,
    ExecutionReferenceConflict, LeaderRedirect, Leadership, NodeEndpoints, NoticeKind, NoticeLevel,
    OutcomeOrigin, ProducerId, ResidentStateMemory, RestoreUploadFailure, RowConformanceError,
    RowSchema, SourceSpan, StateInspection, StateInspectionCounts, StateInspectionEntity,
    StateInspectionOrigin, StateInspectionPage, StateInspectionRefusal, StateInspectionRejection,
    StateInspectionResult, StateInspectionSection, StateInspectionStage, StateInspectionUnit,
    StateRowFrame, StateTableBranchFailure, StateTableBranchFailureReason, StateTableColumn,
    StateTableColumnScope, StateTablePage, StateWatermarkColumns, StatementDisposition,
    StatementOutcome, SubscriptionDeliveryLost, SubscriptionEnded, SubscriptionHandle,
    SubscriptionOpened, SubscriptionRefusal, SubscriptionRows, SubscriptionRowsSkipped,
    SuggestionKind, SuggestionStatus, TextEdit, UnknownOutcomeCause, UploadFailure,
    WaitingOperation,
};
pub use nervix_models::{
    AckWindow, ArchiveDigest, BackupArchiveSummary, BackupDomainSummary, BackupResources,
    ClientAttachmentId, ClientBatchDefect, ClientConsumerLimits, ClientEndpointContract,
    ClientProcessingFailure, ClientProducerAdmission, ClientProducerDescription,
    ClientProducerEndReason, ClientProducerGrant, ClientProducerLimits, ClientProducerPolicy,
    ClientProducerRefusal, ClientRowOutcome, ClientRowResult, ClientSubmissionRefusal,
    ClientSubmissionRows, ClusterStatus, CommandExecutionReference, CurrentUserInspection,
    DiscardedWorkKind, DomainAdmissionWindow, DomainClockObservation, DomainClockObservedState,
    DomainClockTickObservation, DomainName, DomainStopReport, DropReport, EmitterName,
    ExistingUserPolicy, ImpactPlanningBasis, IngestorName, NodeGraphs, NodeInspection,
    NodeInspectionRecord, NodeInspectionRow, NodeLoss, NodeStopReport, OwnershipStateComponent,
    PacedDomainClock, PartitionSync, PartitionSyncOutcome, RefusedGraphs, ResourceUploadIdentity,
    Restore, RestoreArchive, RestoreMode, RestoreReport, RestoreScope, RestoreStep,
    RestoreStepOutcome, RestoreStepReport, RestoredDomain, RestoredUsers, SchemaField, StopCut,
    StopCutKind, StopCutReason, StopCuts, StopEnding, StopReport, StopRequestId,
    SubscriptionDeliveryBehavior, SyncCancellation, SyncCounts, SyncEnding, SyncFailure, SyncLevel,
    SyncReplicas, SyncReport, SyncTarget, SyncWait, SyncedPartition, Timestamp,
    TransactionImpactReport, TransactionInspection, TransactionLifecycle,
    TransactionOperationAdmission, TransactionOperationNumber, TransactionPosition,
    TransactionPreviewIdentity, TransactionStatus, UnderReplicatedUnit, UserAccessStatus,
    UserCreateDeclaration, UserDescription, UserDirectoryEntry, UserDirectoryPage, UserInspection,
    UserInspectionRefusal, UserInspectionRefused,
};
pub use outcome::{CommandOutcome, ResourceUploadOutcome};
pub use producer::{
    PendingSubmission, Producer, ProducerBatch, ProducerConnection, ProducerEnd, ProducerError,
    ProducerOutcome, ProducerReopenReason, SubmissionId, SubmissionUncertainty,
};
pub use restoration::RestorationWait;
pub use subscriptions::{
    SubscriptionInterruption, SubscriptionLifecycle, SubscriptionRestorationCause,
    SubscriptionRestorationFailure,
};
use thiserror::Error;

/// A statement batch that could not be split, over the language's report of why it was rejected.
#[derive(Debug, Error)]
#[error("failed to parse the statement batch")]
pub struct QuerySplitError;

/// Splits a batch into the exact Plexus source slices that should be submitted separately.
pub fn split_query_statements(query: &str) -> error_stack::Result<Vec<&str>, QuerySplitError> {
    let statements = client::with_statement_grammar(|grammar| grammar.parse_sources(query))
        .change_context(QuerySplitError)?;
    Ok(statements
        .iter()
        .map(|statement| statement.source(query))
        .collect())
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod password_privacy_tests;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
