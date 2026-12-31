//! The wire contract of the Nervix client session.
//!
//! The FlatBuffers schema in `schema/` is the contract every client implementation, in any
//! language, is written against. This crate is its Rust implementation: frames are verified once
//! when their bytes are taken, read through borrowed views and typed values, and encoded within
//! the same limits a receiver enforces.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The session schema, frame verification and ownership, the typed requests, replies,
//!   transfers, backup downloads, restore streams, events and rows the schema describes, the
//!   producer operations and the batch bytes they carry, the text every client displays a row as,
//!   the session limits, and how frames travel over gRPC and WebSocket messages.
//! - **Depends on.** `flatbuffers`, the vocabulary for names, timestamps, schema fields, the
//!   transaction impact report, the resource description, the backup summary and restore report,
//!   the observed domain clock, the client producer contract and the status, inspection envelope
//!   and preview identity a session exchanges, `serde_json` to write a row's display text, and
//!   tonic's codec traits for the gRPC transport.
//! - **Must not know.** The server's registry, runtime or consensus, the parser, Arrow — a batch is
//!   bytes here, never columns — or any client's dispatch, reconnection or subscription state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns caller-driven wire codecs and verified representations"
    )
)]

include!(concat!(env!("OUT_DIR"), "/flatbuffers/session_module.rs"));

use generated::nervix::session as wire;

mod backup;
mod choice;
mod cluster_status;
pub use cluster_status::cluster_status_json;
mod codec;
mod command;
mod command_reads;
mod command_reports;
mod common;
mod consumer;
mod domain;
mod domain_clock;
mod domain_memory;
mod entity_labels;
mod node_inspection;
pub use node_inspection::node_inspection_json;
mod event;
mod execution_unit;
mod frame;
#[cfg(feature = "grpc")]
pub mod grpc;
mod impact;
mod limits;
mod memory_plan;
mod operation;
mod producer;
mod progress;
mod refused_open;
mod reply;
mod request;
mod resource;
mod restore;
mod row;
mod row_batch;
mod row_text;
mod server;
mod session_opened;
mod state_change;
mod state_inspection;
mod state_rows;
mod submission_rows;
mod subscription;
mod transaction;
mod transfer;
mod upload;
mod user_inspection;
pub use user_inspection::user_inspection_json;
pub mod websocket;

/// The revision of the credential used on an authenticated call.
pub const CREDENTIAL_REVISION_HEADER: &str = "nervix-credential-revision";
/// An authenticated call that ends during revocation may have admitted work.
pub const AUTHENTICATION_STATUS_HEADER: &str = "nervix-authentication-status";
pub const AUTHENTICATION_REVOKED: &str = "revoked";

pub use backup::{
    BackupArchiveChunk, BackupArchiveStart, BackupDownloadFailed, BackupDownloadFailure,
    BackupDownloadMessage, BackupDownloadRequest,
};
pub use choice::{
    Choice, ChoiceLookupRequest, ChoiceOutcome, ChoicePresentation, ChoiceSelection, ChoiceStatus,
    ChoiceTarget, ChoiceValue, DomainPaceChoice,
};
pub use codec::{WireDecodeError, WireEncodeError};
pub use command::{
    AttachDisposition, AttachOutcome, CommandDisposition, CommandOutcome,
    ExecutionReferenceConflict, PasswordProfileRefusal, StatementDisposition, StatementOutcome,
    UnknownOutcomeCause,
};
pub use common::{
    Diagnostic, LeaderRedirect, NodeEndpoints, OutcomeOrigin, RequestId, SourceSpan, WireValueError,
};
pub use consumer::{
    CloseEmitterOutcome, CloseEmitterRequest, ConsumerId, EmitterBatchDecision,
    EmitterBatchReceived, EmitterCloseDisposition, EmitterOpenRefusal, EmitterOpened,
    EmitterSettlement, OpenEmitterDisposition, OpenEmitterOutcome, OpenEmitterRequest,
    ReadEmitterBatchOutcome, ReadEmitterBatchRequest, ReadEmitterDisposition,
    SettleEmitterBatchOutcome, SettleEmitterBatchRequest,
};
pub use domain::{
    ClusterObserved, DomainEntity, DomainInfo, DomainList, DomainSelection, DomainSnapshotObserved,
    DomainsObserved,
};
pub use domain_clock::{
    DomainClockAttachDisposition, DomainClockAttachOutcome, DomainClockAttachRefusal,
    DomainClockAttachmentEndReason, DomainClockAttachmentEnded, DomainClockDetachDisposition,
    DomainClockDetachOutcome, DomainClockObserved, DomainClockTicked,
};
pub use event::{
    LeaderWriteReady, Leadership, LeadershipObserved, NoticeKind, NoticeLevel, ServerNotice,
    SessionEndReason, SessionEnding,
};
pub use frame::{
    BackupDownloadFrame, BackupDownloadRequestFrame, ClientFrame, EncodedFrame, FrameError,
    FrameRoot, FrameViolation, RestoreFrame, RestoreReplyFrame, ServerFrame, UploadFrame,
    UploadReplyFrame, VerifiedFrame,
};
pub use limits::{LimitsError, MAX_IN_FLIGHT_REQUESTS, SessionLimitSettings, SessionLimits};
pub use operation::WaitingOperation;
pub use producer::{
    CloseIngestorDisposition, CloseIngestorOutcome, CloseIngestorRequest, OpenIngestorDisposition,
    OpenIngestorOutcome, OpenIngestorRequest, ProducerAdmissionChanged, ProducerCreditDisposition,
    ProducerCreditId, ProducerCreditOutcome, ProducerCreditRefusal, ProducerCreditRequest,
    ProducerEnded, ProducerId, ProducerOpened, SubmissionOutcome, SubmitBatchRequest,
};
pub use progress::{ProgressInterval, RequestProgress};
pub use refused_open::{RefusalRecovery, RefusedOpenAvailable, RefusedOpenKind};
pub use reply::{
    CancelOutcome, CancelState, CancellationStage, InspectionOutcome, RequestCancelled,
    RequestRejected, RequestRejection, SubscribeDisposition, SubscribeOutcome, SubscriptionOpened,
    SubscriptionRefusal, SuggestOutcome, Suggestion, SuggestionKind, SuggestionStatus, TextEdit,
    UnsubscribeDisposition, UnsubscribeOutcome,
};
pub use request::{
    AttachDomainClockRequest, AttachTransactionRequest, CancelRequest, ClientMessage,
    ClientRequest, ClientRequestKind, CommandRequest, DetachDomainClockRequest,
    InspectTransactionRequest, SelectDomainRequest, SubscribeRequest, SuggestRequest,
    UnsubscribeRequest,
};
pub use restore::{
    RestoreChunk, RestoreDisposition, RestoreMessage, RestoreReply, RestoreStart,
    RestoreUploadFailure,
};
pub use row::{
    CellView, CellWriter, CellsView, DecimalCellView, EmptyBranchKey, RowBatchView,
    RowConformanceError, RowLocation, RowParametrization, RowSchema,
};
pub use server::{Reply, ReplyBody, ReplyBodyKind, ReplyDelivery, ServerEvent, ServerMessage};
pub use session_opened::{SessionOpened, SessionOpeningError, SessionPacing};
pub use submission_rows::{SubmissionRowsAssembly, SubmissionRowsPart, SubmissionRowsParts};
pub use subscription::{
    RowsSkippedCause, SubscriptionDeliveryLost, SubscriptionEndReason, SubscriptionEnded,
    SubscriptionHandle, SubscriptionRows, SubscriptionRowsEncoder, SubscriptionRowsSkipped,
    SubscriptionType,
};
pub use transfer::{TransferAssembly, TransferError, TransferPart, TransferParts};
pub use upload::{
    UploadChunk, UploadDisposition, UploadFailure, UploadMessage, UploadReply, UploadStart,
};

#[cfg(test)]
mod tests;

pub use state_inspection::*;
pub use state_rows::{StateRowFrame, StateRowsEncoder};
