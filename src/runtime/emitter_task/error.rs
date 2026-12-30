//! Failure types and classification for an emitter task's runtime boundary.
//!
//! Layer: data plane.
//! - **Owns.** The typed failure enum for emitter task execution (`EmitterRuntimeError`), its
//!   retry/destination/error-class classification, and the error-report constructor.
//! - **Depends on.** Connector violation vocabulary, model names, and `error_stack`.
//! - **Must not know.** Emitter task loops, buffer state, or relay interactions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "error types classify failure outcomes independently of recurring execution"
    )
)]

use super::*;

pub(in crate::runtime) type EmitterRuntimeResult<T> = Result<T, Report<EmitterRuntimeError>>;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(in crate::runtime) enum EmitterRuntimeError {
    #[error("invalid emitter connector configuration")]
    InvalidConnectorConfig,
    #[error("the emitter's destination cannot accept the write as it is configured")]
    DestinationMisconfigured,
    #[error("failed to initialize emitter connector")]
    InitializeConnector,
    #[error("failed to resume emitter connector")]
    ResumeConnector,
    #[error("the emitter connector's external configuration prevents resuming it")]
    ResumeMisconfigured,
    #[error("emitter transport is waiting for readiness")]
    ConnectorWaiting,
    #[error("failed to close emitter connector")]
    CloseConnector,
    #[error("emitter connector client is not initialized")]
    ConnectorNotInitialized,
    #[error("emitter flush policy is not initialized")]
    FlushPolicyNotInitialized,
    #[error("emitter header count {header_count} does not match row count {row_count}")]
    HeaderCountMismatch {
        header_count: usize,
        row_count: usize,
    },
    #[error("emitter ordering group count {group_count} does not match row count {row_count}")]
    OrderingGroupCountMismatch {
        group_count: usize,
        row_count: usize,
    },
    #[error("emitter route kept source row {row} outside the {row_count} rows it has groups for")]
    OrderingGroupRowOutOfBounds { row: usize, row_count: usize },
    #[error("emitter source row count {source_rows} does not match row count {row_count}")]
    SourceRowCountMismatch {
        source_rows: usize,
        row_count: usize,
    },
    #[error("emitter batch row {row} has no source row")]
    MissingSourceRow { row: usize },
    #[error("failed to select the ordering groups of the rows an emitter route kept")]
    SelectOrderingGroups,
    #[error("emitter delivered row {row} is outside batch with {row_count} rows")]
    DeliveryRowOutOfBounds { row: usize, row_count: usize },
    #[error("emitter delivered row {row} is outside ack set with {row_count} rows")]
    AcknowledgementRowOutOfBounds { row: usize, row_count: usize },
    #[error("emitter rejected row {row} is outside batch with {row_count} rows")]
    RejectionRowOutOfBounds { row: usize, row_count: usize },
    #[error("emitter prepared row {row} is outside batch with {row_count} rows")]
    PreparedRowOutOfBounds { row: usize, row_count: usize },
    #[error("emitter row {row} is already carried by a prepared payload or resolved")]
    RowAlreadyPrepared { row: usize },
    #[error("emitter connector answered for record {record} of a write with {records} records")]
    UnknownEmitterRecord { record: usize, records: usize },
    #[error("emitter connector answered twice for record {record}")]
    EmitterRecordAnsweredTwice { record: usize },
    /// The connector said a transfer broke after it wrote `records` records, which only an emitter
    /// whose entity, mode and client transport can break a transfer partway may say, and that
    /// emitter declares `ON LOST IN FLIGHT`.
    #[error(
        "emitter connector reported {records} records written on a broken transfer, but the \
         emitter declares no ON LOST IN FLIGHT"
    )]
    UndeclaredLostInFlight { records: usize },
    #[error("emitter connector left {unanswered} of {records} records unanswered")]
    UnansweredEmitterRecords { unanswered: usize, records: usize },
    #[error("emitter connector broke its preparation of batch {batch_index}: {violation}")]
    RowPreparation {
        batch_index: usize,
        violation: RowPreparationViolation,
    },
    #[error("emitter connector broke its division of record {record}: {violation}")]
    RowRequestDivision {
        record: usize,
        violation: RowRequestDivisionViolation,
    },
    #[error("emitter connector broke its answer for row write {write}: {violation}")]
    RowRefusal {
        write: usize,
        violation: RowRefusalViolation,
    },
    #[error("fault injector failed emitter publish")]
    FaultInjected,
    #[error("emitter shutdown while stalled")]
    ShutdownWhileStalled,
    #[error("the emitter gave up committing the rows its connector staged")]
    CommitGivenUp,
    #[error("the emitter could not resolve its flush cadence against the domain clock")]
    FlushTiming,
    #[error("the emitter retry deadline is outside the monotonic clock range")]
    RetryTiming,
    #[error("emitter stop deadline elapsed")]
    StopDeadlineElapsed,
    #[error("emitter final flush failed")]
    FinalFlush,
    #[error("the emitter could not finish its emitter's transport client")]
    FinishTransport,
    #[error("failed to encode emitter batch")]
    EncodeBatch,
    #[error("the node's bounded execution did not take the emitter's encoding")]
    EncodingRefused,
    #[error("failed to publish emitter batch")]
    PublishBatch,
    #[error("emitter publish is stalled")]
    PublishStalled,
    #[error("failed to build the publish batch")]
    BuildPublishBatch,
    /// `publish_failure` is the emitter's description of the publish failure, which its error arms
    /// would otherwise have received for each message of the batch.
    #[error("failed to split a batch whose publish failed ({publish_failure}) into its messages")]
    SplitFailedBatch { publish_failure: String },
    #[error("the source filter of input relay '{relay}' failed")]
    SourceFilter { relay: RelayName },
}

impl EmitterRuntimeError {
    pub(in crate::runtime) fn retry_cause(&self) -> EmitterRetryCause {
        match self {
            Self::ConnectorNotInitialized
            | Self::InitializeConnector
            | Self::ResumeConnector
            | Self::ResumeMisconfigured
            | Self::ConnectorWaiting => EmitterRetryCause::Connect,
            _ => EmitterRetryCause::Publish,
        }
    }

    pub(in crate::runtime) fn is_retryable_publish_failure(&self) -> bool {
        match self {
            Self::ConnectorNotInitialized
            | Self::ResumeConnector
            | Self::ResumeMisconfigured
            | Self::ConnectorWaiting
            | Self::PublishBatch
            | Self::PublishStalled
            | Self::EncodingRefused
            | Self::DestinationMisconfigured
            | Self::UnansweredEmitterRecords { .. } => true,
            Self::FlushPolicyNotInitialized
            | Self::HeaderCountMismatch { .. }
            | Self::OrderingGroupCountMismatch { .. }
            | Self::OrderingGroupRowOutOfBounds { .. }
            | Self::SourceRowCountMismatch { .. }
            | Self::MissingSourceRow { .. }
            | Self::SelectOrderingGroups
            | Self::DeliveryRowOutOfBounds { .. }
            | Self::AcknowledgementRowOutOfBounds { .. }
            | Self::RejectionRowOutOfBounds { .. }
            | Self::PreparedRowOutOfBounds { .. }
            | Self::RowAlreadyPrepared { .. }
            | Self::UnknownEmitterRecord { .. }
            | Self::EmitterRecordAnsweredTwice { .. }
            | Self::UndeclaredLostInFlight { .. }
            | Self::RowPreparation { .. }
            | Self::RowRequestDivision { .. }
            | Self::RowRefusal { .. }
            | Self::InvalidConnectorConfig
            | Self::InitializeConnector
            | Self::CloseConnector
            | Self::FaultInjected
            | Self::ShutdownWhileStalled
            | Self::CommitGivenUp
            | Self::StopDeadlineElapsed
            | Self::FinalFlush
            | Self::FinishTransport
            | Self::FlushTiming
            | Self::RetryTiming
            | Self::EncodeBatch
            | Self::BuildPublishBatch
            | Self::SplitFailedBatch { .. }
            | Self::SourceFilter { .. } => false,
        }
    }

    /// Whether a retry of this failure waits for the destination, so that the emitter's
    /// `GIVE UP AFTER` counts the wait. An encoding the node's bounded execution could not take yet
    /// judged nothing about the destination: the node holds the work back and the wait is its own.
    pub(in crate::runtime) fn fails_the_destination(&self) -> bool {
        !matches!(self, Self::EncodingRefused)
    }

    /// Whether a retry of this failure waits for the operator to repair the destination's setup,
    /// which status and inspection show as a misconfiguration rather than a transient error.
    pub(in crate::runtime) fn is_misconfiguration(&self) -> bool {
        matches!(
            self,
            Self::DestinationMisconfigured | Self::ResumeMisconfigured
        )
    }

    /// The class the rows of a batch this failure ended carry: the destination or its connector
    /// failing the batch for good is a refusal, a stop or shutdown deadline is Nervix cutting the
    /// work, a batch the codec could not encode is a codec failure, a source filter that could not
    /// run is an evaluation failure, and every broken invariant of the emitter's own bookkeeping
    /// is Nervix breaking its contract.
    pub(in crate::runtime) fn batch_failure_class(&self) -> MessageErrorClass {
        match self {
            Self::ConnectorNotInitialized
            | Self::ResumeConnector
            | Self::ResumeMisconfigured
            | Self::ConnectorWaiting
            | Self::PublishBatch
            | Self::PublishStalled
            | Self::InvalidConnectorConfig
            | Self::DestinationMisconfigured
            | Self::InitializeConnector
            | Self::CloseConnector
            | Self::FaultInjected
            | Self::FinalFlush
            | Self::FinishTransport => MessageErrorClass::REFUSED,
            Self::ShutdownWhileStalled | Self::StopDeadlineElapsed => {
                MessageErrorClass::INTERRUPTED
            }
            Self::CommitGivenUp => MessageErrorClass::UNAVAILABLE,
            Self::EncodeBatch => MessageErrorClass::CODEC,
            Self::SourceFilter { .. } => MessageErrorClass::EVALUATION,
            Self::EncodingRefused
            | Self::UnansweredEmitterRecords { .. }
            | Self::FlushPolicyNotInitialized
            | Self::HeaderCountMismatch { .. }
            | Self::OrderingGroupCountMismatch { .. }
            | Self::OrderingGroupRowOutOfBounds { .. }
            | Self::SourceRowCountMismatch { .. }
            | Self::MissingSourceRow { .. }
            | Self::SelectOrderingGroups
            | Self::DeliveryRowOutOfBounds { .. }
            | Self::AcknowledgementRowOutOfBounds { .. }
            | Self::RejectionRowOutOfBounds { .. }
            | Self::PreparedRowOutOfBounds { .. }
            | Self::RowAlreadyPrepared { .. }
            | Self::UnknownEmitterRecord { .. }
            | Self::EmitterRecordAnsweredTwice { .. }
            | Self::UndeclaredLostInFlight { .. }
            | Self::RowPreparation { .. }
            | Self::RowRequestDivision { .. }
            | Self::RowRefusal { .. }
            | Self::FlushTiming
            | Self::RetryTiming
            | Self::BuildPublishBatch
            | Self::SplitFailedBatch { .. } => MessageErrorClass::INTERNAL,
        }
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "the connector failure is formatted through its external Display contract"
    )
)]
pub(in crate::runtime) fn emitter_report(
    context: EmitterRuntimeError,
    error: impl std::fmt::Display,
) -> Report<EmitterRuntimeError> {
    Report::new(context).attach_printable(error.to_string())
}
