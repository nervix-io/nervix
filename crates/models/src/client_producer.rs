//! What an application producer attached to a client ingestor is told, and what it may ask for.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The limits a producer requests and is granted, the identity of the endpoint contract
//!   it attached under, the typed refusal of an open, the four outcomes of a submitted batch with
//!   their typed causes, the admission state of a producer, and why a producer's attachment ends.
//! - **Depends on.** Serialization and strum.
//! - **Must not know.** How a session or the interconnect carries these values, how a batch is
//!   decoded or admitted, or which node serves a producer.
//!
//! A batch holds one place in a producer's acknowledgement window. Each admitted row is
//! acknowledged under the graph's rules. One outcome answers the batch after its rows resolve.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::{
    fmt,
    num::{NonZeroU32, NonZeroU64},
    time::Duration,
};

use meticulous::{OptionExt as _, ResultExt as _};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use strum::{AsRefStr, EnumIter, IntoStaticStr};
use uuid::Uuid;

use crate::{AckWindow, SchemaField};

/// The most producers one session may hold open at once.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the client session protocol budgets 32 producers per session"
    )
)]
pub const MAX_CLIENT_PRODUCERS_PER_SESSION: usize = 32;
/// The most batches one producer may have outstanding at once.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the client session protocol (rule P-1) caps a producer's credit at 1,024 batches"
    )
)]
pub const MAX_CLIENT_PRODUCER_BATCHES: u32 = 1024;
/// The largest diagnostic a producer can receive for one failed row, in UTF-8 bytes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "bounds each row's non-sensitive submission diagnostic"
    )
)]
pub const MAX_CLIENT_ROW_DETAIL_BYTES: usize = 256;

const _: () = assert!(
    MAX_CLIENT_PRODUCERS_PER_SESSION > 0 && MAX_CLIENT_PRODUCER_BATCHES > 0,
    "a session must be able to open a producer that can submit a batch",
);

/// What a producer asks for when it opens: how many submitted batches and how many bytes of
/// Arrow IPC payload it may have outstanding at once.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct ClientProducerLimits {
    pub batches: NonZeroU32,
    pub bytes: NonZeroU64,
}

impl ClientProducerLimits {
    /// Whether the batch count fits the protocol; byte admission uses committed cluster policy.
    pub fn is_within_bounds(&self) -> bool {
        self.batches.get() <= MAX_CLIENT_PRODUCER_BATCHES
    }
}

/// What an opened producer was granted. A submission holds one batch and its payload bytes of the
/// grant from the moment it is sent until its terminal outcome is sent back.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct ClientProducerGrant {
    pub batches: NonZeroU32,
    pub bytes: NonZeroU64,
    /// The largest Arrow IPC payload one submission may carry: the smaller of the granted bytes
    /// and what one session frame carries after its envelope.
    pub max_batch_bytes: NonZeroU64,
    /// The most rows one submission may carry.
    pub max_batch_rows: NonZeroU32,
}

/// The identity of the endpoint contract a producer attached under: the ingestor as producers
/// see it, its input schema, and the parametrizations its routes construct. A change to any of
/// them is a new contract; a change of flush cadence is not.
#[derive(
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
#[serde(transparent)]
pub struct ClientEndpointContract([u8; 32]);

impl ClientEndpointContract {
    pub const fn from_digest(digest: [u8; 32]) -> Self {
        Self(digest)
    }

    pub const fn as_digest(&self) -> &[u8; 32] {
        &self.0
    }
}

/// A contract reads as its hexadecimal digest.
impl fmt::Debug for ClientEndpointContract {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "ClientEndpointContract({self})")
    }
}

impl fmt::Display for ClientEndpointContract {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in self.0 {
            write!(formatter, "{byte:02x}")?;
        }
        Ok(())
    }
}

/// The identity the node executing a client ingestor gives one producer attachment. Reopening the
/// same ingestor creates another, so nothing addressed to an earlier attachment reaches its
/// replacement.
#[derive(
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct ClientAttachmentId(u128);

impl ClientAttachmentId {
    pub const fn from_u128(value: u128) -> Self {
        Self(value)
    }

    pub const fn as_u128(&self) -> u128 {
        self.0
    }
}

impl fmt::Debug for ClientAttachmentId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "ClientAttachmentId({self})")
    }
}

impl fmt::Display for ClientAttachmentId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&Uuid::from_u128(self.0), formatter)
    }
}

/// The acknowledgement policy every producer of one client ingestor shares: the window of batches
/// that may await their acknowledgement, how long one waits without progress, and the physical
/// backoff a producer applies before sending again a batch refused while admission was suspended.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct ClientProducerPolicy {
    pub window: AckWindow,
    pub ack_timeout: Duration,
    pub retry_backoff: Duration,
    pub retry_max_backoff: Duration,
}

/// Everything an opened producer is told: the attachment it holds, the exact input schema its
/// batches carry, the domain generation and endpoint contract it is bound to, the policy it
/// submits under, what it was granted, and whether admission is open right now.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct ClientProducerDescription {
    pub attachment: ClientAttachmentId,
    pub fields: Vec<SchemaField>,
    /// The number of STARTs the domain had committed when the producer attached.
    pub generation: u64,
    pub contract: ClientEndpointContract,
    /// The archive writes the policy before the link's root so the opening description does not
    /// set the minimum size of every other producer reply.
    #[rkyv(with = rkyv::with::AsBox)]
    pub policy: ClientProducerPolicy,
    pub grant: ClientProducerGrant,
    pub admission: ClientProducerAdmission,
}

/// Whether a producer may send new batches.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    AsRefStr,
    IntoStaticStr,
    EnumIter,
)]
pub enum ClientProducerAdmission {
    /// The ingestor admits batches.
    #[strum(serialize = "open")]
    Open,
    /// The ingestor is quiesced or shedding under memory pressure. Admission is stopped, a batch
    /// that arrives is refused as not admitted, and the producer keeps its unsent batches.
    #[strum(serialize = "suspended")]
    Suspended,
}

/// Why a producer could not be opened. Nothing is left attached after any of them.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    AsRefStr,
    IntoStaticStr,
    EnumIter,
)]
pub enum ClientProducerRefusal {
    /// The domain does not exist.
    #[strum(serialize = "domain not found")]
    DomainNotFound,
    /// The domain exists but is not running.
    #[strum(serialize = "domain stopped")]
    DomainStopped,
    /// The domain has no ingestor of that name.
    #[strum(serialize = "ingestor not found")]
    IngestorNotFound,
    /// The ingestor reads an external transport rather than client batches.
    #[strum(serialize = "not a client ingestor")]
    NotClientIngestor,
    /// The ingestor's execution is not running on the node scheduled to own it, or that node could
    /// not be reached. Opening again later may succeed.
    #[strum(serialize = "endpoint unavailable")]
    EndpointUnavailable,
    /// The expected schema differs from the ingestor's input schema in a field, its position, its
    /// exact type, its optionality or its sensitivity.
    #[strum(serialize = "schema mismatch")]
    SchemaMismatch,
    /// The session already holds as many producers as it may.
    #[strum(serialize = "too many producers")]
    TooManyProducers,
    /// The session's producer byte budget cannot hold the requested window.
    #[strum(serialize = "session capacity exhausted")]
    SessionCapacityExhausted,
    /// The requested limits are zero or larger than one producer may ask for.
    #[strum(serialize = "invalid limits")]
    InvalidLimits,
    /// The session holds a transaction. Producers belong to the session, not to the transaction.
    #[strum(serialize = "in transaction")]
    InTransaction,
}

/// The result of an admitted row that did not complete.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum ClientRowResult {
    Failed {
        failure: ClientProcessingFailure,
        /// A bounded description that never includes the row or its values.
        message: String,
    },
    /// Execution ended before this row's acknowledgement could be established.
    Interrupted,
}

impl ClientRowResult {
    /// The current diagnostic for a row failure. Forwarding can carry the cause compactly and
    /// give the producer the same message on either node.
    pub fn failed(failure: ClientProcessingFailure) -> Self {
        let message = match failure {
            ClientProcessingFailure::AckTimedOut => {
                "the acknowledgement made no progress within the configured time"
            }
            ClientProcessingFailure::Rejected => "a route or downstream node rejected this row",
        };
        Self::Failed {
            failure,
            message: message.to_owned(),
        }
    }
}

/// A noncompleted row at its zero-based position in the original submission.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct ClientRowOutcome {
    pub row: u32,
    pub result: ClientRowResult,
}

/// The complete answer to an admitted batch with at least one noncompleted row. The entries
/// increase by row index. Every row absent from the list completed.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct ClientSubmissionRows {
    pub row_count: NonZeroU32,
    pub incomplete: Vec<ClientRowOutcome>,
}

impl ClientSubmissionRows {
    /// Checks the shape before sending or accepting a complete table of row results.
    pub fn is_canonical(&self) -> bool {
        ClientRowOutcome::canonical_sequence(&self.incomplete, self.row_count)
    }
}

impl ClientRowOutcome {
    /// Each entry names a different submitted row, in input order, and carries a bounded detail.
    pub fn canonical_sequence(rows: &[Self], row_count: NonZeroU32) -> bool {
        !rows.is_empty()
            && rows.last().is_some_and(|row| row.row < row_count.get())
            && rows.windows(2).all(|pair| pair[0].row < pair[1].row)
            && rows.iter().all(|row| match &row.result {
                ClientRowResult::Failed { message, .. } => {
                    message.len() <= MAX_CLIENT_ROW_DETAIL_BYTES
                }
                ClientRowResult::Interrupted => true,
            })
    }
}

/// The terminal outcome of one submitted batch.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum ClientSubmissionOutcome {
    /// No row of the batch entered the graph.
    NotAdmitted(ClientSubmissionRefusal),
    /// Every row completed under the graph's acknowledgement rules.
    Completed,
    /// The graph established the result of each admitted row, and some did not complete.
    Rows(Box<ClientSubmissionRows>),
    /// The batch may have been admitted and processed, but no terminal result can be established.
    OutcomeUnknown(ClientOutcomeUncertainty),
}

/// Chooses the compact outcome or produces the ordered entries of the row table. The result
/// mapping is independent of the content of each diagnostic.
fn incomplete_submission_rows<T>(
    results: impl ExactSizeIterator<Item = Option<T>>,
) -> Option<(NonZeroU32, impl Iterator<Item = (u32, T)>)> {
    let count = results.len();
    let mut incomplete = results
        .enumerate()
        .filter_map(|(index, result)| {
            let result = result?;
            let row = u32::try_from(index).assured("the row index fits the producer's grant");
            Some((row, result))
        })
        .peekable();
    incomplete.peek()?;
    let count = u32::try_from(count).assured("the row count fits the producer's grant");
    let row_count = NonZeroU32::new(count).assured("a result identifies one of the submitted rows");
    Some((row_count, incomplete))
}

impl ClientSubmissionOutcome {
    /// Builds the compact batch outcome from one decision per admitted row, in submission order.
    /// A row without a failure or interruption completed.
    pub fn from_row_results(
        results: impl ExactSizeIterator<Item = Option<ClientRowResult>>,
    ) -> Self {
        let Some((row_count, incomplete)) = incomplete_submission_rows(results) else {
            return Self::Completed;
        };
        Self::Rows(Box::new(ClientSubmissionRows {
            row_count,
            incomplete: incomplete
                .map(|(row, result)| ClientRowOutcome { row, result })
                .collect(),
        }))
    }

    /// The bounded label of the outcome class, as metrics count it.
    pub const fn class_label(&self) -> &'static str {
        match self {
            Self::NotAdmitted(_) => "not_admitted",
            Self::Completed => "completed",
            Self::Rows(_) => "row_outcomes",
            Self::OutcomeUnknown(_) => "outcome_unknown",
        }
    }

    /// The bounded label for a batch-wide cause. A row outcome carries its causes in its entries.
    pub fn cause_label(&self) -> &'static str {
        match self {
            Self::NotAdmitted(refusal) => refusal.label(),
            Self::Completed | Self::Rows(_) => "none",
            Self::OutcomeUnknown(uncertainty) => uncertainty.into(),
        }
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;

    #[kani::proof]
    #[kani::unwind(5)]
    fn the_submission_outcome_keeps_each_noncompleted_row_once() {
        let kinds = kani::any::<[u8; 3]>().map(|kind| kind & 3);
        let results = kinds.map(|kind| (kind != 0).then_some(kind));
        let incomplete = kinds.iter().filter(|kind| **kind != 0).count();
        kani::cover!(incomplete == 0);
        kani::cover!(incomplete == 1);
        kani::cover!(incomplete == 2);
        kani::cover!(incomplete == 3);
        let report = incomplete_submission_rows(results.into_iter());
        if incomplete == 0 {
            assert!(report.is_none());
            return;
        }
        let (row_count, mut actual) = report.assured("noncompleted rows require a result table");
        assert_eq!(row_count.get(), 3);
        for (index, kind) in kinds.into_iter().enumerate() {
            if kind == 0 {
                continue;
            }
            let (row, actual_kind) = actual
                .next()
                .assured("the table contains every noncompleted row");
            assert_eq!(usize::try_from(row), Ok(index));
            assert_eq!(actual_kind, kind);
        }
        assert!(actual.next().is_none());
    }
}

/// Why a batch was not admitted.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub enum ClientSubmissionRefusal {
    /// The batch is not a canonical Arrow IPC batch of the producer's schema within its limits.
    /// Sending it again cannot succeed.
    InvalidBatch(ClientBatchDefect),
    /// Admission is suspended by a quiesce or memory pressure. The producer retries the same batch
    /// on its declared backoff once admission reopens.
    Suspended,
    /// The node executing the ingestor did not admit the batch for a reason of its own, not the
    /// batch's: it is stopping, for one. A full memory class or worker queue holds a batch back
    /// rather than refusing it. The producer retries the same batch on its declared backoff.
    Busy,
    /// The ingestor's execution is stopping or moving to another node, which ends the producer's
    /// attachment unless the move is called off. The producer sends the same batch again on its
    /// next attachment, or on this one once admission reopens.
    Draining,
    /// The attachment the batch was sent on was closed or ended before the batch was admitted. A
    /// producer that is attached again sends the same batch there. A client also reports this for
    /// a batch its producer still held when the producer itself ended.
    ProducerEnded,
    /// The batch named no granted credit of its producer, a credit already used, or a credit smaller
    /// than the batch, which also ends the producer.
    CreditExceeded,
}

impl ClientSubmissionRefusal {
    pub const fn label(&self) -> &'static str {
        match self {
            Self::InvalidBatch(_) => "invalid_batch",
            Self::Suspended => "suspended",
            Self::Busy => "busy",
            Self::Draining => "draining",
            Self::ProducerEnded => "producer_ended",
            Self::CreditExceeded => "credit_exceeded",
        }
    }
}

/// What makes a submitted batch invalid. None of these carries a payload value.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    AsRefStr,
    IntoStaticStr,
    EnumIter,
)]
pub enum ClientBatchDefect {
    /// The payload is not an Arrow IPC stream.
    #[strum(serialize = "malformed")]
    Malformed,
    /// The stream carries a dictionary batch, a tensor or another message besides its schema and
    /// one record batch.
    #[strum(serialize = "unexpected message")]
    UnexpectedMessage,
    /// The record batch is compressed.
    #[strum(serialize = "compressed")]
    Compressed,
    /// The stream declares another schema than the producer's, including field metadata.
    #[strum(serialize = "schema mismatch")]
    SchemaMismatch,
    /// The stream carries no record batch, or more than one.
    #[strum(serialize = "not one batch")]
    NotOneBatch,
    /// The batch carries more rows than one submission may.
    #[strum(serialize = "too many rows")]
    TooManyRows,
    /// The payload, or the columns it decodes to, is larger than one submission may carry.
    #[strum(serialize = "too large")]
    TooLarge,
    /// The columns do not satisfy their declared types, nullability or buffer bounds.
    #[strum(serialize = "invalid data")]
    InvalidData,
}

/// Why an admitted batch's acknowledgement failed.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    AsRefStr,
    IntoStaticStr,
    EnumIter,
)]
pub enum ClientProcessingFailure {
    /// The acknowledgement made no progress within the declared ACK TIMEOUT. The admitted work was
    /// not cancelled and may still complete.
    #[strum(serialize = "ack_timeout")]
    AckTimedOut,
    /// A route, a policy or a downstream node negatively acknowledged the row.
    #[strum(serialize = "rejected")]
    Rejected,
}

/// Why the server could establish no terminal result for a submitted batch. A client whose own
/// session ends before an outcome arrives knows that without the server telling it.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    AsRefStr,
    IntoStaticStr,
    EnumIter,
)]
pub enum ClientOutcomeUncertainty {
    /// The node that owns the ingestor's execution, or the connection to it, was lost.
    #[strum(serialize = "owner_lost")]
    OwnerLost,
}

/// Why the server ended a producer's attachment. It is the last event about that producer.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    AsRefStr,
    IntoStaticStr,
    EnumIter,
)]
pub enum ClientProducerEndReason {
    /// An alteration changed the endpoint contract. Opening again validates the new contract.
    #[strum(serialize = "endpoint changed")]
    EndpointChanged,
    /// The ingestor or its domain was removed.
    #[strum(serialize = "endpoint removed")]
    EndpointRemoved,
    /// The domain stopped, or a new START replaced the generation the producer attached under.
    #[strum(serialize = "domain stopped")]
    DomainStopped,
    /// A planned ownership handoff moved the ingestor's execution to another node.
    #[strum(serialize = "relocated")]
    Relocated,
    /// The serving node, or the node that owns the ingestor's execution, is shutting down.
    #[strum(serialize = "shutting down")]
    ShuttingDown,
    /// The node that owns the ingestor's execution, or the connection to it, was lost.
    #[strum(serialize = "owner lost")]
    OwnerLost,
    /// The producer sent a batch without granted credit or larger than its credit, or asked for
    /// credit beyond its window.
    #[strum(serialize = "protocol violated")]
    ProtocolViolated,
}
