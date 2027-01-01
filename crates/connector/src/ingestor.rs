//! Ingestor operations and host services shared by connector families.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The typed ingestor plan, broker and paced-polling connector traits, ingestor messages,
//!   acknowledgement policies, lifecycle operations, typed ingestor failures, the cancellation
//!   through which the host ends a broker read in flight, the host handle through which an
//!   ingestor connector reaches the services of its node, the opaque loop host through which the
//!   host's own loop delivers messages and reports lifecycle state.
//!
//! - **Depends on.** Typed ingest metadata, the vocabulary's positions and timestamps,
//!   `error-stack`, the node's resolver, bounded executor and outward TLS policy a host hands
//!   over, and the primitive boundary's monotonic clock, cancellation token and shared
//!   ownership.
//! - **Must not know.** Runtime collectors, relays, branches, schedules, registry state, ACK-tree
//!   implementations, metrics implementations, or any connector driver.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{
    any::Any,
    fmt::Debug,
    future::Future,
    net::SocketAddr,
    num::{NonZeroU64, NonZeroUsize},
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use error_stack::Report;
use nervix_dns::DnsResolver;
use nervix_execution::{Executor, HeldLine};
use nervix_models::{BufferName, ConnectorOutcome, PositionClass, Timestamp};
use nervix_primitives::{
    sync::{Arc, CancellationToken},
    time::Instant,
};
use nervix_tls::OutwardTlsPolicy;
use thiserror::Error;

use crate::{
    ArrivingIngestMetadata, DomainOffsets, EntityVerification, HostAnnouncement, HostServiceError,
    IngestMessageHeaders, IngestMetadataRow, ParsedRetryPolicy, RetainedIngestHeaders,
    RetainedIngestMetadata, SessionRetirement,
};

/// The acknowledgement behavior an ingestor transport supports for the selected plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestorAcknowledgementSupport {
    None,
    Sequential,
    Parallel,
}

/// Capabilities resolved from the ingestor vocabulary before a connector starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IngestorCapabilities {
    reads_headers: bool,
    supports_quiesce: bool,
    instances: NonZeroU64,
    acknowledgement: IngestorAcknowledgementSupport,
    position_class: PositionClass,
}

impl IngestorCapabilities {
    pub fn new(
        reads_headers: bool,
        supports_quiesce: bool,
        instances: NonZeroU64,
        acknowledgement: IngestorAcknowledgementSupport,
        position_class: PositionClass,
    ) -> Self {
        Self {
            reads_headers,
            supports_quiesce,
            instances,
            acknowledgement,
            position_class,
        }
    }

    pub fn reads_headers(self) -> bool {
        self.reads_headers
    }

    pub fn supports_quiesce(self) -> bool {
        self.supports_quiesce
    }

    pub fn instances(self) -> NonZeroU64 {
        self.instances
    }

    pub fn acknowledgement(self) -> IngestorAcknowledgementSupport {
        self.acknowledgement
    }

    /// What the ingestor's positions mean once the connection that delivered them is gone, as its
    /// entity declares.
    ///
    /// The host reads it to decide, once, what to do with an acknowledgement or a rejection a
    /// broker ingestor could not complete:
    ///
    /// - [`PositionClass::Replayable`]: the host suspends and resumes the ingestor, then retries the
    ///   same rejection before it reads another batch. The retried rejection never depends on a
    ///   poll, because the ingestor can seek to its positions on any connection.
    /// - [`PositionClass::BrokerRedelivered`]: the host suspends and resumes the ingestor, then
    ///   discards the pending positions and counts them as transport redeliveries. The broker
    ///   redelivers every delivery the lost connection did not acknowledge, so nothing is retried
    ///   against a connection that no longer exists. An acknowledgement that was in flight when
    ///   the connection died is treated the same way, so delivery is at least once.
    /// - [`PositionClass::None`]: nothing is pending, so the host keeps no position and reads
    ///   again after its retry delay.
    pub fn position_class(self) -> PositionClass {
        self.position_class
    }
}

/// Host-owned policy for grouping messages and waiting on their acknowledgement trees.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestorAckPolicy {
    None,
    Sequential {
        timeout: Duration,
        retry: ParsedRetryPolicy,
    },
    Parallel {
        max_in_flight: NonZeroUsize,
        batch_timeout: Duration,
        timeout: Duration,
        retry: ParsedRetryPolicy,
    },
}

impl IngestorAckPolicy {
    pub fn support(self) -> IngestorAcknowledgementSupport {
        match self {
            Self::None => IngestorAcknowledgementSupport::None,
            Self::Sequential { .. } => IngestorAcknowledgementSupport::Sequential,
            Self::Parallel { .. } => IngestorAcknowledgementSupport::Parallel,
        }
    }
}

/// The complete host and connector plan for one ingestor node.
pub struct IngestorPlan<P> {
    pub connector: P,
    pub capabilities: IngestorCapabilities,
    pub acknowledgement: IngestorAckPolicy,
}

/// How many messages the host asks a connector to poll together.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IngestorBatchRequest {
    /// The most messages the read takes from its transport: the room the delivery mode's window
    /// leaves, lowered to the host's [read budget](IngestorReadBudget) where a `RATE LIMIT`
    /// allowance admits fewer now. A read never takes more, so an on-demand transport keeps every
    /// message the allowance could not admit yet, and a gathering read stops once it holds this
    /// many.
    pub max_messages: NonZeroUsize,
    pub batch_timeout: Option<Duration>,
}

/// How much the host's next read may take from its transport, by the `RATE LIMIT` allowance of
/// the execution unit it reads for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestorReadBudget {
    /// The read may take up to this many messages.
    Take(NonZeroUsize),
    /// The allowance admits no payload before this instant, so the host takes nothing until then.
    WaitUntil(Instant),
}

/// One ingestor poll result.
pub enum IngestorBatch<M> {
    Messages(Vec<M>),
    /// The read ended early because the host cancelled it. `gathered` holds every message the
    /// ingestor had already taken from its transport for this batch, possibly none, and the host
    /// takes them in before it acts on what made it cancel.
    Interrupted {
        gathered: Vec<M>,
    },
    /// The read took `payloads` payloads from its transport that exceed the size bound of the
    /// ingestor's client, and dropped each of them alone, leaving the transport's next payload
    /// intact. The host counts them and reads again at once.
    Oversized {
        payloads: NonZeroUsize,
    },
    /// The connector permanently settled one oversized delivery. The host counts it and reports it,
    /// as a failure that names no row, before reading again.
    OversizedRejection(Report<IngestorError>),
    ResumeRequired,
    Closed,
}

/// The host's request that a read in flight end and return what it already took.
///
/// The host hands one to each [`BrokerIngestorConnector::next_batch`] and cancels it when a quiesce
/// change or a stop needs its loop back while the read waits. It never drops a read in flight:
/// after cancelling it keeps awaiting the read, takes in what the read returns, and only then acts
/// on the change or the stop.
#[derive(Debug, Default)]
pub struct IngestorReadCancellation {
    token: CancellationToken,
}

impl IngestorReadCancellation {
    pub fn new() -> Self {
        Self::default()
    }

    /// Asks the read to end. Only the host that started the read cancels it.
    pub fn cancel(&self) {
        self.token.cancel();
    }

    pub fn is_cancelled(&self) -> bool {
        self.token.is_cancelled()
    }

    /// Resolves once the host has cancelled the read.
    pub async fn cancelled(&self) {
        self.token.cancelled().await;
    }

    /// Waits for `read` unless the host cancels first, which returns `None`.
    ///
    /// A read that is ready completes even after the host cancelled, so a message its transport
    /// already delivered is taken rather than left behind. A read still waiting when the host
    /// cancels is dropped, and anything it holds is dropped with it, so an ingestor passes only a read
    /// that holds nothing it took from its transport while it waits.
    pub async fn unless_cancelled<F>(&self, read: F) -> Option<F::Output>
    where
        F: Future,
    {
        nervix_primitives::select! {
            biased;
            output = read => Some(output),
            () = self.token.cancelled() => None,
        }
    }
}

/// A ingestor message whose transport values remain owned by its connector.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "connector host drives this contract for admitted records, polls, commits or \
                  acknowledgements"
    )
)]
pub trait IngestorMessage: Send {
    type Position: Clone + Debug + Send + Sync + 'static;

    fn payload(&self) -> &[u8];
    fn position(&self) -> &Self::Position;
    fn headers(&self) -> &dyn IngestMessageHeaders;
    fn metadata(&self) -> IngestMetadataRow<'_>;
}

/// Whether a resumed ingestor is ready to poll, or waits for a fact only its host knows, such as
/// the partitions the cluster commits for it.
#[derive(Debug)]
pub enum IngestorResume {
    Ready,
    /// The ingestor waits on the registration it took before it read the fact it waits for. The
    /// host resumes it again when that announcement arrives or its quiesce control changes, and
    /// not at all once it stops; no timer resumes it.
    Waiting {
        until: HostAnnouncement,
    },
}

/// Why a connector could not complete an ingestor operation.
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "the ingestor reports a typed transport failure or the rejection of one decoded \
                  message"
    )
)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum IngestorError {
    #[error("failed to open {connector} ingestor")]
    Open { connector: &'static str },
    #[error("failed to read from {connector} ingestor")]
    Read { connector: &'static str },
    /// A message a poll read that the connector could not decode into a payload, such as a sample
    /// whose value is not a number.
    #[error("{connector} ingestor could not decode one message it read")]
    Decode { connector: &'static str },
    #[error("{connector} ingestor skipped one oversized message")]
    Oversized { connector: &'static str },
    #[error("failed to acknowledge {connector} ingestor positions")]
    Acknowledge { connector: &'static str },
    #[error("failed to reject {connector} ingestor positions")]
    Reject { connector: &'static str },
    #[error("failed to return {connector} ingestor positions")]
    Return { connector: &'static str },
    #[error("failed to suspend {connector} ingestor")]
    Suspend { connector: &'static str },
    #[error("failed to resume {connector} ingestor")]
    Resume { connector: &'static str },
    /// A read found no transport to read from, so the host takes it up again before the next one.
    #[error("the {connector} ingestor lost its transport and has to take it up again")]
    ResumeRequired { connector: &'static str },
    #[error("failed to close {connector} ingestor")]
    Close { connector: &'static str },
    /// The external setup prevents this operation. The report retains the typed cause.
    #[error("the external setup for the {connector} ingestor prevents this operation")]
    Misconfigured { connector: &'static str },
    /// The outside system refused a poll for good, as the statement says of its answer. The
    /// report retains the typed cause.
    #[error("the source of the {connector} ingestor refused its poll")]
    Refused { connector: &'static str },
    /// The outside system answered a poll, but the statement's arms read the answer's body to judge
    /// it, and that body is larger than the ingestor reads or not in the format the statement
    /// declares. The report retains the typed cause.
    #[error("the {connector} ingestor cannot read the answer its arms judge")]
    Unjudged { connector: &'static str },
}

impl IngestorError {
    pub fn outcome(&self) -> ConnectorOutcome {
        match self {
            Self::Decode { .. }
            | Self::Oversized { .. }
            | Self::Refused { .. }
            | Self::Unjudged { .. } => ConnectorOutcome::RecordRejection,
            Self::Misconfigured { .. } => ConnectorOutcome::Misconfiguration,
            Self::Open { .. }
            | Self::Read { .. }
            | Self::Acknowledge { .. }
            | Self::Reject { .. }
            | Self::Return { .. }
            | Self::Suspend { .. }
            | Self::Resume { .. }
            | Self::ResumeRequired { .. }
            | Self::Close { .. } => ConnectorOutcome::Transient,
        }
    }
}

pub type IngestorResult<T> = Result<T, Report<IngestorError>>;

/// Lifecycle operations common to every ingestor family.
#[async_trait]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "connector host drives this contract for admitted records, polls, commits or \
                  acknowledgements"
    )
)]
pub trait IngestorConnector:
    nervix_connector_declarations::ConnectorDeclarations + Send + Sized + 'static
{
    /// The vocabulary entity implemented by this concrete connector.
    const KIND: nervix_models::IngestorEntityKind;

    type Plan: Send + Sync;

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "the host installs one driver before admitting ingestor work"
        )
    )]
    /// Opens the instance `instance_index` from its prepared plan and reaches its node through
    /// `host`. The connector can move the parts it keeps into the instance.
    fn open(
        plan: Self::Plan,
        host: &IngestorHost,
        instance_index: u64,
    ) -> impl Future<Output = IngestorResult<Self>> + Send;

    fn needs_resume(&mut self) -> bool {
        false
    }

    async fn suspend(&mut self) -> IngestorResult<()> {
        Ok(())
    }

    /// Acquires or repairs the transport, with the same `host` the instance was opened with.
    async fn resume(&mut self, _host: &IngestorHost) -> IngestorResult<IngestorResume> {
        Ok(IngestorResume::Ready)
    }

    /// Checks an operator-provisioned entity after resume with a bounded, read-only request.
    /// Return `None` when the ingestor performs no separate verification.
    fn verify_entity<'a>(&'a mut self, _host: &'a IngestorHost) -> Option<EntityVerification<'a>> {
        None
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "the host ends the exact ingestor lifetime after intake has stopped"
        )
    )]
    async fn close(&mut self) -> IngestorResult<()> {
        Ok(())
    }
}

/// The transport boundary at which an ingestor can settle graph outcomes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestorSettlement {
    /// Positions share a commit or acknowledgement boundary, so the host settles their batch.
    Batch,
    /// Every position has its own acknowledgement and rejection, independent of its siblings.
    Individual,
}

/// Services a transport session while the host holds the ingestor's loop: while its read
/// allowance is spent, and while a step of the host waits, such as the intake of what the ingestor
/// read, the replay of what a pause kept, or a flush.
#[async_trait]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the host drives the transport while it holds the ingestor's loop"
    )
)]
pub trait IngestorReadHold: Send {
    /// Drives only session control, without taking a record. The host stops polling this future
    /// when its hold ends: at `until` for a read allowance that returns then, or, for a step of the
    /// host, which has no deadline (`None`), once the step ended. A lifecycle change also
    /// interrupts the wait, and the driver ends it by reporting a failure. Dropping the future must
    /// leave an explicit stop, suspend or next read usable.
    async fn maintain(&mut self, until: Option<Instant>) -> Report<IngestorError>;
}

/// How a broker ingestor leaves its subscription when suspending.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestorSuspendDrain {
    /// Unsubscribe and drain an ephemeral or unacknowledged subscription, while keeping a
    /// persistent broker session subscribed so the broker retains undelivered messages while
    /// this instance is suspended.
    PreservePersistentSession,
    /// Unsubscribe and drain even a persistent broker session (for example, an instance departing
    /// because an `ALTER` lowered `INSTANCES`, or an overlap handover retiring a previous client
    /// identity).
    LeaveSubscription,
}

/// Broker operations the host drives between ingestor lifecycle transitions.
#[async_trait]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "connector host drives this contract for admitted records, polls, commits or \
                  acknowledgements"
    )
)]
pub trait BrokerIngestorConnector: IngestorConnector {
    type Message: IngestorMessage<Position = Self::Position>;
    type Position: Clone + Debug + Send + Sync + 'static;

    /// Whether one graph outcome settles a batch or only its own position.
    const SETTLEMENT: IngestorSettlement = IngestorSettlement::Batch;

    /// Session control the host may need to drive while it holds the loop, during an allowance
    /// hold or while a step of the host waits, for example for a data-path permit or for the relay
    /// a route writes into. A transport that stays usable without it has no work during the hold.
    fn hold_maintenance(&mut self) -> Option<&mut dyn IngestorReadHold> {
        None
    }

    /// Unsubscribes from the broker and returns any messages the broker had already pushed before
    /// the unsubscribe took effect, leaving the connection usable for acknowledging those messages
    /// until [`IngestorConnector::suspend`] runs.
    ///
    /// Connectors that do not need an explicit broker unsubscribe-and-drain keep the default and
    /// return no extra messages.
    async fn drain_before_suspend(
        &mut self,
        _mode: IngestorSuspendDrain,
    ) -> IngestorResult<Vec<Self::Message>> {
        Ok(Vec::new())
    }

    /// Reads the next batch, up to `request.max_messages`.
    ///
    /// The host awaits every read to completion, so a read never loses what it took from its
    /// transport to a dropped future. Once the host cancels `cancellation`, the read ends as soon
    /// as it can and returns [`IngestorBatch::Interrupted`] with every message it had already taken.
    /// A ingestor that gathers several messages observes the cancellation between its transport
    /// reads, and a read it cannot interrupt without losing what that read returns completes
    /// within its own bounded wait first.
    ///
    /// `host` is the handle the instance was opened with, handed to every read.
    async fn next_batch(
        &mut self,
        host: &IngestorHost,
        request: IngestorBatchRequest,
        cancellation: &IngestorReadCancellation,
    ) -> IngestorResult<IngestorBatch<Self::Message>>;

    /// Settles `positions` as processed on the transport.
    ///
    /// Returns once the transport has confirmed them as far as the ingestor's entity declares in its
    /// [`AcknowledgementConfirmation`](nervix_models::AcknowledgementConfirmation): the broker
    /// answered the acknowledgement or the commit, or, where the protocol has no answer, the
    /// acknowledgement was written to the connection. A ingestor that returns before that declares
    /// so rather than reporting a confirmation it did not get. A confirmation that fails returns
    /// [`IngestorError::Acknowledge`]: the host shows it as the ingestor's transient status and
    /// rejects the positions, which the ingestor's [`PositionClass`] then handles.
    ///
    /// Until this returns the host reports no progress for the positions: drains and ownership
    /// handoffs keep waiting for them, and the ingestor's transient status stays as it was.
    async fn acknowledge(&mut self, positions: &[Self::Position]) -> IngestorResult<()>;

    async fn reject(&mut self, positions: &[Self::Position]) -> IngestorResult<()>;

    /// Returns `positions` to the transport unconsumed because a `RATE LIMIT … PAUSE` clause
    /// stopped the batch before them.
    ///
    /// Unlike [`reject`](Self::reject), returning positions reports no failure, is not paced by
    /// `RETRY POLICY`, raises no error, and is not counted as a transport redelivery. The operation
    /// answers only once the transport has taken the positions back in the sense the entity
    /// declares, because the host's next read relies on it.
    async fn return_positions(&mut self, _positions: &[Self::Position]) -> IngestorResult<()> {
        Err(Report::new(IngestorError::Return {
            connector: Self::KIND.connector().keyword(),
        }))
    }
}

/// One owned message returned by a paced poll: its payload, its transport headers and the values
/// of the metadata fields its entity declares, in declared order.
pub struct IngestorPollMessage {
    pub payload: Vec<u8>,
    pub headers: RetainedIngestHeaders,
    pub metadata: RetainedIngestMetadata,
}

/// The one message of a paced poll whose payload is still arriving when the poll returns: its
/// transport headers, the values of the metadata fields its entity declares, in declared order,
/// and the payload's body, which the host reads to its end.
pub struct ArrivingPollMessage {
    pub headers: RetainedIngestHeaders,
    pub metadata: ArrivingIngestMetadata,
    pub body: Box<dyn IngestorPollBody>,
}

/// The body of a payload that arrives after its poll returned, read by the host as it arrives.
#[async_trait]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the host reads a polled payload's body for as long as it arrives"
    )
)]
pub trait IngestorPollBody: Send {
    /// The next bytes of the payload, or `None` once it ended.
    ///
    /// The wait for them is bounded by the deadline the entity declares for a silent peer, and
    /// only the time spent awaiting this counts: time the host spends between two calls, such as
    /// while its graph applies backpressure, never does. Dropping the future loses no bytes, so
    /// the host may stop awaiting it and call it again later. A failure ends the body: the
    /// transfer broke or its peer fell silent, and the bytes that had not arrived are lost.
    async fn next_bytes(&mut self) -> IngestorResult<Option<Bytes>>;
}

/// What one paced poll answered.
pub enum IngestorPollAnswer {
    /// Messages read whole, in the order the transport returned them.
    Messages(Vec<IngestorPollMessage>),
    /// One message whose payload is still arriving, for a codec that reads it as it arrives.
    Arriving(ArrivingPollMessage),
    /// An answer that refuses the poll for good, as the ingestor's statement says of it, or that
    /// the statement's arms cannot read. Polling again on schedule may be answered otherwise.
    Refused(RefusedPollAnswer),
}

/// A poll's answer that refuses the poll for good: the host offers it to the ingestor's own error
/// arms as an error of `class` carrying the answer's own `external_code`, with the answer's body as
/// `error.payload` where the connector could keep it, and takes in nothing of it.
pub struct RefusedPollAnswer {
    /// The class the statement gives the answer, `refused` or `destination_limit`; or, for an
    /// answer whose body the statement's arms cannot read, `limit` for one larger than the ingestor
    /// reads and `codec` for one not in the format the statement declares.
    pub class: nervix_models::RejectedErrorClass,
    /// What the outside system answered, under an [`IngestorError::Refused`] context, or why its
    /// answer cannot be read, under an [`IngestorError::Unjudged`] one.
    pub cause: Report<IngestorError>,
    /// The code the outside system answered with, such as an HTTP status.
    pub external_code: Option<nervix_models::ExternalErrorCode>,
    /// The answer's body, read whole within the ingestor's bound, or `None` where it was larger
    /// or could not be read.
    pub payload: Option<Vec<u8>>,
    pub headers: RetainedIngestHeaders,
    pub metadata: RetainedIngestMetadata,
}

impl IngestorPollAnswer {
    /// Whether the poll answered nothing to take in.
    pub fn is_empty(&self) -> bool {
        match self {
            Self::Messages(messages) => messages.is_empty(),
            Self::Arriving(_) => false,
            Self::Refused(_) => true,
        }
    }

    /// Whether the answer is still arriving, so the poll's outcome is known only once the host
    /// read it.
    pub fn arrives(&self) -> bool {
        match self {
            Self::Messages(_) | Self::Refused(_) => false,
            Self::Arriving(_) => true,
        }
    }
}

/// The result of one host-scheduled ingestor poll.
///
/// `undecodable` holds, for each message of the external response the connector could not decode
/// into a payload, the typed cause it refused the message with, under an
/// [`IngestorError::Decode`] context, while the other messages of the same response continue
/// through intake. Polling again would read the same message the same way, so the host consumes
/// each as a decode rejection offered to the ingestor's own error arms, never as a failed poll.
/// `dropped_header_values` counts header values the connector skipped because they were not
/// valid UTF-8, without discarding their message or treating the header as a record failure.
pub struct IngestorPoll {
    pub answer: IngestorPollAnswer,
    pub undecodable: Vec<Report<IngestorError>>,
    pub dropped_header_values: usize,
    pub observed_at: Timestamp,
}

/// A ingestor whose transport operation is scheduled by a host-owned domain cadence.
#[async_trait]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "connector host drives this contract for admitted records, polls, commits or \
                  acknowledgements"
    )
)]
pub trait PacedIngestorConnector: IngestorConnector {
    /// Performs the poll due at `scheduled_at`, with the `host` the instance was opened with.
    async fn poll(
        &mut self,
        host: &IngestorHost,
        scheduled_at: Timestamp,
    ) -> IngestorResult<IngestorPoll>;
}

/// One borrowed ingestor message crossing into host-owned decoding and dispatch.
pub struct IngestorIntakeMessage<'a> {
    pub payload: &'a [u8],
    pub metadata: IngestMetadataRow<'a>,
}

/// Why host-owned ingestor intake could not accept a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum IngestorIntakeError {
    #[error("failed to retain an ingestor batch during quiesce")]
    Retain,
    #[error("failed to dispatch an ingestor batch")]
    Dispatch,
    #[error("failed to flush an ingestor batch")]
    Flush,
    /// The `RATE LIMIT` allowance could not cost or admit the batch's payloads, because their
    /// measures could not be evaluated. No payload of the batch the allowance had not admitted was
    /// taken in.
    #[error("failed to admit an ingestor batch through its RATE LIMIT allowance")]
    RateLimit,
    /// The ingestor stopped with the batch in hand: a payload of it still waited for its
    /// `RATE LIMIT` allowance or to be decoded, or an enforced stop ended the intake wherever it
    /// was. The batch's positions stay unconfirmed, so its transport presents them again by its own
    /// redelivery contract.
    #[error("the ingestor stopped before it took its batch in")]
    Stopped,
}

impl IngestorIntakeError {
    /// Whether the intake ended because the ingestor stopped, which is no failure to report.
    pub fn stopped(&self) -> bool {
        match self {
            Self::Stopped => true,
            Self::Retain | Self::Dispatch | Self::Flush | Self::RateLimit => false,
        }
    }
}

pub type IngestorIntakeResult<T> = Result<T, Report<IngestorIntakeError>>;

/// How one host-owned acknowledgement wait ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IngestorAcknowledgementOutcome {
    /// The graph acknowledged every message of the batch.
    Acknowledged,
    /// The graph failed an acknowledgement tree of the batch. `reason` is what the tree's failing
    /// share gave, which the host reports in its event.
    Failed { reason: String },
    /// An acknowledgement tree of the batch reported no progress for `silence`, the ingestor's
    /// `ACK TIMEOUT`. The expiry ended the wait without resolving the tree.
    TimedOut { silence: Duration },
    /// The host stopped before every tree of the batch resolved.
    Shutdown,
}

/// A transport operation that settles positions an ingestor read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::AsRefStr, strum::EnumIter)]
#[strum(serialize_all = "snake_case")]
pub enum IngestorSettlementOperation {
    /// [`BrokerIngestorConnector::acknowledge`].
    Acknowledge,
    /// [`BrokerIngestorConnector::reject`].
    Reject,
}

/// Whether one transport settlement succeeded.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::AsRefStr, strum::EnumIter)]
#[strum(serialize_all = "snake_case")]
pub enum IngestorSettlementOutcome {
    Succeeded,
    Failed,
    Misconfigured,
}

impl<T> From<&IngestorResult<T>> for IngestorSettlementOutcome {
    fn from(settled: &IngestorResult<T>) -> Self {
        match settled {
            Ok(_) => Self::Succeeded,
            Err(error)
                if error.current_context().outcome() == ConnectorOutcome::Misconfiguration =>
            {
                Self::Misconfigured
            }
            Err(_) => Self::Failed,
        }
    }
}

/// What one completed resume of an ingestor's connector answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::AsRefStr, strum::EnumIter)]
#[strum(serialize_all = "snake_case")]
pub enum IngestorResumeOutcome {
    /// The connector is ready to read.
    Ready,
    /// The connector waits for a fact its host announces, such as the partitions the cluster
    /// commits for it, before it reads.
    Waiting,
    /// The resume failed.
    Failed,
    /// The external setup must change before the connector can resume.
    Misconfigured,
}

impl From<&IngestorResult<IngestorResume>> for IngestorResumeOutcome {
    fn from(resumed: &IngestorResult<IngestorResume>) -> Self {
        match resumed {
            Ok(IngestorResume::Ready) => Self::Ready,
            Ok(IngestorResume::Waiting { .. }) => Self::Waiting,
            Err(error)
                if error.current_context().outcome() == ConnectorOutcome::Misconfiguration =>
            {
                Self::Misconfigured
            }
            Err(_) => Self::Failed,
        }
    }
}

/// Why the host suspended an ingestor's ready connector.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::AsRefStr, strum::EnumIter)]
#[strum(serialize_all = "snake_case")]
pub enum IngestorSuspendCause {
    /// A quiesce suspended the ingestor's intake.
    Quiesce,
    /// A read failed and left the connector needing a resume.
    ReadFailure,
    /// A rejection failed, so the transport is reopened before the same positions are read again.
    Rejection,
}

/// The host implementation behind an opaque batch acknowledgement.
#[async_trait]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "connector host drives this contract for admitted records, polls, commits or \
                  acknowledgements"
    )
)]
pub trait IngestorBatchAcknowledgementServices: Send + 'static {
    /// Waits until every message of the batch has been acknowledged through the graph, until one
    /// of them failed, or until the host stops. `timeout` bounds how long the acknowledgement of
    /// one message may stay silent.
    async fn wait(&mut self, timeout: Duration) -> IngestorAcknowledgementOutcome;
}

/// The acknowledgement the host returns for one acknowledged intake batch.
///
/// The host counts the batch's work as outstanding, which drains and ownership handoffs wait for,
/// until this handle drops, also once its wait has returned. The loop therefore keeps it until the
/// ingestor has confirmed or rejected the batch's positions on its transport.
pub struct IngestorBatchAcknowledgement {
    services: Box<dyn IngestorBatchAcknowledgementServices>,
}

impl IngestorBatchAcknowledgement {
    pub fn new(services: impl IngestorBatchAcknowledgementServices) -> Self {
        Self {
            services: Box::new(services),
        }
    }

    pub async fn wait(&mut self, timeout: Duration) -> IngestorAcknowledgementOutcome {
        self.services.wait(timeout).await
    }
}

/// Where the loop reports what became of its transport while a step of the host has the host.
///
/// An intake, a replay or a flush borrows the whole host for as long as it waits, and the loop
/// services the transport beside it.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the loop reports each failed service of a transport it holds back"
    )
)]
pub trait IngestorTransportReports: Send + Sync + 'static {
    /// Publishes `error`, which a service of the held transport ended with, as the ingestor's
    /// transient status with the wait before the next service, and reports it as an error event.
    fn record_failed_service(&self, error: &Report<IngestorError>, retry_after: Duration);
}

/// What a stop-and-return intake did with one batch read from a returning transport.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IngestorRateLimitSplit {
    /// How many leading messages (accepted and skipped) were consumed and must be settled on the
    /// transport. Every message at or after this index must be returned unconsumed via
    /// [`BrokerIngestorConnector::return_positions`].
    pub consumed: usize,
    /// When a `PAUSE` clause stopped the batch, the instant the limiter gave for the first
    /// returned message.
    pub pause_until: Option<Instant>,
}

/// What an acknowledged stop-and-return intake produced.
pub struct SplitAcknowledgedIntake {
    pub split: IngestorRateLimitSplit,
    /// Present whenever at least one message in the consumed prefix needs acknowledgement
    /// settlement; absent when `split.consumed == 0`.
    pub acknowledgement: Option<IngestorBatchAcknowledgement>,
}

/// What an individual acknowledged stop-and-return intake produced for one consumed message.
pub enum IndividualIntakeOutcome {
    Acknowledged(IngestorBatchAcknowledgement),
    IntakeRefused,
    Stopped,
}

/// What an individual acknowledged stop-and-return intake produced.
pub struct SplitIndividualIntake {
    pub split: IngestorRateLimitSplit,
    /// One entry per consumed message in `0..split.consumed`, in read order.
    pub outcomes: Vec<IndividualIntakeOutcome>,
}

/// Every runtime service the host's own loop drives one ingestor instance through.
#[async_trait]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "connector host drives this contract for admitted records, polls, commits or \
                  acknowledgements"
    )
)]
pub trait IngestorLoopServices: Send + 'static {
    /// The handle through which this instance's connector reaches its node. The loop takes it
    /// once when it starts and hands it to every resume and read it drives.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "the loop takes its connector's handle once when it starts"
        )
    )]
    fn connector_host(&self) -> IngestorHost;
    /// Where the loop reports a failed service of the transport it holds back while a step of this
    /// host waits. The loop takes it once when it starts.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "the loop takes the reports of its transport's service once when it starts"
        )
    )]
    fn transport_reports(&self) -> Box<dyn IngestorTransportReports>;
    /// Observes one completed broker read or host-interrupted read, without changing its outcome.
    fn record_read(&self, outcome: IngestorReadOutcome);
    /// Counts raw transport payloads before decoding or graph admission, never internal replay.
    fn record_read_payloads(&self, payloads: usize, bytes: u64);
    /// Takes in a batch whose positions nothing downstream acknowledges.
    async fn intake_unacknowledged(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
    ) -> IngestorIntakeResult<()>;

    /// Takes in a batch whose positions the ingestor settles once every message has been
    /// acknowledged through the graph, and returns the acknowledgement the loop waits on.
    async fn intake_acknowledged(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
    ) -> IngestorIntakeResult<IngestorBatchAcknowledgement>;

    /// Takes in an unacknowledged batch on a returning transport, stopping at the first `PAUSE`
    /// refusal so only `0..consumed` are taken in and `consumed..` return to the transport.
    async fn intake_unacknowledged_splitting(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
    ) -> IngestorIntakeResult<IngestorRateLimitSplit> {
        let consumed = messages.len();
        self.intake_unacknowledged(messages).await?;
        Ok(IngestorRateLimitSplit {
            consumed,
            pause_until: None,
        })
    }

    /// Takes in an acknowledged batch on a returning transport, stopping at the first `PAUSE`
    /// refusal so only `0..consumed` are taken in and settled while `consumed..` return to the
    /// transport.
    async fn intake_acknowledged_splitting(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
    ) -> IngestorIntakeResult<SplitAcknowledgedIntake> {
        let consumed = messages.len();
        let acknowledgement = self.intake_acknowledged(messages).await?;
        Ok(SplitAcknowledgedIntake {
            split: IngestorRateLimitSplit {
                consumed,
                pause_until: None,
            },
            acknowledgement: Some(acknowledgement),
        })
    }

    /// Takes in an independently settled acknowledged batch on a returning transport, stopping at
    /// the first `PAUSE` refusal so each message in `0..consumed` gets its own settlement outcome
    /// while `consumed..` return to the transport.
    async fn intake_acknowledged_individual_splitting(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
    ) -> IngestorIntakeResult<SplitIndividualIntake> {
        let consumed = messages.len();
        let mut outcomes = Vec::with_capacity(consumed);
        for (index, message) in messages.into_iter().enumerate() {
            nervix_primitives::task::consume_budget().await;
            match self.intake_acknowledged(vec![message]).await {
                Ok(acknowledgement) => {
                    outcomes.push(IndividualIntakeOutcome::Acknowledged(acknowledgement));
                }
                Err(error) if error.current_context().stopped() => {
                    for _ in index..consumed {
                        outcomes.push(IndividualIntakeOutcome::Stopped);
                    }
                    break;
                }
                Err(error) => {
                    self.report_error(format!("{error:#}"));
                    outcomes.push(IndividualIntakeOutcome::IntakeRefused);
                }
            }
        }
        Ok(SplitIndividualIntake {
            split: IngestorRateLimitSplit {
                consumed,
                pause_until: None,
            },
            outcomes,
        })
    }

    async fn flush(&mut self) -> IngestorIntakeResult<()>;
    async fn replay_buffered(&mut self) -> IngestorIntakeResult<bool>;
    /// When the open ingest group is due for a flush, absent while it holds no row. A quiesced host
    /// answers with the present instant, because what quiesced it waits for the group's rows.
    fn next_flush(&self) -> Option<Instant>;
    fn should_suspend_intake(&self) -> bool;
    /// How this ingestor should leave its broker subscription when suspending.
    fn suspend_drain_mode(&self) -> IngestorSuspendDrain {
        IngestorSuspendDrain::PreservePersistentSession
    }
    /// Marks that the connector holds an active broker subscription that must be unsubscribed and
    /// drained before suspension finishes admitting.
    fn mark_subscription_active(&mut self) {}
    /// Marks that the connector no longer holds an active broker subscription.
    fn mark_subscription_inactive(&mut self) {}
    /// Begins the loop's next read and answers whether the loop may ask its transport. The loop
    /// calls it right before each read, because whoever suspends the ingestor waits for every read
    /// that began before, and none begins after.
    fn begin_read(&mut self) -> bool {
        !self.should_suspend_intake()
    }
    /// Ends the read that [began](Self::begin_read), once the host took in everything it returned,
    /// or at once when it returned nothing to take in. Whoever suspended the ingestor waits until
    /// then, so the loop ends a read before it waits for anything else.
    fn end_read(&mut self) {}
    async fn wait_for_quiesce_change(&mut self);
    async fn wait_until_not_suspended(&mut self);
    async fn wait_until_active(&mut self) -> bool;
    fn mark_ready(&self);
    fn mark_unready(&self);
    fn record_transport_failure(&self, error: &Report<IngestorError>, retry_after: Duration);
    fn clear_transient_error(&self);
    fn report_error(&self, message: String);
    /// Observes how one acknowledgement wait ended, before the loop confirms or rejects its
    /// positions, and reports a failed or timed-out tree as an event that names which it was.
    fn record_acknowledgement(&self, outcome: &IngestorAcknowledgementOutcome);
    /// Observes one completed transport acknowledgement or rejection and how long it took.
    fn record_transport_settlement(
        &self,
        operation: IngestorSettlementOperation,
        outcome: IngestorSettlementOutcome,
        elapsed: Duration,
    );
    /// Observes one completed resume of the ingestor's connector.
    fn record_resume(&self, outcome: IngestorResumeOutcome);
    /// Observes one suspension of the ingestor's ready connector.
    fn record_suspend(&self, cause: IngestorSuspendCause);
    /// Counts positions the host discarded after a reconnect because the broker redelivers them.
    fn record_transport_redeliveries(&self, positions: usize);
    /// Counts payloads the ingestor dropped because they exceed the size bound of its client.
    fn record_oversized_payloads(&self, payloads: NonZeroUsize);
    /// Reports a broker delivery the connector settled as permanently over its size limit.
    fn report_oversized_rejection(&self, error: &Report<IngestorError>) {
        self.report_error(format!("{error:#}"));
    }
    /// Reports that the ingestor stopped before its transport confirmed `positions` it had read,
    /// which the transport presents again by its own redelivery contract.
    fn record_unconfirmed_stop(&self, positions: usize);
    /// The budget of the next read, given the `window` of messages its delivery mode leaves room
    /// for. A host whose ingestor writes no `RATE LIMIT` lets the read take the whole window.
    fn read_budget(&mut self, window: NonZeroUsize) -> IngestorReadBudget {
        IngestorReadBudget::Take(window)
    }
    /// Counts one hold of the transport for the `RATE LIMIT` allowance as it starts, so a long
    /// hold is visible while it lasts.
    fn record_rate_limit_hold_started(&self) {}
    /// Observes how long one hold of the transport for the allowance lasted, once it ended.
    fn record_rate_limit_hold_ended(&self, _held: Duration) {}
    /// Counts messages that a `RATE LIMIT … PAUSE` clause returned unconsumed to the transport.
    fn record_rate_limit_returned(&self, _messages: usize) {}
}

/// Task-local host services an ingestor loop drives without exposing a runtime type.
pub struct IngestorLoopHost {
    services: Box<dyn IngestorLoopServices>,
}

/// The bounded observation of one transport read or scheduled poll.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::AsRefStr, strum::EnumIter)]
#[strum(serialize_all = "snake_case")]
pub enum IngestorReadOutcome {
    Delivered,
    Empty,
    Failed,
    Interrupted,
}

impl IngestorLoopHost {
    /// The handle through which this instance's connector reaches its node, which the loop takes
    /// once when it starts.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "the loop takes its connector's handle once when it starts"
        )
    )]
    pub fn connector_host(&self) -> IngestorHost {
        self.services.connector_host()
    }

    /// Where the loop reports a failed service of the transport it holds back while a step of the
    /// host waits, which the loop takes once when it starts.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "the loop takes the reports of its transport's service once when it starts"
        )
    )]
    pub fn transport_reports(&self) -> Box<dyn IngestorTransportReports> {
        self.services.transport_reports()
    }

    pub fn record_read(&self, outcome: IngestorReadOutcome) {
        self.services.record_read(outcome);
    }

    pub fn record_read_payloads(&self, payloads: usize, bytes: u64) {
        self.services.record_read_payloads(payloads, bytes);
    }

    pub fn new(services: impl IngestorLoopServices) -> Self {
        Self {
            services: Box::new(services),
        }
    }

    pub async fn intake_unacknowledged(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
    ) -> IngestorIntakeResult<()> {
        self.services.intake_unacknowledged(messages).await
    }

    pub async fn intake_acknowledged(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
    ) -> IngestorIntakeResult<IngestorBatchAcknowledgement> {
        self.services.intake_acknowledged(messages).await
    }

    pub async fn intake_unacknowledged_splitting(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
    ) -> IngestorIntakeResult<IngestorRateLimitSplit> {
        self.services
            .intake_unacknowledged_splitting(messages)
            .await
    }

    pub async fn intake_acknowledged_splitting(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
    ) -> IngestorIntakeResult<SplitAcknowledgedIntake> {
        self.services.intake_acknowledged_splitting(messages).await
    }

    pub async fn intake_acknowledged_individual_splitting(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
    ) -> IngestorIntakeResult<SplitIndividualIntake> {
        self.services
            .intake_acknowledged_individual_splitting(messages)
            .await
    }

    pub async fn flush(&mut self) -> IngestorIntakeResult<()> {
        self.services.flush().await
    }

    pub async fn replay_buffered(&mut self) -> IngestorIntakeResult<bool> {
        self.services.replay_buffered().await
    }

    pub fn next_flush(&self) -> Option<Instant> {
        self.services.next_flush()
    }

    pub fn should_suspend_intake(&self) -> bool {
        self.services.should_suspend_intake()
    }

    pub fn suspend_drain_mode(&self) -> IngestorSuspendDrain {
        self.services.suspend_drain_mode()
    }

    pub fn mark_subscription_active(&mut self) {
        self.services.mark_subscription_active();
    }

    pub fn mark_subscription_inactive(&mut self) {
        self.services.mark_subscription_inactive();
    }

    pub fn begin_read(&mut self) -> bool {
        self.services.begin_read()
    }

    pub fn end_read(&mut self) {
        self.services.end_read();
    }

    pub async fn wait_for_quiesce_change(&mut self) {
        self.services.wait_for_quiesce_change().await;
    }

    pub async fn wait_until_not_suspended(&mut self) {
        self.services.wait_until_not_suspended().await;
    }

    pub async fn wait_until_active(&mut self) -> bool {
        self.services.wait_until_active().await
    }

    pub fn mark_ready(&self) {
        self.services.mark_ready();
    }

    pub fn mark_unready(&self) {
        self.services.mark_unready();
    }

    pub fn record_transport_failure(&self, error: &Report<IngestorError>, retry_after: Duration) {
        self.services.record_transport_failure(error, retry_after);
    }

    pub fn clear_transient_error(&self) {
        self.services.clear_transient_error();
    }

    pub fn report_error(&self, message: String) {
        self.services.report_error(message);
    }

    pub fn record_acknowledgement(&self, outcome: &IngestorAcknowledgementOutcome) {
        self.services.record_acknowledgement(outcome);
    }

    pub fn record_transport_settlement(
        &self,
        operation: IngestorSettlementOperation,
        outcome: IngestorSettlementOutcome,
        elapsed: Duration,
    ) {
        self.services
            .record_transport_settlement(operation, outcome, elapsed);
    }

    pub fn record_resume(&self, outcome: IngestorResumeOutcome) {
        self.services.record_resume(outcome);
    }

    pub fn record_suspend(&self, cause: IngestorSuspendCause) {
        self.services.record_suspend(cause);
    }

    pub fn record_transport_redeliveries(&self, positions: usize) {
        self.services.record_transport_redeliveries(positions);
    }

    pub fn record_oversized_payloads(&self, payloads: NonZeroUsize) {
        self.services.record_oversized_payloads(payloads);
    }

    pub fn report_oversized_rejection(&self, error: &Report<IngestorError>) {
        self.services.report_oversized_rejection(error);
    }

    pub fn read_budget(&mut self, window: NonZeroUsize) -> IngestorReadBudget {
        self.services.read_budget(window)
    }

    pub fn record_rate_limit_hold_started(&self) {
        self.services.record_rate_limit_hold_started();
    }

    pub fn record_rate_limit_hold_ended(&self, held: Duration) {
        self.services.record_rate_limit_hold_ended(held);
    }

    pub fn record_rate_limit_returned(&self, messages: usize) {
        self.services.record_rate_limit_returned(messages);
    }

    pub fn record_unconfirmed_stop(&self, positions: usize) {
        self.services.record_unconfirmed_stop(positions);
    }
}

/// Every service a host hands one ingestor connector instance through its [`IngestorHost`].
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "a connector calls its retained host services from its reads, resumes and \
                  background transport tasks"
    )
)]
pub trait IngestorHostServices: crate::ConnectorEventProvider + Send + Sync + 'static {
    /// Publishes `reason` as the instance's transient status and when the connector tries again.
    fn record_transient_error(&self, reason: String, retry_after: Duration);
    /// Withdraws the instance's transient status.
    fn clear_transient_error(&self);
    /// Reports `message` as an error event of the ingestor.
    fn report_error(&self, message: String);
    /// The node's bounded executor.
    fn executor(&self) -> Executor;
    /// The line that counts what the connector holds in `buffer`, or `None` on a host that counts
    /// nothing.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a connector takes the line of each buffer it measures once, when it opens"
        )
    )]
    fn held_buffer_line(&self, _buffer: BufferName) -> Option<HeldLine> {
        None
    }
    /// The host observation for the topic-partition consumers this instance holds.
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "a connector resolves the tally as it opens")
    )]
    fn topic_partition_consumers(&self) -> Option<crate::BufferOwnerTally> {
        None
    }
    /// The node's resolver, or `None` on a node that runs without one.
    fn dns(&self) -> Option<DnsResolver>;
    /// The node's committed outward TLS policy.
    fn tls_policy(&self) -> OutwardTlsPolicy;
    /// The end of the host task that drives this exact instance.
    fn cancellation(&self) -> CancellationToken;
    /// The domain-owned offsets of this ingestor, for an entity that keeps its positions there.
    fn domain_offsets(&self) -> Option<DomainOffsets>;
    /// The retirement this instance owes the broker session it resumes, if it owes one.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a connector takes its instance's owed retirement once when it opens"
        )
    )]
    fn session_retirement(&self) -> Option<SessionRetirement>;
    /// The signaling protocol the host compiled for this ingestor, for an entity that names one,
    /// as the shared value its connector reads.
    fn signaling_protocol(&self) -> Option<&(dyn Any + Send + Sync)>;
    /// The address a listener of this node binds for the `configured` one.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a connector takes the address its listener binds once when it opens"
        )
    )]
    fn listener_bind_addr(&self, configured: SocketAddr) -> SocketAddr;
}

struct IngestorHostInner {
    services: Box<dyn IngestorHostServices>,
    client_receive_stop: crate::ClientReceiveStop,
}

/// The services a host hands one ingestor connector instance, without exposing a runtime type.
///
/// The host builds the handle for the exact unit before it opens the connector and hands it to
/// `open`, `resume` and every read, so a connector takes what it needs where it needs it and may
/// keep what it took for as long as its instance lives. The handle is the only way a connector
/// reaches its node: its plan carries configuration and no service. Every method hands over one
/// named service, and the code that calls it declares that service in a `nervix::host_services`
/// contract.
#[derive(Clone)]
#[cfg_attr(
    nervix_lint,
    nervix::value(
        host_handle,
        reason = "the handle an ingestor host gives the connector it drives"
    )
)]
pub struct IngestorHost {
    inner: Arc<IngestorHostInner>,
}

impl IngestorHost {
    pub fn new(services: impl IngestorHostServices) -> Self {
        Self {
            inner: Arc::new(IngestorHostInner {
                services: Box::new(services),
                client_receive_stop: crate::ClientReceiveStop::default(),
            }),
        }
    }

    /// Resolves one declared observation at connector construction.
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "resolves a declared event once before intake")
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::host_service(
            metrics,
            reason = "hands over the recorder of one event the ingestor's entity declares"
        )
    )]
    pub fn event_counter(
        &self,
        event: nervix_models::ConnectorEvent,
    ) -> error_stack::Result<crate::ConnectorEventCounter, crate::UndeclaredConnectorEvent> {
        self.inner.services.event_counter(event)
    }

    /// Publishes `reason` as this instance's transient status, and that the connector tries again
    /// after `retry_after`.
    #[cfg_attr(
        nervix_lint,
        nervix::host_service(status, reason = "publishes the instance's transient status")
    )]
    pub fn record_transient_error(&self, reason: String, retry_after: Duration) {
        self.inner
            .services
            .record_transient_error(reason, retry_after);
    }

    /// Withdraws this instance's transient status.
    #[cfg_attr(
        nervix_lint,
        nervix::host_service(status, reason = "withdraws the instance's transient status")
    )]
    pub fn clear_transient_error(&self) {
        self.inner.services.clear_transient_error();
    }

    /// Reports `message` as an error event of the ingestor.
    #[cfg_attr(
        nervix_lint,
        nervix::host_service(status, reason = "reports an error event of the ingestor")
    )]
    pub fn report_error(&self, message: String) {
        self.inner.services.report_error(message);
    }

    /// The node's bounded executor, through which a connector admits the synchronous work it does
    /// itself. A connector keeps the handle it is given for as long as it runs work through it.
    #[cfg_attr(
        nervix_lint,
        nervix::host_service(executor, reason = "hands over the node's bounded executor")
    )]
    pub fn executor(&self) -> Executor {
        self.inner.services.executor()
    }

    /// The line in which the connector counts what `buffer` holds, for the lifetime of this
    /// instance. The connector takes one for each buffer its entity declares as
    /// [`Measured`](nervix_models::BufferCounting::Measured), when it opens, so a report shows each
    /// of them by itself.
    #[cfg_attr(
        nervix_lint,
        nervix::host_service(executor, reason = "reports owned buffers through the node executor")
    )]
    pub fn held_buffer_line(&self, buffer: BufferName) -> Option<HeldLine> {
        self.inner.services.held_buffer_line(buffer)
    }

    /// A tally for a connector whose buffer owner is a topic-partition consumer.
    #[cfg_attr(
        nervix_lint,
        nervix::host_service(status, reason = "publishes the observed number of buffer owners")
    )]
    pub fn topic_partition_consumers(&self) -> Option<crate::BufferOwnerTally> {
        self.inner.services.topic_partition_consumers()
    }

    /// The node's resolver, through which a connector dials every host it names.
    #[cfg_attr(
        nervix_lint,
        nervix::host_service(dns, reason = "hands over the node's resolver")
    )]
    pub fn dns(&self) -> Result<DnsResolver, Report<HostServiceError>> {
        match self.inner.services.dns() {
            Some(dns) => Ok(dns),
            None => Err(Report::new(HostServiceError::DnsNotInstalled)),
        }
    }

    /// The node's committed outward TLS policy, which every TLS client a connector builds captures
    /// for its handshakes.
    #[cfg_attr(
        nervix_lint,
        nervix::host_service(
            tls_policy,
            reason = "hands over the node's committed outward TLS policy"
        )
    )]
    pub fn tls_policy(&self) -> OutwardTlsPolicy {
        self.inner.services.tls_policy()
    }

    /// A token cancelled once the host task that drives this exact instance has ended, so work a
    /// connector started beside its reads can end with it.
    #[cfg_attr(
        nervix_lint,
        nervix::host_service(
            cancellation,
            reason = "hands over the end of the host task that drives the instance"
        )
    )]
    pub fn cancellation(&self) -> CancellationToken {
        self.inner.services.cancellation()
    }

    /// Ends this instance on a terminal client failure and reports why its transport stopped.
    #[cfg_attr(
        nervix_lint,
        nervix::host_service(
            cancellation,
            reason = "a terminal client failure ends the instance at its host"
        )
    )]
    pub fn client_receive_stop(&self) -> crate::ClientReceiveStop {
        self.inner.client_receive_stop.clone()
    }

    /// The domain-owned offsets of this ingestor, which an entity that keeps its positions in its
    /// domain reads, replaces and commits through.
    #[cfg_attr(
        nervix_lint,
        nervix::host_service(
            domain_offsets,
            reason = "hands over the domain-owned offsets the host keeps for the ingestor"
        )
    )]
    pub fn domain_offsets(&self) -> Result<DomainOffsets, Report<HostServiceError>> {
        match self.inner.services.domain_offsets() {
            Some(offsets) => Ok(offsets),
            None => Err(Report::new(HostServiceError::DomainOffsetsNotKept)),
        }
    }

    /// The retirement this instance owes the broker session it resumes before it subscribes, or
    /// `None` when it owes none. A connector whose sessions outlive its connections takes it once
    /// when it opens and keeps it until it recorded the retirement.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a connector takes its instance's owed retirement once when it opens"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::host_service(
            session_retirement,
            reason = "hands over the retirement the instance owes its broker session"
        )
    )]
    pub fn session_retirement(&self) -> Option<SessionRetirement> {
        self.inner.services.session_retirement()
    }

    /// The signaling protocol the host compiled for this ingestor, as the shared value `P` its
    /// connector reads, or `None` for an ingestor that names no protocol.
    #[cfg_attr(
        nervix_lint,
        nervix::host_service(
            signaling,
            reason = "hands over the signaling protocol the host compiled for the ingestor"
        )
    )]
    pub fn signaling_protocol<P: Any + Clone>(
        &self,
    ) -> Result<Option<P>, Report<HostServiceError>> {
        let Some(compiled) = self.inner.services.signaling_protocol() else {
            return Ok(None);
        };
        match compiled.downcast_ref::<P>() {
            Some(protocol) => Ok(Some(protocol.clone())),
            None => Err(Report::new(
                HostServiceError::SignalingProtocolOfOtherConnector,
            )),
        }
    }

    /// The address a listener of this node binds for the `configured` one its client declares.
    ///
    /// A connector that binds a listener takes it once when it opens and binds it on every resume.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a connector takes the address its listener binds once when it opens"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::host_service(
            listener,
            reason = "hands over the address a listener of this node binds"
        )
    )]
    pub fn listener_bind_addr(&self, configured: SocketAddr) -> SocketAddr {
        self.inner.services.listener_bind_addr(configured)
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::{
        future::{self, poll_fn},
        pin::pin,
        task::Poll,
    };

    use super::*;

    #[nervix_primitives::test]
    async fn a_read_that_is_ready_completes_after_the_host_cancelled() {
        let cancellation = IngestorReadCancellation::new();
        cancellation.cancel();

        let output = cancellation.unless_cancelled(future::ready(7)).await;

        assert_eq!(output, Some(7));
        assert!(cancellation.is_cancelled());
    }

    #[nervix_primitives::test]
    async fn a_read_still_waiting_when_the_host_cancels_ends_without_output() {
        let cancellation = IngestorReadCancellation::new();
        let mut waiting = pin!(cancellation.unless_cancelled(future::pending::<u8>()));

        let first = poll_fn(|context| Poll::Ready(waiting.as_mut().poll(context))).await;
        assert!(
            first.is_pending(),
            "a read nobody cancelled keeps waiting for its transport"
        );
        assert!(!cancellation.is_cancelled());
        cancellation.cancel();

        assert_eq!(waiting.await, None);
    }
}
