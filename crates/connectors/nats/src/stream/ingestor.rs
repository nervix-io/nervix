//! The `NATS STREAM` ingestor: the durable pull consumers of JetStream.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The plan each instance opens from and the client's `timeout_ms` it reads when it
//!   opens. Looking the stream and the durable consumer up on every resume without ever creating
//!   either, the check that an operator provisioned a pull consumer that acknowledges each message
//!   explicitly, and the request limits the consumer sets. Which failures of that lookup and check
//!   are the setup's, by the outcomes the entity declares. Letting the pull go when the instance
//!   suspends or closes, borrowed message headers and demand-driven typed delivery metadata, and
//!   settling each delivery on its own through its pull.
//! - **Depends on.** The connector contract's broker ingestor, deadlines, entity verification and
//!   host handle, through which an instance takes the node's bounded executor; the `subject`
//!   module's ingestor connection and message headers; its `pull`; the crate's reading of its
//!   server's refusals; typed client configuration entries and vocabulary names; `error-stack`;
//!   the primitives boundary's channels and selection; and `async-nats`' JetStream API.
//! - **Must not know.** Runtime collectors, relays, branches, schedules, registry state, or Plexus.

#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "connector host supplies validated plans")
)]
#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::host_services(
        executor,
        cancellation,
        reason = "the NATS stream ingestor runs its client's credential work and the look at its \
                  refused TLS files on its node's bounded executor, and stops its instance on a \
                  receive-limit failure"
    )
)]

use std::{
    cell::OnceCell,
    fmt,
    num::{NonZeroU64, NonZeroUsize},
};

use async_nats::{
    Message as NatsMessage, Subject,
    jetstream::{
        consumer::{AckPolicy, Config as ConsumerConfig, FromConsumer as _, PullConsumer, pull},
        context::{ConsumerInfoError, ConsumerInfoErrorKind},
        message::Info,
    },
};
use async_trait::async_trait;
use error_stack::{Report, ResultExt as _};
use meticulous::ResultExt as _;
use nervix_connector::{
    BrokerIngestorConnector, ClientConfigReader, ClientConfigReaderExt as _, ConfiguredDeadline,
    EntityVerificationError, IngestMessageHeaders, IngestMessageMetadata, IngestMetadataFailure,
    IngestMetadataRow, IngestMetadataValues, IngestRowHeaders, IngestorBatch, IngestorBatchRequest,
    IngestorConnector, IngestorError, IngestorHost, IngestorMessage, IngestorReadCancellation,
    IngestorResult, IngestorResume, IngestorSettlement, MissingExternalEntity,
};
use nervix_connector_nats_declarations::{MAX_PULL_BYTES, NatsDeclarations};
use nervix_execution::Executor;
use nervix_models::{
    ClientConfigEntry, ConnectorKind, ConnectorOutcome, IngestorEntityCapabilities,
    IngestorMetadataType, NatsConsumerName, NatsStreamName, Timestamp,
};
use nervix_primitives::sync::mpsc;
use thiserror::Error;

use super::{
    CONSUMER_ENTITY, STREAM_ENTITY,
    pull::{NatsPullInbox, NatsPullLimits, NatsStreamPull},
};
use crate::{
    answer::{NatsAnswer, NatsRefusalWatch, NatsRefusals},
    subject::{
        NatsMessageHeaders, NatsSubjectIngestorPlan, NatsSubscriptionCapacity, PENDING_LOSS_SIGNALS,
    },
};

/// What a NATS server answered when it refused a pull request, or ended it in a way a new one on
/// the same connection does not repair: its status code, and the description it gave, absent when
/// it gave none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NatsPullRefusal {
    pub status: u16,
    pub description: Option<String>,
}

impl fmt::Display for NatsPullRefusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "status {}", self.status)?;
        if let Some(description) = &self.description {
            write!(formatter, ": {description}")?;
        }
        Ok(())
    }
}

/// Why a NATS STREAM ingestor could not bind its consumer, pull from it, or settle a delivery.
#[derive(Debug, Error)]
pub enum NatsStreamIngestorError {
    #[error(
        "{key} must be a positive byte count that fits JetStream's signed integer",
        key = MAX_PULL_BYTES.name
    )]
    PullByteLimit,
    #[error(
        "NATS consumer '{consumer}' of stream '{stream}' allows {consumer_limit} bytes per pull, \
         below max_pull_bytes {pull_limit}"
    )]
    ConsumerByteLimit {
        stream: NatsStreamName,
        consumer: NatsConsumerName,
        consumer_limit: NonZeroUsize,
        pull_limit: NonZeroUsize,
    },
    /// The client could not connect; the NATS client failure, or the server's refusal of its
    /// login, beneath it says why.
    #[error("failed to connect the {connector} client of a stream ingestor", connector = ConnectorKind::Nats)]
    Connect,
    /// The lookup of the consumer failed. What it found beneath it: that the stream or the
    /// consumer does not exist, which Nervix never creates, that the server refused the lookup,
    /// or that the lookup could not learn either.
    #[error(
        "failed to verify {connector} consumer '{consumer}' of stream '{stream}'",
        connector = ConnectorKind::Nats
    )]
    VerifyConsumer {
        stream: NatsStreamName,
        consumer: NatsConsumerName,
    },
    /// The consumer delivers to a subject of its own, so no pull request reaches it.
    #[error(
        "{connector} consumer '{consumer}' of stream '{stream}' is a push consumer; a stream \
         ingestor reads a pull consumer",
        connector = ConnectorKind::Nats
    )]
    PushConsumer {
        stream: NatsStreamName,
        consumer: NatsConsumerName,
    },
    /// The consumer does not wait for an acknowledgement of each message, so the ingestor could
    /// not hold one back until its records are delivered.
    #[error(
        "{connector} consumer '{consumer}' of stream '{stream}' acknowledges with policy {policy:?}; \
         a stream ingestor acknowledges each message explicitly",
        connector = ConnectorKind::Nats
    )]
    AcknowledgementPolicy {
        stream: NatsStreamName,
        consumer: NatsConsumerName,
        policy: AckPolicy,
    },
    #[error(
        "failed to subscribe to the inbox of {connector} consumer '{consumer}' of stream \
         '{stream}'",
        connector = ConnectorKind::Nats
    )]
    Subscribe {
        stream: NatsStreamName,
        consumer: NatsConsumerName,
    },
    #[error("failed to request deliveries from a {connector} JetStream consumer", connector = ConnectorKind::Nats)]
    Pull,
    /// The server refused one of the instance's publishes or subscriptions, a pull request, an
    /// acknowledgement or the subscription to the inbox its deliveries arrive on. Its notice is
    /// beneath.
    #[error("the {connector} server refused a step of the JetStream pull", connector = ConnectorKind::Nats)]
    Refused,
    /// The server refused a pull request or ended it in a way a new one on the same connection does
    /// not repair.
    #[error("the {connector} JetStream consumer refused a pull request with {refusal}", connector = ConnectorKind::Nats)]
    PullRefused { refusal: NatsPullRefusal },
    #[error("a {connector} JetStream delivery arrived with no pull request outstanding", connector = ConnectorKind::Nats)]
    UnrequestedDelivery,
    #[error(
        "NATS JetStream delivered {received} bytes with only {remaining} bytes left in its pull"
    )]
    PullBudgetExceeded { received: usize, remaining: usize },
    #[error("a {connector} JetStream delivery carries no acknowledgement subject", connector = ConnectorKind::Nats)]
    UnacknowledgeableDelivery,
    /// The client lost its connection to the server, which ends the pull that connection carried.
    #[error("{connector} connection lost", connector = ConnectorKind::Nats)]
    ConnectionLost,
    /// The instance holds no connection to settle a delivery on: it suspended, or a read failure
    /// ended its pull.
    #[error("no {connector} connection to settle a JetStream delivery on", connector = ConnectorKind::Nats)]
    Disconnected,
    #[error("failed to acknowledge a {connector} JetStream delivery", connector = ConnectorKind::Nats)]
    Acknowledge,
    #[error("failed to negatively acknowledge a {connector} JetStream delivery", connector = ConnectorKind::Nats)]
    NegativelyAcknowledge,
    #[error("failed to stop redelivery of an oversized NATS JetStream message")]
    TerminateOversizedDelivery,
    #[error("invalid acknowledgement address for an oversized NATS JetStream message")]
    OversizedAddress {
        #[source]
        source: async_nats::Error,
    },
    #[error("an oversized NATS JetStream message has a zero stream sequence")]
    OversizedSequence,
    #[error(
        "NATS JetStream message at stream sequence {sequence} used {bytes} bytes and exceeded the \
         {limit}-byte pull limit"
    )]
    OversizedDelivery {
        sequence: NonZeroU64,
        bytes: usize,
        limit: NonZeroUsize,
    },
    #[error("failed to release a {connector} JetStream pull", connector = ConnectorKind::Nats)]
    Release,
    #[error("failed to drain the inbox of a {connector} JetStream pull", connector = ConnectorKind::Nats)]
    DrainInbox,
    #[error("failed to flush the negative acknowledgements of a {connector} JetStream pull", connector = ConnectorKind::Nats)]
    FlushRelease,
    #[error("{connector} batch timeout exceeds the monotonic clock range", connector = ConnectorKind::Nats)]
    BatchDeadline,
}

pub(super) type NatsStreamIngestorResult<T> = Result<T, Report<NatsStreamIngestorError>>;

/// What one NATS STREAM ingestor reads: its resolved client entries, the stream, the durable pull
/// consumer of that stream an operator provisioned, and the delivery window its mode sets.
///
/// The executor its client's credential work runs on reaches each instance through its host
/// handle.
#[derive(Clone)]
pub struct NatsStreamIngestorPlan {
    config: Vec<ClientConfigEntry>,
    stream: NatsStreamName,
    consumer: NatsConsumerName,
    /// The most deliveries one read of an instance takes: `ACK PARALLEL`'s `MAX`, or one under
    /// `ACK SEQUENTIAL`. The inbox an instance's pull requests deliver to holds that many.
    window: NonZeroUsize,
}

impl NatsStreamIngestorPlan {
    pub fn new(
        config: Vec<ClientConfigEntry>,
        stream: NatsStreamName,
        consumer: NatsConsumerName,
        window: NonZeroUsize,
    ) -> Self {
        Self {
            config,
            stream,
            consumer,
            window,
        }
    }

    /// Connects a client whose credential work runs on `executor`, verifies the consumer and
    /// opens the inbox its pull requests deliver to, which holds every delivery one pull request
    /// of the plan's window may bring.
    ///
    /// The consumer is looked up, never created: a missing stream or consumer is reported by name
    /// until an operator provisions it. The lookup is the instance's verification of what it
    /// reads, so it performs no separate one.
    async fn pull(
        &self,
        executor: &Executor,
        pull_bytes: NonZeroUsize,
        receive_stop: nervix_connector::ClientReceiveStop,
    ) -> NatsStreamIngestorResult<NatsStreamPull> {
        let (lost, connection_lost) = mpsc::channel(PENDING_LOSS_SIGNALS);
        let (refusals, mut refused) = NatsRefusals::channel(
            IngestorEntityCapabilities::external_outcomes_of(NatsStreamIngestor::KIND),
        );
        let inbox = NatsPullInbox::for_window(self.window);
        let client = NatsSubjectIngestorPlan::client_from_config(
            executor,
            &self.config,
            lost,
            refusals,
            NatsSubscriptionCapacity::Messages(inbox.capacity()),
            receive_stop,
        )
        .await
        .change_context(NatsStreamIngestorError::Connect)?;
        let context = async_nats::jetstream::new(client.clone());
        let stream = context
            .get_stream_no_info(self.stream.as_str())
            .await
            .map_err(|source| {
                Report::new(source)
                    .change_context(self.unverified())
                    .change_context(self.verify_failure())
            })?;
        let info = self.look_up(&stream, &mut refused).await?;
        self.check(&info.config, pull_bytes)?;
        let limits = NatsPullLimits::of(inbox, &info.config, pull_bytes);
        let config = pull::Config::try_from_consumer_config(info.config.clone()).verified(
            "the check above refused a consumer with a delivery subject, the one configuration a \
             pull consumer cannot hold",
        );
        let consumer = PullConsumer::new(config, info, context);
        let inbox = Subject::from(client.new_inbox());
        let deliveries = client
            .subscribe_with_jetstream_delivery_limit(inbox.clone(), pull_bytes)
            .await
            .map_err(|source| {
                Report::new(source).change_context(NatsStreamIngestorError::Subscribe {
                    stream: self.stream.clone(),
                    consumer: self.consumer.clone(),
                })
            })?;
        Ok(NatsStreamPull::new(
            client,
            consumer,
            deliveries,
            inbox,
            connection_lost,
            refused,
            limits,
        ))
    }

    /// Looks the consumer up on `stream`. The server answers a lookup the client's user may not
    /// make with nothing but its notice in `refused`, which ends the lookup as refused.
    async fn look_up(
        &self,
        stream: &async_nats::jetstream::stream::Stream<()>,
        refused: &mut NatsRefusalWatch,
    ) -> NatsStreamIngestorResult<async_nats::jetstream::consumer::Info> {
        let answered = nervix_primitives::select! {
            biased;
            answered = stream.consumer_info(self.consumer.as_str()) => answered,
            refusal = refused.next() => {
                let refused = NatsAnswer::refused_lookup(self.consumer_entity());
                return Err(Report::new(refusal)
                    .change_context(refused)
                    .change_context(self.verify_failure()));
            }
        };
        match answered {
            Ok(info) => Ok(info),
            Err(error) => Err(self.lookup_failure(error)),
        }
    }

    /// What a failed consumer lookup means: the server's answer that the stream or the consumer
    /// does not exist, or a lookup that learned nothing.
    fn lookup_failure(&self, error: ConsumerInfoError) -> Report<NatsStreamIngestorError> {
        let verification = match error.kind() {
            ConsumerInfoErrorKind::StreamNotFound => {
                EntityVerificationError::Missing(self.stream_entity())
            }
            ConsumerInfoErrorKind::NotFound => {
                EntityVerificationError::Missing(self.consumer_entity())
            }
            ConsumerInfoErrorKind::InvalidName
            | ConsumerInfoErrorKind::Offline
            | ConsumerInfoErrorKind::Request
            | ConsumerInfoErrorKind::JetStream(_)
            | ConsumerInfoErrorKind::TimedOut
            | ConsumerInfoErrorKind::NoResponders => self.unverified(),
        };
        Report::new(error)
            .change_context(verification)
            .change_context(self.verify_failure())
    }

    /// The stream the ingestor reads, as a lookup names what it did not find.
    fn stream_entity(&self) -> MissingExternalEntity {
        MissingExternalEntity {
            kind: STREAM_ENTITY,
            name: self.stream.as_str().to_owned(),
        }
    }

    /// The consumer the ingestor reads, as a lookup names what it did not find.
    fn consumer_entity(&self) -> MissingExternalEntity {
        MissingExternalEntity {
            kind: CONSUMER_ENTITY,
            name: self.consumer.as_str().to_owned(),
        }
    }

    /// A lookup that could not learn whether the consumer exists.
    fn unverified(&self) -> EntityVerificationError {
        EntityVerificationError::Unavailable {
            kind: CONSUMER_ENTITY,
            name: self.consumer.as_str().to_owned(),
        }
    }

    fn verify_failure(&self) -> NatsStreamIngestorError {
        NatsStreamIngestorError::VerifyConsumer {
            stream: self.stream.clone(),
            consumer: self.consumer.clone(),
        }
    }

    /// Refuses a consumer the ingestor cannot read as it declares: one that pushes its deliveries,
    /// or one that does not wait for each message's own acknowledgement.
    fn check(
        &self,
        config: &ConsumerConfig,
        pull_limit: NonZeroUsize,
    ) -> NatsStreamIngestorResult<()> {
        if config.deliver_subject.is_some() {
            return Err(Report::new(NatsStreamIngestorError::PushConsumer {
                stream: self.stream.clone(),
                consumer: self.consumer.clone(),
            }));
        }
        if config.ack_policy != AckPolicy::Explicit {
            return Err(Report::new(
                NatsStreamIngestorError::AcknowledgementPolicy {
                    stream: self.stream.clone(),
                    consumer: self.consumer.clone(),
                    policy: config.ack_policy,
                },
            ));
        }
        if let Ok(cap) = usize::try_from(config.max_bytes)
            && let Some(consumer_limit) = NonZeroUsize::new(cap)
            && consumer_limit < pull_limit
        {
            return Err(Report::new(NatsStreamIngestorError::ConsumerByteLimit {
                stream: self.stream.clone(),
                consumer: self.consumer.clone(),
                consumer_limit,
                pull_limit,
            }));
        }
        Ok(())
    }
}

/// The subject one delivery is acknowledged on.
///
/// JetStream addresses an acknowledgement to the delivery, not to the connection that received it,
/// but the consumer delivers again everything a lost connection held unacknowledged once its
/// `AckWait` passes, so the host treats a position as its connection's.
#[derive(Debug, Clone)]
pub struct NatsStreamIngestorPosition {
    acknowledgement: Subject,
}

impl NatsStreamIngestorPosition {
    pub(super) fn acknowledgement_subject(&self) -> Subject {
        self.acknowledgement.clone()
    }
}

/// One delivery of the consumer, whose headers are its ingest headers.
pub struct NatsStreamIngestorMessage {
    headers: NatsMessageHeaders,
    position: NatsStreamIngestorPosition,
}

#[derive(Debug, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "typed field failures survive retention and become validation outcomes only \
                  where a program reads the field"
    )
)]
enum NatsStreamMetadataError {
    #[error("invalid {connector} JetStream delivery metadata", connector = ConnectorKind::Nats)]
    DeliveryMetadata {
        #[source]
        source: async_nats::Error,
    },
    #[error("a {connector} JetStream delivery has a zero stream sequence", connector = ConnectorKind::Nats)]
    StreamSequence,
    #[error("a {connector} JetStream delivery count must be positive", connector = ConnectorKind::Nats)]
    DeliveryCount,
    #[error("a {connector} JetStream publication timestamp is outside the signed Unix-nanosecond range", connector = ConnectorKind::Nats)]
    PublicationTimestamp {
        #[source]
        source: std::num::TryFromIntError,
    },
}

/// One synchronous metadata visit borrows and parses its acknowledgement only when a requested
/// field needs it. The cache lives on the visitor's stack, and each delivery keeps its opaque
/// transport acknowledgement independently of metadata decoding.
struct NatsStreamMetadataVisit<'a> {
    acknowledgement: &'a str,
    info: OnceCell<Result<Info<'a>, IngestMetadataFailure>>,
}

impl NatsStreamMetadataVisit<'_> {
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the connector supplies a synchronous projection from parsed delivery \
                      metadata; local projection bodies remain analyzed"
        )
    )]
    fn field(
        &self,
        ty: IngestorMetadataType,
        values: &mut dyn IngestMetadataValues,
        emit: impl Fn(&Info<'_>, &mut dyn IngestMetadataValues),
    ) {
        values.deferred(ty, &|values| {
            let info = self.info.get_or_init(|| {
                Info::from_reply(self.acknowledgement).map_err(|source| {
                    IngestMetadataFailure::new(NatsStreamMetadataError::DeliveryMetadata { source })
                })
            });
            match info {
                Ok(info) => emit(info, values),
                Err(failure) => values.invalid(ty, failure),
            }
        });
    }
}

impl NatsStreamIngestorMessage {
    /// The delivery `message` carries, with the subject it is acknowledged on.
    pub(super) fn delivered(message: NatsMessage) -> NatsStreamIngestorResult<Self> {
        let Some(acknowledgement) = message.reply.clone() else {
            return Err(Report::new(
                NatsStreamIngestorError::UnacknowledgeableDelivery,
            ));
        };
        Ok(Self {
            headers: NatsMessageHeaders::new(message),
            position: NatsStreamIngestorPosition { acknowledgement },
        })
    }
}

impl IngestorMessage for NatsStreamIngestorMessage {
    type Position = NatsStreamIngestorPosition;

    fn payload(&self) -> &[u8] {
        self.headers.payload()
    }

    fn position(&self) -> &Self::Position {
        &self.position
    }

    fn headers(&self) -> &dyn IngestMessageHeaders {
        &self.headers
    }

    fn metadata(&self) -> IngestMetadataRow<'_> {
        IngestMetadataRow {
            fields: self,
            headers: IngestRowHeaders::Borrowed(&self.headers),
            position: None,
        }
    }
}

impl IngestMessageMetadata for NatsStreamIngestorMessage {
    fn payload_bytes(&self) -> usize {
        nervix_connector::IngestorMessage::payload(self).len()
    }

    fn visit_metadata(&self, values: &mut dyn IngestMetadataValues) {
        self.headers.visit_metadata(values);
        let metadata = NatsStreamMetadataVisit {
            acknowledgement: self.position.acknowledgement.as_str(),
            info: OnceCell::new(),
        };
        metadata.field(IngestorMetadataType::String, values, |info, values| {
            values.string(info.stream)
        });
        metadata.field(IngestorMetadataType::String, values, |info, values| {
            values.string(info.consumer)
        });
        metadata.field(
            IngestorMetadataType::U64,
            values,
            |info, values| match NonZeroU64::new(info.stream_sequence) {
                Some(sequence) => values.u64(sequence.get()),
                None => values.invalid(
                    IngestorMetadataType::U64,
                    &IngestMetadataFailure::new(NatsStreamMetadataError::StreamSequence),
                ),
            },
        );
        metadata.field(
            IngestorMetadataType::Datetime,
            values,
            |info, values| match i64::try_from(info.published.unix_timestamp_nanos()) {
                Ok(nanos) => values.datetime(Timestamp::from_unix_nanos(nanos)),
                Err(source) => values.invalid(
                    IngestorMetadataType::Datetime,
                    &IngestMetadataFailure::new(NatsStreamMetadataError::PublicationTimestamp {
                        source,
                    }),
                ),
            },
        );
        metadata.field(
            IngestorMetadataType::U64,
            values,
            |info, values| match NonZeroU64::new(info.delivered) {
                Some(delivered) => values.u64(delivered.get()),
                None => values.invalid(
                    IngestorMetadataType::U64,
                    &IngestMetadataFailure::new(NatsStreamMetadataError::DeliveryCount),
                ),
            },
        );
    }
}

/// One NATS STREAM ingestor instance: its pull, absent while suspended or reconnecting.
pub struct NatsStreamIngestor {
    plan: NatsStreamIngestorPlan,
    /// The node's bounded executor, taken from the host handle the instance opened with, which
    /// the credential work of every client the instance connects runs on.
    executor: Executor,
    release_timeout: Option<ConfiguredDeadline>,
    pull_bytes: NonZeroUsize,
    pull: Option<NatsStreamPull>,
}

impl NatsStreamIngestor {
    /// The pull a settlement goes through, or the failure of an instance that holds none.
    fn settling(&mut self, failure: IngestorError) -> IngestorResult<&mut NatsStreamPull> {
        let Some(pull) = self.pull.as_mut() else {
            return Err(Report::new(NatsStreamIngestorError::Disconnected).change_context(failure));
        };
        Ok(pull)
    }

    /// `failure` beneath the contract's failure of the operation it ended: a misconfiguration
    /// where the setup prevents the operation, and otherwise `operation`, which the host tries
    /// again on its schedule.
    ///
    /// The setup prevents it where the server answered with what the ingestor declares a
    /// misconfiguration, where the lookup found the stream or the consumer missing or was refused,
    /// and where the consumer is not one the ingestor can read as it declares.
    fn beneath(
        failure: Report<NatsStreamIngestorError>,
        operation: IngestorError,
    ) -> Report<IngestorError> {
        if Self::prevented_by_setup(&failure) {
            return failure.change_context(IngestorError::Misconfigured {
                connector: ConnectorKind::Nats.keyword(),
            });
        }
        failure.change_context(operation)
    }

    fn prevented_by_setup(failure: &Report<NatsStreamIngestorError>) -> bool {
        if NatsAnswer::misconfigures(
            failure,
            IngestorEntityCapabilities::external_outcomes_of(Self::KIND),
        ) {
            return true;
        }
        if let Some(verification) = failure.downcast_ref::<EntityVerificationError>() {
            return verification.outcome() == ConnectorOutcome::Misconfiguration;
        }
        match failure.current_context() {
            NatsStreamIngestorError::PushConsumer { .. }
            | NatsStreamIngestorError::AcknowledgementPolicy { .. }
            | NatsStreamIngestorError::PullByteLimit
            | NatsStreamIngestorError::ConsumerByteLimit { .. } => true,
            NatsStreamIngestorError::Connect
            | NatsStreamIngestorError::VerifyConsumer { .. }
            | NatsStreamIngestorError::Subscribe { .. }
            | NatsStreamIngestorError::Pull
            | NatsStreamIngestorError::Refused
            | NatsStreamIngestorError::PullRefused { .. }
            | NatsStreamIngestorError::UnrequestedDelivery
            | NatsStreamIngestorError::PullBudgetExceeded { .. }
            | NatsStreamIngestorError::UnacknowledgeableDelivery
            | NatsStreamIngestorError::ConnectionLost
            | NatsStreamIngestorError::Disconnected
            | NatsStreamIngestorError::Acknowledge
            | NatsStreamIngestorError::NegativelyAcknowledge
            | NatsStreamIngestorError::TerminateOversizedDelivery
            | NatsStreamIngestorError::OversizedAddress { .. }
            | NatsStreamIngestorError::OversizedSequence
            | NatsStreamIngestorError::OversizedDelivery { .. }
            | NatsStreamIngestorError::Release
            | NatsStreamIngestorError::DrainInbox
            | NatsStreamIngestorError::FlushRelease
            | NatsStreamIngestorError::BatchDeadline => false,
        }
    }

    /// Lets the pull go, returning to the consumer what the client received for it.
    async fn release(&mut self) -> NatsStreamIngestorResult<()> {
        let Some(pull) = self.pull.take() else {
            return Ok(());
        };
        pull.release(self.release_timeout).await
    }
}

impl nervix_connector::ConnectorDeclarations for NatsStreamIngestor {
    const DEFINED_NAMES: nervix_connector::ConnectorDefinedNames = NatsDeclarations::DEFINED_NAMES;
}

#[async_trait]
impl IngestorConnector for NatsStreamIngestor {
    const KIND: nervix_models::IngestorEntityKind =
        nervix_models::IngestorEntityKind::Nats(nervix_models::NatsIngestorEntity::Stream);

    type Plan = NatsStreamIngestorPlan;

    #[expect(
        clippy::manual_async_fn,
        reason = "async_trait boxes the other lifecycle methods"
    )]
    fn open(
        plan: Self::Plan,
        host: &IngestorHost,
        _instance_index: u64,
    ) -> impl Future<Output = IngestorResult<Self>> + Send {
        async move {
            let misconfigured = IngestorError::Misconfigured {
                connector: ConnectorKind::Nats.keyword(),
            };
            let reader = ClientConfigReader::for_connector::<NatsDeclarations>(&plan.config);
            let release_timeout =
                ConfiguredDeadline::timeout(reader).change_context(misconfigured)?;
            let pull_bytes = reader
                .required_config(&MAX_PULL_BYTES)
                .change_context(misconfigured)?;
            let pull_bytes = pull_bytes
                .parse::<NonZeroUsize>()
                .change_context(NatsStreamIngestorError::PullByteLimit)
                .change_context(misconfigured)?;
            i64::try_from(pull_bytes.get())
                .change_context(NatsStreamIngestorError::PullByteLimit)
                .change_context(misconfigured)?;
            Ok(Self {
                plan,
                executor: host.executor(),
                release_timeout,
                pull_bytes,
                pull: None,
            })
        }
    }

    fn needs_resume(&mut self) -> bool {
        self.pull.is_none()
    }

    /// Suspension lets the pull go. The stream keeps undelivered messages within the operator's
    /// retention limits.
    async fn suspend(&mut self) -> IngestorResult<()> {
        self.release().await.change_context(IngestorError::Suspend {
            connector: ConnectorKind::Nats.keyword(),
        })
    }

    /// Connects, looks the consumer up and opens the inbox when the instance holds no pull. The
    /// host shows a missing stream or consumer, a refused login or lookup, or an unreadable
    /// consumer as `misconfigured:`. Retries grow from the initial reconnect delay to its maximum.
    async fn resume(&mut self, host: &IngestorHost) -> IngestorResult<IngestorResume> {
        if self.pull.is_none() {
            let pulled = self
                .plan
                .pull(&self.executor, self.pull_bytes, host.client_receive_stop())
                .await;
            match pulled {
                Ok(pull) => self.pull = Some(pull),
                Err(failure) => {
                    return Err(Self::beneath(
                        failure,
                        IngestorError::Resume {
                            connector: ConnectorKind::Nats.keyword(),
                        },
                    ));
                }
            }
        }
        Ok(IngestorResume::Ready)
    }

    async fn close(&mut self) -> IngestorResult<()> {
        self.release().await.change_context(IngestorError::Close {
            connector: ConnectorKind::Nats.keyword(),
        })
    }
}

#[async_trait]
impl BrokerIngestorConnector for NatsStreamIngestor {
    type Message = NatsStreamIngestorMessage;
    type Position = NatsStreamIngestorPosition;

    /// Every delivery is acknowledged or negatively acknowledged on its own subject, independent
    /// of the deliveries beside it.
    const SETTLEMENT: IngestorSettlement = IngestorSettlement::Individual;

    async fn next_batch(
        &mut self,
        _host: &IngestorHost,
        request: IngestorBatchRequest,
        cancellation: &IngestorReadCancellation,
    ) -> IngestorResult<IngestorBatch<Self::Message>> {
        let Some(pull) = self.pull.as_mut() else {
            return Ok(IngestorBatch::ResumeRequired);
        };
        let batch = pull.read(request, cancellation).await;
        match batch {
            Ok(batch) => Ok(batch),
            Err(failure) => {
                self.pull = None;
                Err(Self::beneath(
                    failure,
                    IngestorError::Read {
                        connector: ConnectorKind::Nats.keyword(),
                    },
                ))
            }
        }
    }

    async fn acknowledge(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        let failure = IngestorError::Acknowledge {
            connector: ConnectorKind::Nats.keyword(),
        };
        let pull = self.settling(failure)?;
        for position in positions {
            nervix_primitives::task::consume_budget().await;
            if let Err(settlement) = pull.acknowledge(position).await {
                return Err(Self::beneath(settlement, failure));
            }
        }
        Ok(())
    }

    /// A rejected delivery is negatively acknowledged, so the consumer delivers it again on the
    /// host's next read rather than once its `AckWait` passes.
    async fn reject(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        let failure = IngestorError::Reject {
            connector: ConnectorKind::Nats.keyword(),
        };
        let pull = self.settling(failure)?;
        for position in positions {
            nervix_primitives::task::consume_budget().await;
            if let Err(settlement) = pull.reject(position).await {
                return Err(Self::beneath(settlement, failure));
            }
        }
        Ok(())
    }

    /// Returns deliveries stopped by `RATE LIMIT … PAUSE` via negative acknowledgement, closing
    /// any pull still outstanding so nothing arrives during the pause wait.
    async fn return_positions(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        let failure = IngestorError::Return {
            connector: ConnectorKind::Nats.keyword(),
        };
        let release_timeout = self.release_timeout;
        let pull = self.settling(failure)?;
        if let Err(settlement) = pull.return_positions(positions, release_timeout).await {
            self.pull = None;
            return Err(Self::beneath(settlement, failure));
        }
        Ok(())
    }
}

#[cfg(test)]
mod metadata_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::{num::NonZeroUsize, time::Duration};

    use futures_util::future::join;
    use meticulous::OptionExt as _;
    use nervix_connector_fake::FakeIngestorHost;
    use nervix_primitives::{sync::oneshot, time::timeout};
    use serde_json::json;

    use super::*;
    use crate::subject::scripted_server::{ScriptedConnection, ScriptedServer, Subscription};

    /// How long a check waits for the ingestor or the stand-in server to observe what the other
    /// did. It bounds a wait for an event that follows at once on a loopback connection, so only
    /// an ingestor that never observes it reaches the bound.
    const OBSERVATION_BOUND: Duration = Duration::from_secs(30);
    /// The JetStream API subject a pull of consumer `nervix` of stream `orders` asks on.
    const PULL_SUBJECT: &str = "$JS.API.CONSUMER.MSG.NEXT.orders.nervix";
    const SEQUENTIAL: IngestorBatchRequest = IngestorBatchRequest {
        max_messages: NonZeroUsize::MIN,
        batch_timeout: None,
    };

    /// The window of the instances these checks read: three deliveries, the most any of their
    /// reads asks for.
    const WINDOW: NonZeroUsize = match NonZeroUsize::new(3) {
        Some(window) => window,
        None => panic!("a window of three is positive"),
    };
    const PULL_BYTES: usize = 32 * 1024 * 1024;

    fn plan(addr: &str) -> NatsStreamIngestorPlan {
        plan_with_window(addr, WINDOW)
    }

    fn plan_with_window(addr: &str, window: NonZeroUsize) -> NatsStreamIngestorPlan {
        plan_with_limit(addr, window, PULL_BYTES)
    }

    fn plan_with_limit(
        addr: &str,
        window: NonZeroUsize,
        max_pull_bytes: usize,
    ) -> NatsStreamIngestorPlan {
        NatsStreamIngestorPlan::new(
            vec![
                ClientConfigEntry {
                    key: "addr".to_string(),
                    value: addr.to_string(),
                },
                ClientConfigEntry {
                    key: "max_message_size".into(),
                    value: "1048576".into(),
                },
                ClientConfigEntry {
                    key: MAX_PULL_BYTES.name.to_string(),
                    value: max_pull_bytes.to_string(),
                },
            ],
            NatsStreamName::try_from("orders").assured("a fixed stream name is valid"),
            NatsConsumerName::try_from("nervix").assured("a fixed consumer name is valid"),
            window,
        )
    }

    /// The handle a check opens, resumes and reads its instance with: a node that provides the
    /// bounded executor the instance's client prepares its credentials on.
    fn host() -> IngestorHost {
        FakeIngestorHost::on(Executor::default()).host()
    }

    /// The configuration a server reports for durable pull consumer `nervix` that acknowledges each
    /// message explicitly, as nats-server 2.11 answers its lookup.
    fn pull_consumer() -> serde_json::Value {
        json!({
            "durable_name": "nervix",
            "name": "nervix",
            "deliver_policy": "all",
            "ack_policy": "explicit",
            "ack_wait": 30_000_000_000_u64,
            "max_deliver": -1,
            "replay_policy": "instant",
            "max_waiting": 512,
            "max_ack_pending": 1000,
            "num_replicas": 0,
        })
    }

    /// A server's answer to the lookup of consumer `nervix` of stream `orders` configured as
    /// `config`.
    fn consumer_info(config: serde_json::Value) -> String {
        json!({
            "type": "io.nats.jetstream.api.v1.consumer_info_response",
            "stream_name": "orders",
            "name": "nervix",
            "created": "2026-10-29T06:57:46.883687662Z",
            "config": config,
            "delivered": {"consumer_seq": 0, "stream_seq": 0},
            "ack_floor": {"consumer_seq": 0, "stream_seq": 0},
            "num_ack_pending": 0,
            "num_redelivered": 0,
            "num_waiting": 0,
            "num_pending": 0,
            "ts": "2026-10-29T06:57:46.884728592Z",
        })
        .to_string()
    }

    /// A server's refusal of the lookup with JetStream error `err_code`.
    fn lookup_refusal(err_code: u64, description: &str) -> String {
        json!({
            "type": "io.nats.jetstream.api.v1.consumer_info_response",
            "error": {"code": 404, "err_code": err_code, "description": description},
        })
        .to_string()
    }

    /// Greets the instance's connection, answers its consumer lookup with `answer` and returns the
    /// connection.
    async fn answer_lookup(server: &ScriptedServer, answer: &str) -> ScriptedConnection {
        let mut connection = server.greet(1024 * 1024).await;
        let lookup = connection.expect_publish().await;
        assert_eq!(lookup.subject, "$JS.API.CONSUMER.INFO.orders.nervix");
        connection.reply(&lookup, answer).await;
        connection
    }

    /// Greets the instance, answers its lookup for a pull consumer and returns the connection with
    /// the inbox its pull requests deliver to.
    async fn bind(server: &ScriptedServer) -> (ScriptedConnection, Subscription) {
        let mut connection = answer_lookup(server, &consumer_info(pull_consumer())).await;
        let inbox = connection.expect_subscription().await;
        (connection, inbox)
    }

    /// Reads the next pull request and checks that it asks consumer `nervix` for `batch` deliveries
    /// without expiry.
    async fn expect_pull(connection: &mut ScriptedConnection, batch: u64) {
        let request = pull_request(connection).await;
        assert_eq!(request["batch"], json!(batch), "{request}");
        assert_eq!(request["max_bytes"], json!(PULL_BYTES), "{request}");
        assert!(
            request.get("expires").is_none(),
            "a pull request waits without expiry: {request}"
        );
    }

    async fn pull_request(connection: &mut ScriptedConnection) -> serde_json::Value {
        let pull = connection.expect_publish().await;
        assert_eq!(pull.subject, PULL_SUBJECT);
        serde_json::from_slice(&pull.message).assured("a pull request is a JSON object")
    }

    /// Answers the next settlement the instance sends, which must be `kind` on `subject`.
    async fn answer_settlement(connection: &mut ScriptedConnection, subject: &str, kind: &[u8]) {
        let settlement = connection.expect_publish().await;
        assert_eq!(settlement.subject, subject);
        assert_eq!(settlement.message, kind);
        connection.reply(&settlement, "").await;
    }

    async fn opened(plan: NatsStreamIngestorPlan, host: &IngestorHost) -> NatsStreamIngestor {
        let mut ingestor = NatsStreamIngestor::open(plan, host, 0)
            .await
            .assured("opening a NATS STREAM ingestor connects nothing");
        timeout(OBSERVATION_BOUND, ingestor.resume(host))
            .await
            .assured("the stand-in server answers the lookup within the bound")
            .assured("the instance binds the pull consumer");
        ingestor
    }

    async fn read(
        ingestor: &mut NatsStreamIngestor,
        host: &IngestorHost,
        request: IngestorBatchRequest,
    ) -> Vec<NatsStreamIngestorMessage> {
        let batch = timeout(
            OBSERVATION_BOUND,
            ingestor.next_batch(host, request, &IngestorReadCancellation::new()),
        )
        .await
        .assured("the stand-in server delivers within the bound")
        .assured("the read takes what the pull brought");
        let IngestorBatch::Messages(messages) = batch else {
            panic!("an uncancelled read ends with the deliveries it took");
        };
        messages
    }

    #[nervix_primitives::test]
    async fn a_delivery_that_exactly_fills_the_byte_budget_ends_the_pull() {
        const LIMIT: usize = 256;
        const FIRST_REPLY: &str = "$JS.ACK.orders.nervix.1.1.1.0.0";
        const NEXT_REPLY: &str = "$JS.ACK.orders.nervix.1.2.2.0.0";
        let server = ScriptedServer::start().await;
        let plan = plan_with_limit(&server.addr(), WINDOW, LIMIT);
        let script = nervix_primitives::task::spawn(async move {
            let (mut connection, inbox) = bind(&server).await;
            let request = connection.expect_publish().await;
            assert_eq!(request.subject, PULL_SUBJECT);
            let first: serde_json::Value =
                serde_json::from_slice(&request.message).assured("the pull request is JSON");
            assert_eq!(first["batch"], json!(WINDOW.get()));
            assert_eq!(first["max_bytes"], json!(LIMIT));
            let subject = request
                .reply
                .as_deref()
                .assured("the fixture uses the pull inbox as the delivered subject");
            let payload_bytes = LIMIT
                .checked_sub(subject.len())
                .and_then(|bytes| bytes.checked_sub(FIRST_REPLY.len()))
                .assured("the limit leaves space beyond the inbox and acknowledgement subjects");
            connection
                .deliver_for_reply(&inbox, FIRST_REPLY, &vec![b'x'; payload_bytes])
                .await;
            let next = pull_request(&mut connection).await;
            assert_eq!(next["batch"], json!(1));
            assert_eq!(next["max_bytes"], json!(LIMIT));
            connection
                .deliver_for_reply(&inbox, NEXT_REPLY, b"next")
                .await;
            connection
        });

        let host = host();
        let mut ingestor = opened(plan, &host).await;
        let full = read(
            &mut ingestor,
            &host,
            IngestorBatchRequest {
                max_messages: WINDOW,
                batch_timeout: Some(Duration::from_secs(60)),
            },
        )
        .await;
        assert_eq!(full.len(), 1);
        let next = read(&mut ingestor, &host, SEQUENTIAL).await;
        assert_eq!(next[0].payload(), b"next");
        drop(script.await.assured("the server read both pulls"));
    }

    #[nervix_primitives::test]
    async fn an_oversized_pull_terminates_only_the_oversized_delivery() {
        const LIMIT: usize = 128;
        const OVERSIZED_REPLY: &str = "$JS.ACK.orders.nervix.1.7.3.0.0";
        const NEXT_REPLY: &str = "$JS.ACK.orders.nervix.1.8.4.0.0";
        let server = ScriptedServer::start().await;
        let plan = plan_with_limit(&server.addr(), WINDOW, LIMIT);
        let script = nervix_primitives::task::spawn(async move {
            let (mut connection, inbox) = bind(&server).await;
            for (reply, payload) in [
                (OVERSIZED_REPLY, &[b'x'; LIMIT][..]),
                (NEXT_REPLY, &b"next"[..]),
            ] {
                nervix_primitives::task::consume_budget().await;
                let regular = pull_request(&mut connection).await;
                assert_eq!(regular["max_bytes"], json!(LIMIT));
                connection
                    .deliver_status(&inbox, 409, "Message Size Exceeds MaxBytes")
                    .await;
                let check = pull_request(&mut connection).await;
                assert_eq!(check["batch"], json!(1));
                assert_eq!(check["no_wait"], json!(true));
                assert_eq!(check["max_bytes"], json!(0));
                connection.deliver_for_reply(&inbox, reply, payload).await;
                let acknowledgement = if reply == OVERSIZED_REPLY {
                    &b"+TERM"[..]
                } else {
                    &b"+ACK"[..]
                };
                answer_settlement(&mut connection, reply, acknowledgement).await;
            }
            connection
        });

        let host = host();
        let mut ingestor = opened(plan, &host).await;
        let skipped = timeout(
            OBSERVATION_BOUND,
            ingestor.next_batch(&host, SEQUENTIAL, &IngestorReadCancellation::new()),
        )
        .await
        .assured("the server confirms the terminal acknowledgement")
        .assured("an oversized delivery is a permanent rejection and the pull stays usable");
        let IngestorBatch::OversizedRejection(report) = skipped else {
            panic!("the read reports the permanently oversized delivery");
        };
        assert!(matches!(
            report.downcast_ref::<NatsStreamIngestorError>(),
            Some(NatsStreamIngestorError::OversizedDelivery { sequence, limit, .. })
                if sequence.get() == 7 && limit.get() == LIMIT
        ));

        let next = read(&mut ingestor, &host, SEQUENTIAL).await;
        assert_eq!(next[0].payload(), b"next");
        ingestor
            .acknowledge(&[next[0].position().clone()])
            .await
            .assured("the delivery that fits receives an ordinary acknowledgement");
        drop(script.await.assured("the server saw TERM followed by ACK"));
    }

    fn payloads(messages: &[NatsStreamIngestorMessage]) -> Vec<Vec<u8>> {
        messages
            .iter()
            .map(|message| message.payload().to_vec())
            .collect()
    }

    #[nervix_primitives::test]
    async fn a_missing_stream_or_consumer_is_the_setup_s_and_reported_by_name() {
        struct Lookup {
            answer: String,
            missing: MissingExternalEntity,
            expected_driver_error: ConsumerInfoErrorKind,
        }

        for Lookup {
            answer,
            missing,
            expected_driver_error,
        } in [
            Lookup {
                answer: lookup_refusal(10059, "stream not found"),
                missing: MissingExternalEntity {
                    kind: "NATS stream",
                    name: "orders".to_owned(),
                },
                expected_driver_error: ConsumerInfoErrorKind::StreamNotFound,
            },
            Lookup {
                answer: lookup_refusal(10014, "consumer not found"),
                missing: MissingExternalEntity {
                    kind: "NATS consumer",
                    name: "nervix".to_owned(),
                },
                expected_driver_error: ConsumerInfoErrorKind::NotFound,
            },
        ] {
            let server = ScriptedServer::start().await;
            let plan = plan(&server.addr());
            let host = host();
            let script = nervix_primitives::task::spawn(async move {
                answer_lookup(&server, &answer).await;
            });
            let mut ingestor = NatsStreamIngestor::open(plan, &host, 0)
                .await
                .assured("opening a NATS STREAM ingestor connects nothing");
            let error = timeout(OBSERVATION_BOUND, ingestor.resume(&host))
                .await
                .assured("the stand-in server answers the lookup within the bound")
                .expect_err("a consumer that does not exist fails the resume");
            assert!(matches!(
                error.current_context(),
                IngestorError::Misconfigured { connector } if *connector == ConnectorKind::Nats.keyword()
            ));
            assert_eq!(
                error.downcast_ref::<EntityVerificationError>(),
                Some(&EntityVerificationError::Missing(missing.clone()))
            );
            assert_eq!(
                EntityVerificationError::description(&error),
                Some(missing.to_string())
            );
            assert!(matches!(
                error.downcast_ref::<NatsStreamIngestorError>(),
                Some(NatsStreamIngestorError::VerifyConsumer { .. })
            ));
            let driver = error
                .downcast_ref::<ConsumerInfoError>()
                .assured("the lookup retained the driver's consumer error");
            assert_eq!(driver.kind(), expected_driver_error);
            assert!(ingestor.needs_resume());
            script.await.assured("the script answers the lookup");
        }
    }

    #[nervix_primitives::test]
    async fn a_lookup_nothing_answers_leaves_the_consumer_unverified_and_is_retried_as_transient() {
        let server = ScriptedServer::start().await;
        let plan = plan(&server.addr());
        let host = host();
        let script = nervix_primitives::task::spawn(async move {
            let mut connection = server.greet(1024 * 1024).await;
            let lookup = connection.expect_publish().await;
            assert_eq!(lookup.subject, "$JS.API.CONSUMER.INFO.orders.nervix");
            // No JetStream takes the request, so the server answers that nothing responds to it.
            connection.reply_status(&lookup, 503).await;
            connection
        });
        let mut ingestor = NatsStreamIngestor::open(plan, &host, 0)
            .await
            .assured("opening a NATS STREAM ingestor connects nothing");
        let error = timeout(OBSERVATION_BOUND, ingestor.resume(&host))
            .await
            .assured("the server's answer ends the lookup within the bound")
            .expect_err("a lookup nothing answers fails the resume");
        assert!(
            matches!(
                error.current_context(),
                IngestorError::Resume { connector } if *connector == ConnectorKind::Nats.keyword()
            ),
            "a lookup that learns nothing is no setup problem"
        );
        assert_eq!(
            error.downcast_ref::<EntityVerificationError>(),
            Some(&EntityVerificationError::Unavailable {
                kind: CONSUMER_ENTITY,
                name: "nervix".to_owned(),
            })
        );
        assert!(ingestor.needs_resume());
        let _connection = script.await.assured("the script answers the lookup");
    }

    #[nervix_primitives::test]
    async fn a_lookup_the_server_refuses_is_refused_access_to_the_consumer() {
        let server = ScriptedServer::start().await;
        let plan = plan(&server.addr());
        let host = host();
        let notice = "Permissions Violation for Publish to \"$JS.API.CONSUMER.INFO.orders.nervix\"";
        let script = nervix_primitives::task::spawn(async move {
            let mut connection = server.greet(1024 * 1024).await;
            let lookup = connection.expect_publish().await;
            assert_eq!(lookup.subject, "$JS.API.CONSUMER.INFO.orders.nervix");
            connection.refuse(notice).await;
            connection
        });
        let mut ingestor = NatsStreamIngestor::open(plan, &host, 0)
            .await
            .assured("opening a NATS STREAM ingestor connects nothing");
        let error = timeout(OBSERVATION_BOUND, ingestor.resume(&host))
            .await
            .assured("the refusal ends the lookup within the bound")
            .expect_err("a refused lookup fails the resume");
        assert!(matches!(
            error.current_context(),
            IngestorError::Misconfigured { connector } if *connector == ConnectorKind::Nats.keyword()
        ));
        assert_eq!(
            error.downcast_ref::<EntityVerificationError>(),
            Some(&EntityVerificationError::Refused {
                kind: CONSUMER_ENTITY,
                name: "nervix".to_owned(),
            })
        );
        assert_eq!(
            error.downcast_ref::<NatsAnswer>(),
            Some(&NatsAnswer::Refused {
                notice: notice.to_owned(),
            })
        );
        assert!(ingestor.needs_resume());
        let _connection = script.await.assured("the script refuses the lookup");
    }

    #[nervix_primitives::test]
    async fn a_refused_login_fails_the_resume_as_the_setup_s() {
        let server = ScriptedServer::start().await;
        let plan = plan(&server.addr());
        let host = host();
        let mut ingestor = NatsStreamIngestor::open(plan, &host, 0)
            .await
            .assured("opening a NATS STREAM ingestor connects nothing");
        let (resumed, ()) = timeout(
            OBSERVATION_BOUND,
            join(ingestor.resume(&host), server.refuse_login()),
        )
        .await
        .assured("the refusal ends the resume within the bound");
        let error = resumed.expect_err("a refused login opens no pull");
        assert!(matches!(
            error.current_context(),
            IngestorError::Misconfigured { connector } if *connector == ConnectorKind::Nats.keyword()
        ));
        assert_eq!(
            error.downcast_ref::<NatsAnswer>(),
            Some(&NatsAnswer::LoginRefused)
        );
        assert!(ingestor.needs_resume());
    }

    #[nervix_primitives::test]
    async fn a_refused_pull_ends_the_read_as_the_setup_s() {
        let server = ScriptedServer::start().await;
        let plan = plan(&server.addr());
        let host = host();
        let notice = format!("Permissions Violation for Publish to \"{PULL_SUBJECT}\"");
        let sent = notice.clone();
        let script = nervix_primitives::task::spawn(async move {
            let (mut connection, _inbox) = bind(&server).await;
            expect_pull(&mut connection, 1).await;
            connection.refuse(&sent).await;
            connection
        });
        let mut ingestor = opened(plan, &host).await;
        let read = timeout(
            OBSERVATION_BOUND,
            ingestor.next_batch(&host, SEQUENTIAL, &IngestorReadCancellation::new()),
        )
        .await
        .assured("the refusal ends the read within the bound");
        let Err(error) = read else {
            panic!("a refused pull brings nothing");
        };
        assert!(matches!(
            error.current_context(),
            IngestorError::Misconfigured { connector } if *connector == ConnectorKind::Nats.keyword()
        ));
        assert_eq!(
            error.downcast_ref::<NatsAnswer>(),
            Some(&NatsAnswer::Refused { notice })
        );
        assert!(
            ingestor.needs_resume(),
            "the instance lets the refused pull go and the host resumes it"
        );
        let _connection = script.await.assured("the script refuses the pull");
    }

    #[nervix_primitives::test]
    async fn a_consumer_the_ingestor_cannot_read_as_it_declares_is_refused() {
        let mut push = pull_consumer();
        push["deliver_subject"] = json!("deliveries");
        let mut acknowledges_all = pull_consumer();
        acknowledges_all["ack_policy"] = json!("all");
        let mut acknowledges_none = pull_consumer();
        acknowledges_none["ack_policy"] = json!("none");
        for (config, expected) in [
            (
                push,
                "NATS consumer 'nervix' of stream 'orders' is a push consumer; a stream ingestor \
                 reads a pull consumer",
            ),
            (
                acknowledges_all,
                "NATS consumer 'nervix' of stream 'orders' acknowledges with policy All; a stream \
                 ingestor acknowledges each message explicitly",
            ),
            (
                acknowledges_none,
                "NATS consumer 'nervix' of stream 'orders' acknowledges with policy None; a \
                 stream ingestor acknowledges each message explicitly",
            ),
        ] {
            let server = ScriptedServer::start().await;
            let plan = plan(&server.addr());
            let host = host();
            let script = nervix_primitives::task::spawn(async move {
                answer_lookup(&server, &consumer_info(config)).await;
            });
            let mut ingestor = NatsStreamIngestor::open(plan, &host, 0)
                .await
                .assured("opening a NATS STREAM ingestor connects nothing");
            let error = timeout(OBSERVATION_BOUND, ingestor.resume(&host))
                .await
                .assured("the stand-in server answers the lookup within the bound")
                .expect_err("a consumer the ingestor cannot read fails the resume");
            assert!(
                matches!(
                    error.current_context(),
                    IngestorError::Misconfigured { connector } if *connector == ConnectorKind::Nats.keyword()
                ),
                "a consumer provisioned unlike the ingestor declares is the setup's"
            );
            let cause = error
                .downcast_ref::<NatsStreamIngestorError>()
                .assured("the typed cause stays beneath the resume failure");
            assert_eq!(cause.to_string(), expected);
            script.await.assured("the script answers the lookup");
        }
    }

    #[nervix_primitives::test]
    async fn each_delivery_is_acknowledged_or_negatively_acknowledged_on_its_own_subject() {
        let server = ScriptedServer::start().await;
        let plan = plan(&server.addr());
        let script = nervix_primitives::task::spawn(async move {
            let (mut connection, inbox) = bind(&server).await;
            expect_pull(&mut connection, 1).await;
            connection
                .deliver_for_reply(&inbox, "$JS.ACK.orders.nervix.1.1.1.0.0", b"first")
                .await;
            answer_settlement(&mut connection, "$JS.ACK.orders.nervix.1.1.1.0.0", b"+ACK").await;
            expect_pull(&mut connection, 1).await;
            connection
                .deliver_for_reply(&inbox, "$JS.ACK.orders.nervix.1.2.2.0.0", b"second")
                .await;
            answer_settlement(&mut connection, "$JS.ACK.orders.nervix.1.2.2.0.0", b"-NAK").await;
            connection
        });
        let host = host();
        let mut ingestor = opened(plan, &host).await;

        let first = read(&mut ingestor, &host, SEQUENTIAL).await;
        assert_eq!(payloads(&first), vec![b"first".to_vec()]);
        let positions = first
            .iter()
            .map(|message| message.position().clone())
            .collect::<Vec<_>>();
        timeout(OBSERVATION_BOUND, ingestor.acknowledge(&positions))
            .await
            .assured("the server answers the acknowledgement within the bound")
            .assured("an answered acknowledgement confirms the delivery");

        let second = read(&mut ingestor, &host, SEQUENTIAL).await;
        assert_eq!(payloads(&second), vec![b"second".to_vec()]);
        let positions = second
            .iter()
            .map(|message| message.position().clone())
            .collect::<Vec<_>>();
        timeout(OBSERVATION_BOUND, ingestor.reject(&positions))
            .await
            .assured("the server answers the negative acknowledgement within the bound")
            .assured("an answered negative acknowledgement returns the delivery");
        script
            .await
            .assured("the script follows the pulls and settlements");
    }

    #[nervix_primitives::test]
    async fn failed_settlements_keep_their_driver_request_errors() {
        use async_nats::{RequestError, RequestErrorKind};

        const FIRST_ACK: &str = "$JS.ACK.orders.nervix.1.1.1.0.0";
        const SECOND_ACK: &str = "$JS.ACK.orders.nervix.1.2.2.0.0";
        let server = ScriptedServer::start().await;
        let plan = plan(&server.addr());
        let script = nervix_primitives::task::spawn(async move {
            let (mut connection, inbox) = bind(&server).await;
            expect_pull(&mut connection, 1).await;
            connection
                .deliver_for_reply(&inbox, FIRST_ACK, b"first")
                .await;
            let acknowledgement = connection.expect_publish().await;
            assert_eq!(acknowledgement.subject, FIRST_ACK);
            assert_eq!(acknowledgement.message, b"+ACK");
            connection.reply_status(&acknowledgement, 503).await;

            expect_pull(&mut connection, 1).await;
            connection
                .deliver_for_reply(&inbox, SECOND_ACK, b"second")
                .await;
            let rejection = connection.expect_publish().await;
            assert_eq!(rejection.subject, SECOND_ACK);
            assert_eq!(rejection.message, b"-NAK");
            // Keep the server connected while the driver's request timer expires.
            connection
        });
        let host = host();
        let mut ingestor = opened(plan, &host).await;
        let first = read(&mut ingestor, &host, SEQUENTIAL).await;
        let position = std::slice::from_ref(first[0].position());
        let failure = timeout(OBSERVATION_BOUND, ingestor.acknowledge(position))
            .await
            .assured("the server reports no responders within the bound")
            .expect_err("no responder can confirm the acknowledgement");
        assert!(matches!(
            failure.current_context(),
            IngestorError::Acknowledge { .. }
        ));
        assert!(matches!(
            failure.downcast_ref::<NatsStreamIngestorError>(),
            Some(NatsStreamIngestorError::Acknowledge)
        ));
        let driver = failure
            .downcast_ref::<RequestError>()
            .assured("the acknowledgement retains the driver's request error");
        assert_eq!(driver.kind(), RequestErrorKind::NoResponders);

        let second = read(&mut ingestor, &host, SEQUENTIAL).await;
        let position = std::slice::from_ref(second[0].position());
        let rejected = timeout(OBSERVATION_BOUND, ingestor.reject(position));
        let (rejected, connection) = join(rejected, script).await;
        let _connection = connection.assured("the script received the negative acknowledgement");
        let failure = rejected
            .assured("the driver's request timer expires before the test bound")
            .expect_err("an unanswered negative acknowledgement cannot confirm the rejection");
        assert!(matches!(
            failure.current_context(),
            IngestorError::Reject { .. }
        ));
        assert!(matches!(
            failure.downcast_ref::<NatsStreamIngestorError>(),
            Some(NatsStreamIngestorError::NegativelyAcknowledge)
        ));
        let driver = failure
            .downcast_ref::<RequestError>()
            .assured("the negative acknowledgement retains the driver's request error");
        assert_eq!(driver.kind(), RequestErrorKind::TimedOut);
    }

    #[nervix_primitives::test]
    async fn a_parallel_read_gathers_what_one_pull_brings_until_the_pull_ends() {
        let server = ScriptedServer::start().await;
        let plan = plan(&server.addr());
        let script = nervix_primitives::task::spawn(async move {
            let (mut connection, inbox) = bind(&server).await;
            expect_pull(&mut connection, 3).await;
            connection
                .deliver_for_reply(&inbox, "$JS.ACK.orders.nervix.1.1.1.0.0", b"first")
                .await;
            connection
                .deliver_for_reply(&inbox, "$JS.ACK.orders.nervix.1.2.2.0.0", b"second")
                .await;
            connection
                .deliver_status(&inbox, 408, "Request Timeout")
                .await;
            expect_pull(&mut connection, 3).await;
            connection
        });
        let host = host();
        let mut ingestor = opened(plan, &host).await;
        let parallel = IngestorBatchRequest {
            max_messages: NonZeroUsize::new(3).assured("a fixed window of three is positive"),
            batch_timeout: Some(OBSERVATION_BOUND),
        };

        let batch = read(&mut ingestor, &host, parallel).await;
        assert_eq!(
            payloads(&batch),
            vec![b"first".to_vec(), b"second".to_vec()],
            "a pull that ended brings no more, so the read returns what it brought"
        );
        let cancellation = IngestorReadCancellation::new();
        let next = ingestor.next_batch(&host, parallel, &cancellation);
        let second_pull = timeout(OBSERVATION_BOUND, async {
            nervix_primitives::select! {
                _ = next => panic!("no delivery follows the second pull"),
                connection = script => connection,
            }
        })
        .await
        .assured("the next read asks again once the pull ended");
        drop(second_pull.assured("the script sees the second pull"));
    }

    /// A refusal that follows a delivery of the same pull fails the next read, once the read that
    /// gathered the delivery has handed it to the host.
    #[nervix_primitives::test]
    async fn a_refusal_while_gathering_fails_the_next_read_after_the_gathered_delivery() {
        let server = ScriptedServer::start().await;
        let plan = plan(&server.addr());
        let script = nervix_primitives::task::spawn(async move {
            let (mut connection, inbox) = bind(&server).await;
            expect_pull(&mut connection, 3).await;
            connection
                .deliver_for_reply(&inbox, "$JS.ACK.orders.nervix.1.1.1.0.0", b"first")
                .await;
            connection
                .deliver_status(&inbox, 409, "Consumer Deleted")
                .await;
            connection
        });
        let host = host();
        let mut ingestor = opened(plan, &host).await;
        let parallel = IngestorBatchRequest {
            max_messages: NonZeroUsize::new(3).assured("a fixed window of three is positive"),
            batch_timeout: Some(OBSERVATION_BOUND),
        };

        let batch = read(&mut ingestor, &host, parallel).await;
        assert_eq!(
            payloads(&batch),
            vec![b"first".to_vec()],
            "the delivery the pull brought before its refusal reaches the host"
        );
        let next = timeout(
            OBSERVATION_BOUND,
            ingestor.next_batch(&host, parallel, &IngestorReadCancellation::new()),
        )
        .await
        .assured("the retained refusal returns at once");
        let Err(error) = next else {
            panic!("the next read reports the refusal the gathering read retained");
        };
        let cause = error
            .downcast_ref::<NatsStreamIngestorError>()
            .assured("the typed cause stays beneath the read failure");
        assert!(
            matches!(cause, NatsStreamIngestorError::PullRefused { .. }),
            "the retained failure is the refusal: {cause}"
        );
        assert!(ingestor.needs_resume());
        script
            .await
            .assured("the script refuses the pull after its first delivery");
    }

    /// A parallel read whose pull brings fewer deliveries than it asked for returns them once its
    /// batch timeout passes. Its pull request stays outstanding, so the next read takes what that
    /// request brings later without asking again.
    #[nervix_primitives::test]
    async fn a_parallel_read_returns_what_arrived_once_its_batch_timeout_passes() {
        let server = ScriptedServer::start().await;
        let plan = plan(&server.addr());
        let (first_read, first_read_ended) = oneshot::channel::<()>();
        let (second_read, second_read_ended) = oneshot::channel::<()>();
        let script = nervix_primitives::task::spawn(async move {
            let (mut connection, inbox) = bind(&server).await;
            expect_pull(&mut connection, 3).await;
            connection
                .deliver_for_reply(&inbox, "$JS.ACK.orders.nervix.1.1.1.0.0", b"first")
                .await;
            first_read_ended
                .await
                .assured("the test ends its first read before the next delivery");
            connection
                .deliver_for_reply(&inbox, "$JS.ACK.orders.nervix.1.2.2.0.0", b"second")
                .await;
            second_read_ended
                .await
                .assured("the test ends its second read before the script checks it");
            connection.ping_client().await;
            connection
        });
        let host = host();
        let mut ingestor = opened(plan, &host).await;
        let parallel = IngestorBatchRequest {
            max_messages: NonZeroUsize::new(3).assured("a fixed window of three is positive"),
            batch_timeout: Some(Duration::from_millis(50)),
        };

        let first = read(&mut ingestor, &host, parallel).await;
        assert_eq!(payloads(&first), vec![b"first".to_vec()]);
        first_read
            .send(())
            .assured("the script waits for the first read to end");
        let second = read(&mut ingestor, &host, parallel).await;
        assert_eq!(
            payloads(&second),
            vec![b"second".to_vec()],
            "the next read takes what the outstanding pull request brings"
        );
        second_read
            .send(())
            .assured("the script waits for the second read to end");
        script
            .await
            .assured("the client sent no second pull request while the first was outstanding");
    }

    /// The capacity async-nats gives each subscription of a connection whose options set none.
    const DRIVER_DEFAULT_SUBSCRIPTION_CAPACITY: usize = 65_536;

    /// A pull asks for the host's whole window, and its inbox holds every delivery the pull brings
    /// while the host reads none of them. A window above the driver's default subscription
    /// capacity loses no delivery, and the pull ends once a read took them all, so the next read
    /// asks again.
    #[nervix_primitives::test]
    async fn an_inbox_holds_every_delivery_of_a_pull_above_the_drivers_default_capacity() {
        let window = DRIVER_DEFAULT_SUBSCRIPTION_CAPACITY
            .checked_add(1)
            .assured("the driver's default capacity is far below usize::MAX");
        let batch = u64::try_from(window).assured("the window fits the pull's JSON number");
        let server = ScriptedServer::start().await;
        let plan = plan_with_window(
            &server.addr(),
            NonZeroUsize::new(window).assured("the window is positive"),
        );
        let (delivered, all_delivered) = oneshot::channel::<()>();
        let script = nervix_primitives::task::spawn(async move {
            let (mut connection, inbox) = bind(&server).await;
            expect_pull(&mut connection, batch).await;
            let mut deliveries = Vec::with_capacity(window);
            for sequence in 1..=batch {
                deliveries.push((
                    format!("$JS.ACK.orders.nervix.1.{sequence}.{sequence}.0.0"),
                    sequence.to_string().into_bytes(),
                ));
            }
            connection.deliver_all_for_reply(&inbox, deliveries).await;
            // The client answers only once it read everything sent before the ping, so every
            // delivery has reached the inbox before the host reads.
            connection.ping_client().await;
            delivered
                .send(())
                .assured("the test waits for every delivery to reach the client");
            expect_pull(&mut connection, batch).await;
            connection
        });
        let host = host();
        let mut ingestor = opened(plan, &host).await;
        let request = IngestorBatchRequest {
            max_messages: NonZeroUsize::new(window).assured("the window is positive"),
            batch_timeout: Some(OBSERVATION_BOUND),
        };
        // A read the host cancelled sends its pull request and takes nothing.
        let cancellation = IngestorReadCancellation::new();
        cancellation.cancel();
        let interrupted = timeout(
            OBSERVATION_BOUND,
            ingestor.next_batch(&host, request, &cancellation),
        )
        .await
        .assured("a cancelled read ends at once")
        .assured("a cancelled read is not a failure");
        let IngestorBatch::Interrupted { gathered } = interrupted else {
            panic!("a read the host cancelled ends as interrupted");
        };
        assert!(gathered.is_empty(), "nothing was delivered to take");
        timeout(OBSERVATION_BOUND, all_delivered)
            .await
            .assured("the script delivers the whole pull within the bound")
            .assured("the script reports that the client holds every delivery");

        let taken = read(&mut ingestor, &host, request).await;
        assert_eq!(
            taken.len(),
            window,
            "the inbox held every delivery the pull brought"
        );
        let uncancelled = IngestorReadCancellation::new();
        let next = ingestor.next_batch(&host, request, &uncancelled);
        let connection = timeout(OBSERVATION_BOUND, async {
            nervix_primitives::select! {
                _ = next => panic!("no delivery follows the second pull"),
                connection = script => connection,
            }
        })
        .await
        .assured("the next read asks again once it took the whole pull");
        drop(connection.assured("the script sees the second pull"));
    }

    #[nervix_primitives::test]
    async fn a_refused_pull_fails_the_read_and_leaves_the_instance_to_resume() {
        let server = ScriptedServer::start().await;
        let plan = plan(&server.addr());
        let script = nervix_primitives::task::spawn(async move {
            let (mut connection, inbox) = bind(&server).await;
            expect_pull(&mut connection, 1).await;
            connection
                .deliver_status(&inbox, 409, "Consumer Deleted")
                .await;
            connection
        });
        let host = host();
        let mut ingestor = opened(plan, &host).await;
        let read = timeout(
            OBSERVATION_BOUND,
            ingestor.next_batch(&host, SEQUENTIAL, &IngestorReadCancellation::new()),
        )
        .await
        .assured("the refusal reaches the instance within the bound");
        let Err(error) = read else {
            panic!("a refused pull fails the read");
        };
        assert!(matches!(
            error.current_context(),
            IngestorError::Read { connector } if *connector == ConnectorKind::Nats.keyword()
        ));
        let cause = error
            .downcast_ref::<NatsStreamIngestorError>()
            .assured("the typed cause stays beneath the read failure");
        let NatsStreamIngestorError::PullRefused { refusal } = cause else {
            panic!("the server's status names the refusal: {cause}");
        };
        assert_eq!(
            *refusal,
            NatsPullRefusal {
                status: 409,
                description: Some("Consumer Deleted".to_owned()),
            }
        );
        assert!(ingestor.needs_resume());
        script.await.assured("the script refuses the pull");
    }

    #[nervix_primitives::test]
    async fn a_cancelled_read_keeps_its_pull_and_the_next_read_takes_the_delivery() {
        let server = ScriptedServer::start().await;
        let plan = plan(&server.addr());
        let (allow_delivery, delivery_allowed) = oneshot::channel::<()>();
        let script = nervix_primitives::task::spawn(async move {
            let (mut connection, inbox) = bind(&server).await;
            expect_pull(&mut connection, 1).await;
            delivery_allowed
                .await
                .assured("the test allows the delivery once its read was cancelled");
            connection
                .deliver_for_reply(&inbox, "$JS.ACK.orders.nervix.1.1.1.0.0", b"held")
                .await;
            // The next publish is the delivery's acknowledgement, not a second pull request.
            answer_settlement(&mut connection, "$JS.ACK.orders.nervix.1.1.1.0.0", b"+ACK").await;
            connection
        });
        let host = host();
        let mut ingestor = opened(plan, &host).await;
        // A read whose host cancelled it sends its pull request and then ends at once.
        let cancellation = IngestorReadCancellation::new();
        cancellation.cancel();
        let interrupted = timeout(
            OBSERVATION_BOUND,
            ingestor.next_batch(&host, SEQUENTIAL, &cancellation),
        )
        .await
        .assured("a cancelled read ends at once")
        .assured("a cancelled read is not a failure");
        let IngestorBatch::Interrupted { gathered } = interrupted else {
            panic!("a read the host cancelled ends as interrupted");
        };
        assert!(gathered.is_empty(), "nothing was delivered to take");

        allow_delivery
            .send(())
            .assured("the script waits for the delivery to be allowed");
        let held = read(&mut ingestor, &host, SEQUENTIAL).await;
        assert_eq!(payloads(&held), vec![b"held".to_vec()]);
        let positions = held
            .iter()
            .map(|message| message.position().clone())
            .collect::<Vec<_>>();
        timeout(OBSERVATION_BOUND, ingestor.acknowledge(&positions))
            .await
            .assured("the server answers the acknowledgement within the bound")
            .assured("an answered acknowledgement confirms the delivery");
        script
            .await
            .assured("the script follows the pull and its settlement");
    }

    #[nervix_primitives::test]
    async fn suspending_returns_a_delivery_the_client_received_to_the_consumer() {
        suspend_with_a_delivery_waiting(None, false).await;
        suspend_with_a_delivery_waiting(Some("30000"), false).await;
    }

    #[nervix_primitives::test]
    async fn suspending_returns_an_oversized_delivery_the_ingestor_has_not_consumed() {
        suspend_with_a_delivery_waiting(None, true).await;
    }

    async fn suspend_with_a_delivery_waiting(timeout_ms: Option<&str>, checking_size: bool) {
        const SMALL_LIMIT: usize = 128;
        let server = ScriptedServer::start().await;
        let limit = if checking_size {
            SMALL_LIMIT
        } else {
            PULL_BYTES
        };
        let mut plan = plan_with_limit(&server.addr(), WINDOW, limit);
        if let Some(timeout_ms) = timeout_ms {
            plan.config.push(ClientConfigEntry {
                key: "timeout_ms".to_string(),
                value: timeout_ms.to_string(),
            });
        }
        let (pulled, pull_sent) = oneshot::channel::<()>();
        let (ended, read_ended) = oneshot::channel::<()>();
        let (held, delivery_held) = oneshot::channel::<()>();
        let script = nervix_primitives::task::spawn(async move {
            let (mut connection, inbox) = bind(&server).await;
            let request = pull_request(&mut connection).await;
            assert_eq!(request["batch"], json!(1));
            assert_eq!(request["max_bytes"], json!(limit));
            let oversized = [b'x'; SMALL_LIMIT];
            let payload = if checking_size {
                connection
                    .deliver_status(&inbox, 409, "Message Size Exceeds MaxBytes")
                    .await;
                let check = pull_request(&mut connection).await;
                assert_eq!(check["batch"], json!(1));
                assert_eq!(check["max_bytes"], json!(0));
                &oversized[..]
            } else {
                &b"received"[..]
            };
            pulled
                .send(())
                .assured("the test waits for the pull before it cancels its read");
            read_ended
                .await
                .assured("the test ends its read before the delivery arrives");
            connection
                .deliver_for_reply(&inbox, "$JS.ACK.orders.nervix.1.1.1.0.0", payload)
                .await;
            connection.ping_client().await;
            held.send(())
                .assured("the test suspends once the client holds the delivery");
            connection.expect_unsubscribe(&inbox).await;
            connection.answer_ping().await;
            let returned = connection.expect_publish().await;
            assert_eq!(returned.subject, "$JS.ACK.orders.nervix.1.1.1.0.0");
            assert_eq!(returned.message, b"-NAK");
            connection
        });
        let host = host();
        let mut ingestor = opened(plan, &host).await;
        let cancellation = IngestorReadCancellation::new();
        let cancelled_once_pulled = async {
            pull_sent.await.assured("the script sees the pull request");
            cancellation.cancel();
        };
        let (interrupted, ()) = timeout(
            OBSERVATION_BOUND,
            join(
                ingestor.next_batch(&host, SEQUENTIAL, &cancellation),
                cancelled_once_pulled,
            ),
        )
        .await
        .assured("a cancelled read ends at once");
        let interrupted = interrupted.assured("a cancelled read is not a failure");
        let IngestorBatch::Interrupted { gathered } = interrupted else {
            panic!("a read the host cancelled ends as interrupted");
        };
        assert!(
            gathered.is_empty(),
            "nothing was delivered before the read ended"
        );
        ended
            .send(())
            .assured("the script delivers once the read ended");
        timeout(OBSERVATION_BOUND, delivery_held)
            .await
            .assured("the client answers the script's ping within the bound")
            .assured("the script reports that the client holds the delivery");

        timeout(OBSERVATION_BOUND, ingestor.suspend())
            .await
            .assured("the drain ends once the client wrote the unsubscription")
            .assured("suspending lets the pull go");
        assert!(ingestor.needs_resume());
        script
            .await
            .assured("the script sees the received delivery returned");
    }

    #[nervix_primitives::test]
    async fn releasing_a_pull_reports_the_client_deadline_when_the_server_stops_answering() {
        let server = ScriptedServer::start().await;
        let mut plan = plan(&server.addr());
        plan.config.push(ClientConfigEntry {
            key: "timeout_ms".to_string(),
            value: "250".to_string(),
        });
        let (pulled, pull_sent) = oneshot::channel();
        let (released, pull_released) = oneshot::channel();
        let script = nervix_primitives::task::spawn(async move {
            let (mut connection, inbox) = bind(&server).await;
            expect_pull(&mut connection, 1).await;
            pulled.send(()).assured("the test waits for the pull");
            connection.expect_unsubscribe(&inbox).await;
            // Keep the socket open without answering the drain's PING.
            pull_released.await.assured("the test observes the release");
        });
        let host = host();
        let mut ingestor = opened(plan, &host).await;
        cancel_after_pull(&mut ingestor, &host, pull_sent).await;

        let result = timeout(Duration::from_secs(3), ingestor.suspend())
            .await
            .assured("release completes within the client's deadline");
        let Err(report) = result else {
            panic!("a stalled release must report its deadline");
        };
        assert!(matches!(
            report.current_context(),
            IngestorError::Suspend { .. }
        ));
        let elapsed = report
            .downcast_ref::<nervix_connector::DeadlineElapsed>()
            .assured("release preserves the typed client deadline");
        assert_eq!(elapsed.key, &nervix_connector::ClientConfigKey::TIMEOUT);
        assert_eq!(elapsed.bound, Duration::from_millis(250));
        assert!(ingestor.needs_resume());
        ingestor
            .close()
            .await
            .assured("the first release already let go of the pull");
        released
            .send(())
            .assured("the script holds its connection open");
        script.await.assured("the script observes the unsubscribe");
    }

    #[nervix_primitives::test]
    async fn releasing_a_pull_stops_on_connection_loss_even_during_reconnect() {
        let server = ScriptedServer::start().await;
        let plan = plan(&server.addr());
        let (pulled, pull_sent) = oneshot::channel();
        let (released, pull_released) = oneshot::channel();
        let script = nervix_primitives::task::spawn(async move {
            let (mut connection, inbox) = bind(&server).await;
            expect_pull(&mut connection, 1).await;
            pulled.send(()).assured("the test waits for the pull");
            connection.expect_unsubscribe(&inbox).await;
            drop(connection);
            // Keep listening, but never greet a reconnect while the release is pending.
            pull_released.await.assured("the test observes the release");
            drop(server);
        });
        let host = host();
        let mut ingestor = opened(plan, &host).await;
        cancel_after_pull(&mut ingestor, &host, pull_sent).await;

        let result = timeout(Duration::from_secs(3), ingestor.close())
            .await
            .assured("the loss of the pull connection ends release before reconnect");
        let Err(report) = result else {
            panic!("the close must report the connection loss");
        };
        assert!(matches!(
            report.current_context(),
            IngestorError::Close { .. }
        ));
        assert!(matches!(
            report.downcast_ref::<NatsStreamIngestorError>(),
            Some(NatsStreamIngestorError::ConnectionLost)
        ));
        released
            .send(())
            .assured("the script has not greeted a reconnect");
        script.await.assured("the script observes the unsubscribe");
    }

    async fn cancel_after_pull(
        ingestor: &mut NatsStreamIngestor,
        host: &IngestorHost,
        pull_sent: oneshot::Receiver<()>,
    ) {
        let cancellation = IngestorReadCancellation::new();
        let cancelled_once_pulled = async {
            pull_sent.await.assured("the script sees the pull request");
            cancellation.cancel();
        };
        let (interrupted, ()) = timeout(
            OBSERVATION_BOUND,
            join(
                ingestor.next_batch(host, SEQUENTIAL, &cancellation),
                cancelled_once_pulled,
            ),
        )
        .await
        .assured("the host cancels an outstanding pull within the bound");
        assert!(
            matches!(interrupted, Ok(IngestorBatch::Interrupted { gathered }) if gathered.is_empty())
        );
    }

    #[nervix_primitives::test]
    async fn an_instance_without_a_pull_reads_nothing_and_settles_nothing() {
        let plan = plan("nats://127.0.0.1:4222");
        let host = host();
        let mut ingestor = NatsStreamIngestor::open(plan, &host, 0)
            .await
            .assured("opening a NATS STREAM ingestor connects nothing");
        let batch = ingestor
            .next_batch(&host, SEQUENTIAL, &IngestorReadCancellation::new())
            .await
            .assured("an instance without a pull asks to be resumed");
        assert!(matches!(batch, IngestorBatch::ResumeRequired));
        let position = NatsStreamIngestorPosition {
            acknowledgement: Subject::from("$JS.ACK.orders.nervix.1.1.1.0.0"),
        };
        let acknowledged = ingestor
            .acknowledge(std::slice::from_ref(&position))
            .await
            .expect_err("no connection can confirm an acknowledgement");
        assert!(matches!(
            acknowledged.current_context(),
            IngestorError::Acknowledge { connector } if *connector == ConnectorKind::Nats.keyword()
        ));
        let rejected = ingestor
            .reject(std::slice::from_ref(&position))
            .await
            .expect_err("no connection can take a delivery back");
        assert!(matches!(
            rejected.current_context(),
            IngestorError::Reject { connector } if *connector == ConnectorKind::Nats.keyword()
        ));
        for error in [acknowledged, rejected] {
            assert!(matches!(
                error.downcast_ref::<NatsStreamIngestorError>(),
                Some(NatsStreamIngestorError::Disconnected)
            ));
        }
    }

    /// An instance keeps the executor its host handle hands it when it opens, and the client a
    /// resume connects runs its credential work there: the read is one ordinary blocking call on
    /// that executor, and the credentials memory class, which the fixture holds full, refuses the
    /// bytes it read.
    #[nervix_primitives::test]
    async fn an_instance_runs_its_credential_work_on_the_executor_its_host_handle_hands_over() {
        use nervix_execution::{AdmissionError, MemoryClass};

        let executor = Executor::default();
        let held = executor
            .try_reserve(
                MemoryClass::Credentials,
                executor.memory(MemoryClass::Credentials).capacity_bytes,
            )
            .assured("the fixture occupies the credentials class without allocating its capacity");
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../docker/nats/auth-user.creds"
        );
        let plan = NatsStreamIngestorPlan::new(
            vec![
                ClientConfigEntry {
                    key: "addr".to_string(),
                    value: "nats://127.0.0.1:1".to_string(),
                },
                ClientConfigEntry {
                    key: "max_message_size".into(),
                    value: "1048576".into(),
                },
                ClientConfigEntry {
                    key: "credentials_file".to_string(),
                    value: path.to_string(),
                },
                ClientConfigEntry {
                    key: MAX_PULL_BYTES.name.to_string(),
                    value: PULL_BYTES.to_string(),
                },
            ],
            NatsStreamName::try_from("orders").assured("a fixed stream name is valid"),
            NatsConsumerName::try_from("nervix").assured("a fixed consumer name is valid"),
            WINDOW,
        );
        let host = FakeIngestorHost::on(executor.clone()).host();
        let mut ingestor = NatsStreamIngestor::open(plan, &host, 0)
            .await
            .assured("opening a NATS STREAM ingestor connects nothing");

        let error = ingestor
            .resume(&host)
            .await
            .expect_err("no bytes can be read without admission");

        assert!(matches!(
            error.current_context(),
            IngestorError::Resume { connector } if *connector == ConnectorKind::Nats.keyword()
        ));
        assert!(matches!(
            error.downcast_ref::<NatsStreamIngestorError>(),
            Some(NatsStreamIngestorError::Connect)
        ));
        assert!(matches!(
            error.downcast_ref::<AdmissionError>(),
            Some(AdmissionError::BudgetExhausted {
                class: "credentials",
                ..
            })
        ));
        assert_eq!(executor.ordinary_blocking().submitted, 1);
        drop(held);
        assert_eq!(executor.memory(MemoryClass::Credentials).reserved_bytes, 0);
    }

    /// What nats-server 2.11 and every Nervix NATS name refuse beyond the client's own check of a
    /// JetStream API name: a path separator, a control character or any other whitespace, and a
    /// name longer than the server's `JSMaxNameLen` of 255 bytes.
    fn refused_beyond_the_client(name: &str) -> bool {
        if name.len() > 255 {
            return true;
        }
        for ch in name.chars() {
            if matches!(ch, '/' | '\\') || ch.is_control() || ch.is_whitespace() {
                return true;
            }
        }
        false
    }

    /// The rule Nervix holds `STREAM` and `CONSUMER` to, tried differentially against the client's
    /// refusal of a JetStream API name, which the consumer lookup applies to both names before it
    /// sends anything. Every ASCII character is tried alone and inside a name, beside characters
    /// beyond ASCII the two rules could tell apart and both sides of the length limit: Nervix
    /// refuses every name the client refuses, and beyond it exactly what the server's rule adds.
    #[nervix_primitives::test]
    async fn the_jetstream_name_rule_is_the_clients_refusal_with_the_servers_additions() {
        let server = ScriptedServer::start().await;
        let config = vec![
            ClientConfigEntry {
                key: "addr".to_string(),
                value: server.addr(),
            },
            ClientConfigEntry {
                key: "max_message_size".into(),
                value: "1048576".into(),
            },
        ];
        let (lost, _connection_lost) = mpsc::channel(PENDING_LOSS_SIGNALS);
        let (client, _connection) = join(
            NatsSubjectIngestorPlan::client_from_config(
                &Executor::default(),
                &config,
                lost,
                NatsRefusals::channel(IngestorEntityCapabilities::external_outcomes_of(
                    NatsStreamIngestor::KIND,
                ))
                .0,
                NatsSubscriptionCapacity::Driver,
                nervix_connector::ClientReceiveStop::default(),
            ),
            server.accept(1024),
        )
        .await;
        let context =
            async_nats::jetstream::new(client.assured("the scripted server greets the client"));
        let beyond_ascii = [
            '\u{85}', '\u{a0}', '\u{200b}', '\u{2028}', '\u{3000}', '\u{feff}', 'é', '😀',
        ];
        let mut names = vec![
            String::new(),
            "a".repeat(255),
            "a".repeat(256),
            format!("{}é", "a".repeat(253)),
            format!("{}é", "a".repeat(254)),
        ];
        for ch in (0..=127_u8).map(char::from).chain(beyond_ascii) {
            names.push(ch.to_string());
            names.push(format!("orders{ch}eu"));
        }
        for name in names {
            let client_accepts = context.get_stream_no_info(&name).await.is_ok();
            let admitted = client_accepts && !refused_beyond_the_client(&name);
            assert_eq!(
                NatsStreamName::try_from(name.as_str()).is_ok(),
                admitted,
                "stream name {name:?}"
            );
            assert_eq!(
                NatsConsumerName::try_from(name.as_str()).is_ok(),
                admitted,
                "consumer name {name:?}"
            );
        }
    }

    #[nervix_primitives::test]
    async fn returning_positions_negatively_acknowledges_each_delivery_and_waits_for_the_servers_answer()
     {
        const FIRST: &str = "$JS.ACK.orders.nervix.1.1.1.0.0";
        const SECOND: &str = "$JS.ACK.orders.nervix.1.2.2.0.0";
        const THIRD: &str = "$JS.ACK.orders.nervix.1.3.3.0.0";
        let server = ScriptedServer::start().await;
        let plan = plan(&server.addr());
        let (nak_seen, saw_nak) = oneshot::channel();
        let (release_nak, may_answer_nak) = oneshot::channel();
        let script = nervix_primitives::task::spawn(async move {
            let (mut connection, inbox) = bind(&server).await;
            expect_pull(&mut connection, 3).await;
            connection.deliver_for_reply(&inbox, FIRST, b"one").await;
            connection.deliver_for_reply(&inbox, SECOND, b"two").await;
            connection.deliver_for_reply(&inbox, THIRD, b"three").await;
            answer_settlement(&mut connection, FIRST, b"+ACK").await;

            let second_nak = connection.expect_publish().await;
            assert_eq!(second_nak.subject, SECOND);
            assert_eq!(second_nak.message, b"-NAK");
            nak_seen
                .send(())
                .assured("the check waits for the first return -NAK before answering");
            may_answer_nak.await.assured(
                "the check releases the -NAK reply once it proves return is still waiting",
            );
            connection.reply(&second_nak, "").await;
            answer_settlement(&mut connection, THIRD, b"-NAK").await;

            expect_pull(&mut connection, 2).await;
            connection.deliver_for_reply(&inbox, SECOND, b"two").await;
            connection.deliver_for_reply(&inbox, THIRD, b"three").await;
            connection
        });

        let host = host();
        let mut ingestor = opened(plan, &host).await;
        let messages = read(
            &mut ingestor,
            &host,
            IngestorBatchRequest {
                max_messages: WINDOW,
                batch_timeout: Some(Duration::from_secs(30)),
            },
        )
        .await;
        assert_eq!(
            payloads(&messages),
            vec![b"one".to_vec(), b"two".to_vec(), b"three".to_vec()]
        );
        ingestor
            .acknowledge(&[messages[0].position().clone()])
            .await
            .assured("the admitted prefix delivery is acknowledged");

        let returned_positions = vec![
            messages[1].position().clone(),
            messages[2].position().clone(),
        ];
        {
            let mut returning = std::pin::pin!(ingestor.return_positions(&returned_positions));
            timeout(OBSERVATION_BOUND, async {
                nervix_primitives::select! {
                    biased;
                    seen = saw_nak => {
                        seen.assured("the script signals receipt of the first -NAK");
                    }
                    result = &mut returning => {
                        panic!("return_positions finished before the server answered -NAK: {result:?}");
                    }
                }
            })
            .await
            .assured("the stand-in server sees the -NAK within the bound");
            assert!(
                timeout(Duration::from_millis(20), &mut returning)
                    .await
                    .is_err(),
                "return_positions must wait for the server's answer to each -NAK"
            );
            release_nak
                .send(())
                .assured("the script waits to answer the first -NAK");
            timeout(OBSERVATION_BOUND, returning)
                .await
                .assured("the server answers both -NAKs within the bound")
                .assured("return_positions succeeds once both -NAKs are answered");
        }
        assert!(!ingestor.needs_resume());

        // Asking for exactly the returned deliveries ends the read with the last of them, however
        // far apart they arrive.
        let redelivered = read(
            &mut ingestor,
            &host,
            IngestorBatchRequest {
                max_messages: NonZeroUsize::new(returned_positions.len())
                    .assured("the check returned two positions"),
                batch_timeout: Some(OBSERVATION_BOUND),
            },
        )
        .await;
        assert_eq!(
            payloads(&redelivered),
            vec![b"two".to_vec(), b"three".to_vec()]
        );
        drop(
            script
                .await
                .assured("the server saw ACK, two -NAKs, and the next pull"),
        );
    }

    #[nervix_primitives::test]
    async fn returning_positions_retires_an_open_pull_and_negatively_acknowledges_in_transit_deliveries()
     {
        const FIRST: &str = "$JS.ACK.orders.nervix.1.1.1.0.0";
        const SECOND: &str = "$JS.ACK.orders.nervix.1.2.2.0.0";
        const IN_TRANSIT: &str = "$JS.ACK.orders.nervix.1.3.3.0.0";
        const REDELIVERED: &str = "$JS.ACK.orders.nervix.2.2.4.0.0";
        let server = ScriptedServer::start().await;
        let plan = plan(&server.addr());
        let script = nervix_primitives::task::spawn(async move {
            let (mut connection, old_inbox) = bind(&server).await;
            expect_pull(&mut connection, 3).await;
            // Deliver only 2 of 3 so the pull stays open on old_inbox when batch_timeout fires. One
            // write brings both, so the batch holds both however soon it fires.
            connection
                .deliver_all_for_reply(
                    &old_inbox,
                    [
                        (FIRST.to_owned(), b"one".to_vec()),
                        (SECOND.to_owned(), b"two".to_vec()),
                    ],
                )
                .await;

            // return_positions must open a fresh inbox, retire old_inbox, and -NAK both the
            // in-transit delivery that arrived before drain completed and the returned position.
            let fresh_inbox = connection.expect_subscription().await;
            assert_ne!(fresh_inbox.subject, old_inbox.subject);
            connection
                .deliver_for_reply(&old_inbox, IN_TRANSIT, b"three")
                .await;
            connection.expect_unsub_and_answer_ping(&old_inbox).await;
            answer_settlement(&mut connection, IN_TRANSIT, b"-NAK").await;
            answer_settlement(&mut connection, SECOND, b"-NAK").await;

            // The next pull after the pause must address fresh_inbox, not old_inbox.
            let next_pull = connection.expect_publish().await;
            assert_eq!(next_pull.subject, PULL_SUBJECT);
            assert_eq!(
                next_pull.reply.as_deref(),
                Some(fresh_inbox.subject.as_str()),
                "the pull after return must deliver to the fresh inbox"
            );
            connection
                .deliver_for_reply(&fresh_inbox, REDELIVERED, b"two")
                .await;
            connection
        });

        let host = host();
        let mut ingestor = opened(plan, &host).await;
        let messages = read(
            &mut ingestor,
            &host,
            IngestorBatchRequest {
                max_messages: WINDOW,
                batch_timeout: Some(Duration::from_millis(50)),
            },
        )
        .await;
        assert_eq!(payloads(&messages), vec![b"one".to_vec(), b"two".to_vec()]);

        timeout(
            OBSERVATION_BOUND,
            ingestor.return_positions(&[messages[1].position().clone()]),
        )
        .await
        .assured("return_positions finishes within the bound")
        .assured("return_positions retires the open pull and returns every unconsumed delivery");
        assert!(!ingestor.needs_resume());

        let next = read(&mut ingestor, &host, SEQUENTIAL).await;
        assert_eq!(payloads(&next), vec![b"two".to_vec()]);
        drop(
            script
                .await
                .assured("the server saw inbox replacement, drain, -NAKs, and new pull"),
        );
    }

    #[nervix_primitives::test]
    async fn returning_positions_when_disconnected_or_refused_reports_typed_failure_and_needs_resume()
     {
        const REPLY: &str = "$JS.ACK.orders.nervix.1.1.1.0.0";
        let server = ScriptedServer::start().await;
        let plan = plan(&server.addr());
        let notice = format!("Permissions Violation for Publish to \"{REPLY}\"");
        let notice_for_script = notice.clone();
        let script = nervix_primitives::task::spawn(async move {
            let (mut connection, inbox) = bind(&server).await;
            expect_pull(&mut connection, 1).await;
            connection.deliver_for_reply(&inbox, REPLY, b"one").await;
            let nak = connection.expect_publish().await;
            assert_eq!(nak.subject, REPLY);
            assert_eq!(nak.message, b"-NAK");
            connection.refuse(&notice_for_script).await;
            connection
        });

        let host = host();
        let mut ingestor = opened(plan, &host).await;
        let messages = read(&mut ingestor, &host, SEQUENTIAL).await;
        let position = messages[0].position().clone();

        let refused = timeout(
            OBSERVATION_BOUND,
            ingestor.return_positions(std::slice::from_ref(&position)),
        )
        .await
        .assured("the refusal ends return_positions within the bound")
        .expect_err("a server refusal must fail return_positions");
        assert!(matches!(
            refused.current_context(),
            IngestorError::Misconfigured { connector } if *connector == ConnectorKind::Nats.keyword()
        ));
        assert_eq!(
            refused.downcast_ref::<NatsAnswer>(),
            Some(&NatsAnswer::Refused { notice })
        );
        assert!(
            ingestor.needs_resume(),
            "a failed return invalidates the pull so the host resumes cleanly"
        );

        let disconnected = ingestor
            .return_positions(std::slice::from_ref(&position))
            .await
            .expect_err("no connection can return a delivery once disconnected");
        assert!(matches!(
            disconnected.current_context(),
            IngestorError::Return { connector } if *connector == ConnectorKind::Nats.keyword()
        ));
        assert!(matches!(
            disconnected.downcast_ref::<NatsStreamIngestorError>(),
            Some(NatsStreamIngestorError::Disconnected)
        ));
        drop(script.await.assured("the server refused the -NAK"));
    }
}
