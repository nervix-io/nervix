//! Pulsar topic entities, shared topic qualification, and the emitter implementation.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The topic entities' public exports and shared topic qualification. The emitter
//!   prepares its client from its plan in `open`, creates its producer on first resume and
//!   registers it again when the broker stops holding it. It owns record and property publication,
//!   the bounded receipts a `NO ACK` emitter retains through `finish`, and send and receipt
//!   outcomes, including a message over the broker's announced size limit. The ingestor module
//!   owns its consumers and the message-times module owns the record-to-Pulsar time conversion.
//! - **Depends on.** The connector contract and emitter host handle, vocabulary values, the shared
//!   Pulsar client builder, `error-stack`, Tokio and `pulsar`.
//! - **Must not know.** Runtime batches, relays, branches, schedules, registry state, or another
//!   connector implementation.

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
#![cfg_attr(
    nervix_lint,
    nervix::host_services(
        tls_policy,
        cancellation,
        reason = "the Pulsar topic emitter prepares its client's TLS handshakes under its node's \
                  outward TLS policy and stops its instance on a receive-limit refusal"
    )
)]

mod connection;
mod ingestor;
mod message_times;
mod partition_observation;
pub use partition_observation::{PulsarPartitionObservationError, PulsarTopicPartitionInspector};

impl nervix_connector::ConnectorDeclarations for PulsarTopicEmitter {
    const DEFINED_NAMES: nervix_connector::ConnectorDefinedNames =
        nervix_connector_pulsar_declarations::PulsarDeclarations::DEFINED_NAMES;
}

impl nervix_connector::EmitterConnector for PulsarTopicEmitter {
    const KIND: nervix_models::EmitterEntityKind = Self::KIND;
    type Plan = PulsarTopicEmitterConfig;
    async fn open(plan: Self::Plan, host: EmitterHost) -> EmitterStartResult<Self> {
        Self::prepare(plan, host).await
    }
}

#[cfg(test)]
mod frame_limit_tests;
#[cfg(test)]
mod message_times_tests;
#[cfg(test)]
mod outcome_tests;
#[cfg(test)]
mod receipt_tests;
#[cfg(test)]
mod resume_tests;

use std::future::Future;

use arch_into::ArchInto as _;
use async_trait::async_trait;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use connection::PulsarClientConnection;
pub use connection::{
    PulsarClientError, PulsarReceiveSizeError, PulsarRefusal, validate_client_configuration,
};
use error_stack::Report;
use futures_util::{FutureExt, StreamExt as _, stream::FuturesUnordered};
pub use ingestor::{
    PulsarAckReceipts, PulsarMessageProperties, PulsarOwnedSubscription, PulsarSubscriptionRemoval,
    PulsarTopicIngestor, PulsarTopicIngestorError, PulsarTopicIngestorMessage,
    PulsarTopicIngestorPlan, PulsarTopicIngestorPosition, PulsarTopicIngestorSettings,
    PulsarUnresolvedRequest,
};
use message_times::{PulsarMessageTimeError, PulsarMessageTimes};
use meticulous::OptionExt as _;
#[cfg(test)]
use nervix_connector::EmitterConnector as _;
use nervix_connector::{
    AckConfirmation, BrokerAnswer, BrokerPublishingMode, BrokerVerdict, ClientConfigReader,
    ConfirmationWindow, ConfirmationWindowError, EmitterFinish, EmitterFinishError,
    EmitterFinishResult, EmitterHost, EmitterLifecycle, EmitterLifecycleError, EmitterOpenError,
    EmitterRecord, EmitterRecordId, EmitterStartResult, EmitterWriteError, EntityVerificationError,
    MissingExternalEntity, PerRecordOutcome, RecordEmitter, RecordKey, RejectedEmitterMember,
};
use nervix_connector_pulsar_declarations::{NAMESPACE, PulsarDeclarations};
use nervix_models::{
    ClientConfigEntry, ConnectorKind, ConnectorOutcome, EmitterEntityCapabilities,
    ExternalErrorCode, ExternalOutcomeDeclaration, ExternalResponseCode,
    PULSAR_DELIVERY_DELAY_REFUSAL, PULSAR_MAX_MESSAGE_SIZE_EXCEEDED, PULSAR_NOT_ALLOWED_ERROR,
    PULSAR_OUTBOUND_CAPACITY, PULSAR_TOPIC_SIZE_REFUSAL, PulsarTopicName, Timestamp,
};
use nervix_primitives::{
    sync::{
        Arc, StdArc,
        atomic::{AtomicU64, Ordering},
    },
    task::unconstrained,
    time::{Instant, timeout_at},
};
use pulsar::{
    Error as PulsarError, TokioExecutor,
    error::{
        ConnectionError as PulsarConnectionError, ProducerError as PulsarProducerError,
        ServiceDiscoveryError as PulsarServiceDiscoveryError,
    },
    message::proto::{CommandSendReceipt, ServerError as PulsarServerError},
    producer::{Message as PulsarProducerMessage, ProducerOptions, SendFuture as PulsarSendFuture},
    routing_policy::{CustomRoutingPolicy, RoutingPolicy},
};
use thiserror::Error;

const PULSAR: ConnectorKind = ConnectorKind::Pulsar;
const _: () = assert!(
    PULSAR_OUTBOUND_CAPACITY > 0,
    "make_room reads a receipt only from a full receipt set"
);

/// The entity's declared outbound bound, in the width the driver's channel and the receipt set
/// count in: how many messages the client queues for its connection and how many receipts a NO ACK
/// emitter holds.
fn outbound_capacity() -> usize {
    PULSAR_OUTBOUND_CAPACITY.arch_into()
}

/// The name the broker knows `topic` by: a fully qualified name as written, or a local name placed
/// in its client's namespace, whose default the Pulsar client declaration writes.
fn qualified_topic(config: &[ClientConfigEntry], topic: &PulsarTopicName) -> String {
    let name = topic.as_str();
    if name.contains("://") {
        return name.to_owned();
    }
    let reader = ClientConfigReader::for_connector::<PulsarDeclarations>(config);
    let namespace = reader.defaulted(&NAMESPACE);
    format!("persistent://{namespace}/{name}")
}

/// Why one message is refused for good: sending it again cannot succeed while the broker keeps its
/// configuration.
#[derive(Debug, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "a refused message is a semantic per-record rejection the emitter answers with, \
                  naming the broker's server error as its external code where the broker refused \
                  it and none where the client did"
    )
)]
enum PulsarRecordError {
    /// The client refused the message before writing it, because its metadata and payload
    /// together exceed the maximum message size the broker announced for the connection.
    #[error(
        "{connector} message of {message_bytes} bytes, counting its metadata and properties, \
         exceeds the broker's maximum message size of {maximum} bytes",
        connector = ConnectorKind::Pulsar
    )]
    MessageTooLarge { message_bytes: usize, maximum: u32 },
    /// The broker received the message and refused it as larger than the topic's own
    /// `maxMessageSize` policy allows, which only the broker applies.
    #[error(
        "the {connector} broker does not allow the message: {reason}",
        connector = ConnectorKind::Pulsar
    )]
    AboveTopicMaximum { reason: String },
    /// The broker received the message and refused it as due further ahead than its namespace's or
    /// topic's maximum delivery delay allows.
    #[error(
        "the {connector} broker does not allow the message: {reason}",
        connector = ConnectorKind::Pulsar
    )]
    DelayAboveMaximum { reason: String },
    /// The record's envelope sets a time its message cannot carry.
    #[error(transparent)]
    MessageTime(#[from] PulsarMessageTimeError),
}

impl PulsarRecordError {
    /// The name of the protocol's server error the broker refused the message with, as
    /// `error.external_code` holds it. A message the client or the record's envelope refused never
    /// reached the broker, so it has none.
    fn external_code(&self) -> Option<ExternalErrorCode> {
        match self {
            Self::AboveTopicMaximum { .. } | Self::DelayAboveMaximum { .. } => {
                server_error_code(PulsarServerError::NotAllowedError)
            }
            Self::MessageTooLarge { .. } | Self::MessageTime(_) => None,
        }
    }

    /// The refusal of one message `error` holds, where the outcomes the emitter declares make it a
    /// record rejection: the client's refusal of a message above the broker's announced maximum,
    /// or a `NotAllowedError` whose reason the outcomes name. Any other failure leaves the
    /// message's outcome unknown, a `NotAllowedError` with another reason included.
    fn refused(error: &PulsarError) -> Option<Self> {
        let PulsarError::Producer(PulsarProducerError::Connection(connection)) = error else {
            return None;
        };
        let refusal = match connection {
            PulsarConnectionError::MessageTooLarge {
                size,
                max_message_size,
            } => Self::MessageTooLarge {
                message_bytes: *size,
                maximum: *max_message_size,
            },
            // The broker names the reason in every send error it answers a message with.
            PulsarConnectionError::PulsarError(
                Some(PulsarServerError::NotAllowedError),
                Some(reason),
            ) if reason.starts_with(PULSAR_TOPIC_SIZE_REFUSAL) => Self::AboveTopicMaximum {
                reason: reason.clone(),
            },
            PulsarConnectionError::PulsarError(
                Some(PulsarServerError::NotAllowedError),
                Some(reason),
            ) if reason.starts_with(PULSAR_DELIVERY_DELAY_REFUSAL) => Self::DelayAboveMaximum {
                reason: reason.clone(),
            },
            _ => return None,
        };
        let declared = refusal
            .answer()
            .and_then(|answer| ExternalOutcomeDeclaration::outcome_of(emitter_outcomes(), answer));
        (declared == Some(ConnectorOutcome::RecordRejection)).then_some(refusal)
    }

    /// The refusal as the emitter's outcomes name it: the client's own name for a message above
    /// the announced maximum, and the broker's server error with its reason otherwise. A time the
    /// record's envelope sets is refused before any answer.
    fn answer(&self) -> Option<ExternalResponseCode<'_>> {
        match self {
            Self::MessageTooLarge { .. } => {
                Some(ExternalResponseCode::Code(PULSAR_MAX_MESSAGE_SIZE_EXCEEDED))
            }
            Self::AboveTopicMaximum { reason } | Self::DelayAboveMaximum { reason } => {
                Some(ExternalResponseCode::CodeWithText {
                    code: PULSAR_NOT_ALLOWED_ERROR,
                    text: reason,
                })
            }
            Self::MessageTime(_) => None,
        }
    }

    /// The rejection of record `record` this refusal ends: a message larger than the broker or its
    /// topic takes is over the destination's limit, a time the message cannot carry is a value
    /// the destination cannot hold, and every other refusal is the broker's.
    fn rejected(
        &self,
        record: EmitterRecordId,
        occurred_at: Timestamp,
    ) -> RejectedEmitterMember<EmitterRecordId> {
        let message = self.to_string();
        match self {
            Self::MessageTooLarge { .. } | Self::AboveTopicMaximum { .. } => {
                RejectedEmitterMember::over_destination_limit(
                    record,
                    occurred_at,
                    message,
                    self.external_code(),
                )
            }
            Self::MessageTime(_) => {
                RejectedEmitterMember::unrepresentable(record, occurred_at, message)
            }
            Self::DelayAboveMaximum { .. } => {
                RejectedEmitterMember::external(record, occurred_at, message, self.external_code())
            }
        }
    }

    /// The broker's verdict on a message it or the client refused for good. A record's times are
    /// checked before its message exists, so no answer refuses one.
    fn verdict(&self) -> BrokerVerdict {
        let message = self.to_string();
        let external_code = self.external_code();
        match self {
            Self::MessageTooLarge { .. } | Self::AboveTopicMaximum { .. } => {
                BrokerVerdict::OverDestinationLimit {
                    message,
                    external_code,
                }
            }
            Self::DelayAboveMaximum { .. } | Self::MessageTime(_) => BrokerVerdict::Rejected {
                message,
                external_code,
            },
        }
    }
}

/// The outcomes the PULSAR TOPIC emitter declares beside its external code.
fn emitter_outcomes() -> &'static [ExternalOutcomeDeclaration] {
    let declaration = EmitterEntityCapabilities::of(PulsarTopicEmitter::KIND)
        .external_code
        .assured("the PULSAR TOPIC emitter declares its external code");
    declaration.outcomes
}

/// A server error of the Pulsar protocol as `error.external_code` holds it: the name the protocol
/// gives its value, such as `NotAllowedError`.
fn server_error_code(error: PulsarServerError) -> Option<ExternalErrorCode> {
    ExternalErrorCode::new(error.as_str_name())
}

/// The server error the broker answered `error` with, as `error.external_code` holds it, where the
/// broker answered with one.
fn answered_server_error(error: &PulsarError) -> Option<ExternalErrorCode> {
    let server_error = match error {
        PulsarError::Connection(PulsarConnectionError::PulsarError(code, _))
        | PulsarError::Producer(PulsarProducerError::Connection(
            PulsarConnectionError::PulsarError(code, _),
        ))
        // The lookup of the topic that precedes a registration.
        | PulsarError::ServiceDiscovery(PulsarServiceDiscoveryError::Query(code, _)) => code,
        _ => return None,
    };
    server_error.and_then(server_error_code)
}

/// What a failed send, or a failed receipt for a sent message, means for the record it carried.
#[derive(Debug)]
enum PulsarSendFailure {
    /// The message is refused for good, so the record follows the emitter's error arms.
    Rejected(PulsarRecordError),
    /// The client, its connection or the broker failed, so the record's outcome is unknown and the
    /// attempt is retried.
    Infrastructure(PulsarError),
}

impl From<PulsarError> for PulsarSendFailure {
    fn from(error: PulsarError) -> Self {
        match PulsarRecordError::refused(&error) {
            Some(rejection) => Self::Rejected(rejection),
            None => Self::Infrastructure(error),
        }
    }
}

/// A refusal of the broker the outcomes the emitter declares make the setup's, and what it says
/// about the emitter's topic: that it does not exist, or that the client's role may not use it. A
/// refused credential says nothing about the topic.
struct PulsarSetupRefusal {
    verification: Option<EntityVerificationError>,
    refusal: PulsarRefusal,
}

impl PulsarSetupRefusal {
    /// The refusal `error` holds of a registration, a lookup or a message for `topic`, where the
    /// emitter's outcomes make it the setup's.
    fn of(error: &PulsarError, topic: &str) -> Option<Self> {
        let refusal = PulsarRefusal::of_request(error)?;
        if refusal.outcome(emitter_outcomes()) != ConnectorOutcome::Misconfiguration {
            return None;
        }
        let name = topic.to_owned();
        let verification = match refusal.error {
            Some(PulsarServerError::TopicNotFound) => {
                Some(EntityVerificationError::Missing(MissingExternalEntity {
                    kind: "topic",
                    name,
                }))
            }
            Some(PulsarServerError::AuthorizationError) => Some(EntityVerificationError::Refused {
                kind: "topic",
                name,
            }),
            _ => None,
        };
        Some(Self {
            verification,
            refusal,
        })
    }

    /// The failure this refusal ends, under `context`: what it says about the topic, with the
    /// broker's refusal beneath it.
    fn report<C: error_stack::Context>(self, context: C) -> Report<C> {
        let answered = Report::new(PulsarBrokerAnswered {
            refusal: self.refusal,
        });
        match self.verification {
            Some(verification) => answered
                .change_context(verification)
                .change_context(context),
            None => answered.change_context(context),
        }
    }

    /// The emitter's open error for this refusal, which names a missing topic.
    fn open_error(&self) -> EmitterOpenError {
        let connector = PULSAR.keyword();
        match &self.verification {
            Some(EntityVerificationError::Missing(entity)) => {
                EmitterOpenError::MissingExternalEntity {
                    connector,
                    entity: entity.clone(),
                }
            }
            Some(
                EntityVerificationError::Refused { .. }
                | EntityVerificationError::Incompatible { .. }
                | EntityVerificationError::Unavailable { .. },
            )
            | None => EmitterOpenError::DestinationMisconfigured { connector },
        }
    }
}

/// The broker's refusal, as the cause beneath the failure it ends.
#[derive(Debug, Error)]
#[error("the {connector} broker answered {refusal}", connector = ConnectorKind::Pulsar)]
struct PulsarBrokerAnswered {
    refusal: PulsarRefusal,
}

/// What one Pulsar emitter publishes through: its client entries, topic and publishing mode.
///
/// The outward TLS policy its client's handshakes take reaches the emitter through its host
/// handle.
pub struct PulsarTopicEmitterConfig {
    pub config: Vec<ClientConfigEntry>,
    pub topic: PulsarTopicName,
    pub mode: BrokerPublishingMode,
    pub partition_from_branch: bool,
}

struct PulsarProducerPreparation {
    connection: connection::PreparedPulsarClient,
    topic: String,
    policy: RoutingPolicy,
}

/// Preparation and the live producer occupy the same slot. Only startup data is boxed, so a
/// ready emitter keeps the native producer's inline footprint and allocation behavior.
#[expect(
    clippy::large_enum_variant,
    reason = "the live native producer stays inline; only temporary startup preparation is boxed"
)]
enum PulsarProducerState {
    Prepared(Box<PulsarProducerPreparation>),
    Ready(pulsar::Producer<TokioExecutor>),
}

pub struct PulsarTopicEmitter {
    producer: PulsarProducerState,
    publishing: PulsarPublishing,
}

enum PulsarPublishing {
    NoAck(UnconfirmedPulsarPublication),
    Ack(AckConfirmation),
    RoutedNoAck {
        receipts: Box<UnconfirmedPulsarPublication>,
        selected: Arc<AtomicU64>,
    },
    RoutedAck {
        settings: AckConfirmation,
        selected: Arc<AtomicU64>,
    },
}

enum PulsarPublicationRef<'a> {
    NoAck(&'a mut UnconfirmedPulsarPublication),
    Ack(AckConfirmation),
}

/// The SDK reads the selected ordinal synchronously in send_non_blocking, before its first
/// await, while the emitter exclusively borrows the producer. The selected atomic satisfies the
/// SDK's Sync callback contract; it is not an inter-task publication or a synchronization signal.
struct BranchPartitionRouting {
    selected: Arc<AtomicU64>,
}

impl CustomRoutingPolicy for BranchPartitionRouting {
    fn route(&self, _message: &PulsarProducerMessage, num_producers: usize) -> usize {
        assert!(
            num_producers > 0,
            "the SDK installs at least one topic producer"
        );
        let count: u64 = num_producers.arch_into();
        (self.selected.load(Ordering::Relaxed) % count).arch_into()
    }
}

impl PulsarPublishing {
    fn parts(&mut self) -> (PulsarPublicationRef<'_>, Option<&AtomicU64>) {
        match self {
            Self::NoAck(receipts) => (PulsarPublicationRef::NoAck(receipts), None),
            Self::Ack(settings) => (PulsarPublicationRef::Ack(*settings), None),
            Self::RoutedNoAck { receipts, selected } => {
                (PulsarPublicationRef::NoAck(receipts), Some(selected))
            }
            Self::RoutedAck { settings, selected } => {
                (PulsarPublicationRef::Ack(*settings), Some(selected))
            }
        }
    }
}

impl BranchPartitionRouting {
    fn select(selected: Option<&AtomicU64>, source_partition: Option<u64>) {
        if let Some(selected) = selected {
            selected.store(
                source_partition
                    .verified("an explicit partition envelope retains its source ordinal"),
                Ordering::Relaxed,
            );
        }
    }
}

impl From<BrokerPublishingMode> for PulsarPublishing {
    fn from(mode: BrokerPublishingMode) -> Self {
        match mode {
            BrokerPublishingMode::NoAck => Self::NoAck(UnconfirmedPulsarPublication::default()),
            BrokerPublishingMode::Ack(settings) => Self::Ack(settings),
        }
    }
}

/// The receipts of records delivered at producer acceptance. This state belongs to one emitter
/// task, and keeps no record payload or upstream acknowledgement.
struct UnconfirmedPulsarPublication<A = PulsarSendFuture> {
    receipts: FuturesUnordered<A>,
    failure: Option<PulsarError>,
}

impl<A> Default for UnconfirmedPulsarPublication<A> {
    fn default() -> Self {
        Self {
            receipts: FuturesUnordered::new(),
            failure: None,
        }
    }
}

impl UnconfirmedPulsarPublication {
    async fn publish(
        &mut self,
        producer: &mut pulsar::Producer<TokioExecutor>,
        records: Vec<EmitterRecord>,
        selected: Option<&AtomicU64>,
    ) -> PerRecordOutcome<EmitterRecordId> {
        self.collect_ready();
        let mut outcome = PerRecordOutcome::with_capacity(records.len());
        for record in records {
            nervix_primitives::task::consume_budget().await;
            let record_id = record.id;
            let occurred_at = record.occurred_at;
            let source_partition = record.source_partition();
            let message = match PulsarTopicEmitter::message(record) {
                Ok(message) => message,
                Err(rejection) => {
                    outcome.reject(PulsarTopicEmitter::rejected(
                        record_id,
                        occurred_at,
                        &rejection,
                    ));
                    continue;
                }
            };
            self.make_room().await;
            BranchPartitionRouting::select(selected, source_partition);
            let sent = producer.send_non_blocking(message).await;
            match sent.map_err(PulsarSendFailure::from) {
                Ok(receipt) => {
                    self.retain(receipt);
                    outcome.deliver(record_id);
                }
                Err(PulsarSendFailure::Rejected(rejection)) => {
                    outcome.reject(PulsarTopicEmitter::rejected(
                        record_id,
                        occurred_at,
                        &rejection,
                    ));
                }
                Err(PulsarSendFailure::Infrastructure(error)) => {
                    outcome.fail(PulsarTopicEmitter::publish_error(error, producer.topic()));
                    return outcome;
                }
            }
        }
        self.collect_ready();
        outcome
    }
}

impl<A> UnconfirmedPulsarPublication<A>
where
    A: Future<Output = Result<CommandSendReceipt, PulsarError>> + Unpin,
{
    fn retain(&mut self, receipt: A) {
        assert!(
            self.receipts.len() < outbound_capacity(),
            "make_room provides a slot before the emitter hands another record over"
        );
        self.receipts.push(receipt);
    }

    /// Receipt bookkeeping shares the driver's outbound channel capacity. A full set applies
    /// backpressure before another hand-over; records already accepted retain their NO ACK
    /// completion point. The driver's operation timeout bounds each outstanding receipt.
    async fn make_room(&mut self) {
        self.collect_ready();
        if self.receipts.len() == outbound_capacity() {
            let answer =
                self.receipts.next().await.verified(
                    "the receipt set holds the nonzero outbound capacity before this read",
                );
            self.record_answer(answer);
        }
    }

    fn record_answer(&mut self, answer: Result<CommandSendReceipt, PulsarError>) {
        if let Err(error) = answer
            && self.failure.is_none()
        {
            self.failure = Some(error);
        }
    }

    /// Visit each retained future once without waiting. A stream's own cooperative poll budget
    /// can return Pending before visiting every future, so counting at an expired deadline needs
    /// this complete pass of at most PULSAR_OUTBOUND_CAPACITY futures. Keeping it synchronous
    /// also leaves every pending receipt in its
    /// owner if the surrounding finish is cancelled at an await.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "polls the external Pulsar driver's receipt futures without \
                                   waiting; their implementations belong to the driver")
    )]
    fn collect_ready(&mut self) {
        let receipts = std::mem::take(&mut self.receipts);
        for mut receipt in receipts {
            match unconstrained(&mut receipt).now_or_never() {
                Some(answer) => self.record_answer(answer),
                None => self.receipts.push(receipt),
            }
        }
    }

    async fn finish(&mut self, deadline: Instant) -> EmitterFinishResult {
        let had_receipts = !self.receipts.is_empty();
        if Instant::now() >= deadline {
            self.collect_ready();
            return self.finish_outcome(had_receipts);
        }
        self.collect_ready();
        while !self.receipts.is_empty() {
            nervix_primitives::task::consume_budget().await;
            match nervix_primitives::declare_timer!(
                deadline,
                "Bounds the wait by the operation's deadline",
                timeout_at(deadline, self.receipts.next())
            )
            .await
            {
                Ok(Some(answer)) => self.record_answer(answer),
                Ok(None) => break,
                Err(_) => {
                    self.collect_ready();
                    return self.finish_outcome(had_receipts);
                }
            }
        }
        self.finish_outcome(had_receipts)
    }

    fn finish_outcome(&mut self, had_receipts: bool) -> EmitterFinishResult {
        if !self.receipts.is_empty() {
            return Err(self.failed(EmitterFinishError::Unsent {
                connector: PULSAR.keyword(),
                records: self.receipts.len().arch_into(),
            }));
        }
        if self.failure.is_some() {
            return Err(self.failed(EmitterFinishError::Flush {
                connector: PULSAR.keyword(),
            }));
        }
        if had_receipts {
            Ok(EmitterFinish::Flushed)
        } else {
            Ok(EmitterFinish::NothingHeld)
        }
    }

    fn failed(&mut self, context: EmitterFinishError) -> Report<EmitterFinishError> {
        match self.failure.take() {
            Some(source) => {
                let message = source.to_string();
                Report::new(source)
                    .change_context(context)
                    .attach_printable(message)
            }
            None => Report::new(context),
        }
    }
}

impl PulsarTopicEmitter {
    async fn prepare(
        config: PulsarTopicEmitterConfig,
        host: EmitterHost,
    ) -> EmitterStartResult<Self> {
        // The node's outward TLS policy is taken first, before anything the configuration says is
        // read.
        let tls_policy = host.tls_policy();
        if let BrokerPublishingMode::Ack(settings) = config.mode
            && Instant::now().checked_add(settings.timeout).is_none()
        {
            let error = ConfirmationWindowError::DeadlineOutOfRange {
                timeout: settings.timeout,
            };
            let message = error.to_string();
            return Err(Report::new(error)
                .change_context(EmitterOpenError::InvalidConfiguration {
                    connector: PULSAR.keyword(),
                })
                .attach_printable(message));
        }
        let selected = config
            .partition_from_branch
            .then(|| Arc::new(AtomicU64::new(0)));
        let policy = match &selected {
            Some(selected) => RoutingPolicy::Custom(StdArc::new(BranchPartitionRouting {
                selected: Arc::clone(selected),
            })),
            None => RoutingPolicy::RoundRobin,
        };
        let operation_timeout = match config.mode {
            BrokerPublishingMode::NoAck => None,
            BrokerPublishingMode::Ack(settings) => Some(settings.timeout),
        };
        let connection = PulsarClientConnection::new(
            &config.config,
            operation_timeout,
            &tls_policy,
            host.client_receive_stop(),
        )
        .prepare()
        .map_err(Self::client_error)?;
        let topic_name = qualified_topic(&config.config, &config.topic);
        let publishing = match (config.mode, selected) {
            (mode, None) => mode.into(),
            (BrokerPublishingMode::NoAck, Some(selected)) => PulsarPublishing::RoutedNoAck {
                receipts: Box::default(),
                selected,
            },
            (BrokerPublishingMode::Ack(settings), Some(selected)) => {
                PulsarPublishing::RoutedAck { settings, selected }
            }
        };
        Ok(Self {
            producer: PulsarProducerState::Prepared(Box::new(PulsarProducerPreparation {
                connection,
                topic: topic_name,
                policy,
            })),
            publishing,
        })
    }

    /// Every way an ACK publish ends goes through the shared window, which settles answers
    /// already given before returning a driver, enqueue or timeout failure.
    async fn publish_confirmed(
        producer: &mut pulsar::Producer<TokioExecutor>,
        records: Vec<EmitterRecord>,
        settings: AckConfirmation,
        selected: Option<&AtomicU64>,
    ) -> PerRecordOutcome<EmitterRecordId> {
        let topic = producer.topic().to_owned();
        let mut window = ConfirmationWindow::new(PULSAR.keyword(), settings, records.len());
        for record in records {
            nervix_primitives::task::consume_budget().await;
            let record_id = record.id;
            let occurred_at = record.occurred_at;
            let source_partition = record.source_partition();
            let message = match Self::message(record) {
                Ok(message) => message,
                Err(rejection) => {
                    window.reject(Self::rejected(record_id, occurred_at, &rejection));
                    continue;
                }
            };
            BranchPartitionRouting::select(selected, source_partition);
            let sent = producer.send_non_blocking(message).await;
            let receipt = match sent.map_err(PulsarSendFailure::from) {
                Ok(receipt) => receipt,
                Err(PulsarSendFailure::Rejected(rejection)) => {
                    window.reject(Self::rejected(record_id, occurred_at, &rejection));
                    continue;
                }
                Err(PulsarSendFailure::Infrastructure(error)) => {
                    return window.fail(Self::publish_error(error, &topic));
                }
            };
            let answer = receipt.map(|answer| Self::broker_answer(answer, &topic));
            if let Err(failure) = window.admit(record_id, occurred_at, answer).await {
                return window.fail(failure);
            }
        }
        window.finish().await
    }

    fn broker_answer(answer: Result<CommandSendReceipt, PulsarError>, topic: &str) -> BrokerAnswer {
        match answer.map_err(PulsarSendFailure::from) {
            Ok(_receipt) => Ok(BrokerVerdict::Confirmed),
            Err(PulsarSendFailure::Rejected(rejection)) => Ok(rejection.verdict()),
            Err(PulsarSendFailure::Infrastructure(error)) => Err(Self::publish_error(error, topic)),
        }
    }

    /// The producer message of `record`, or why `record` cannot be one.
    fn message(record: EmitterRecord) -> Result<PulsarProducerMessage, PulsarRecordError> {
        let times = PulsarMessageTimes::of(&record)?;
        let (partition_key, partition_key_b64_encoded) = match record.key() {
            None => (None, None),
            Some(RecordKey::String(key)) => (Some(key.clone()), None),
            Some(RecordKey::Bytes(key)) => (Some(STANDARD.encode(key)), Some(true)),
        };
        Ok(PulsarProducerMessage {
            payload: record.payload,
            properties: record.headers.into_iter().collect(),
            partition_key,
            partition_key_b64_encoded,
            event_time: times.event_time,
            deliver_at_time: times.deliver_at_time,
            ..Default::default()
        })
    }

    fn rejected(
        record: EmitterRecordId,
        occurred_at: Timestamp,
        rejection: &PulsarRecordError,
    ) -> RejectedEmitterMember<EmitterRecordId> {
        rejection.rejected(record, occurred_at)
    }

    /// A client that did not connect: one its configuration cannot describe is invalid, one whose
    /// credential the broker refuses is misconfigured, and any other could not be initialized. An
    /// emitter shows the message its emitter attached, so the failure's whole chain is what its
    /// status says.
    fn client_error(error: Report<PulsarClientError>) -> Report<EmitterOpenError> {
        let connector = PULSAR.keyword();
        let failure = error.current_context();
        let context = match failure {
            PulsarClientError::Configuration => {
                EmitterOpenError::InvalidConfiguration { connector }
            }
            PulsarClientError::Refused { .. } | PulsarClientError::NotOpened => {
                match failure.outcome(emitter_outcomes()) {
                    ConnectorOutcome::Misconfiguration => {
                        EmitterOpenError::DestinationMisconfigured { connector }
                    }
                    ConnectorOutcome::Transient | ConnectorOutcome::RecordRejection => {
                        EmitterOpenError::Initialize { connector }
                    }
                }
            }
        };
        let description = format!("{error:#}");
        error.change_context(context).attach_printable(description)
    }

    /// A producer its broker did not take for `topic`, or a connection that did not open for it. A
    /// refusal the emitter's outcomes make the setup's says what it found of the topic: that it
    /// does not exist, or that the client's role may not use it.
    fn start_error(error: PulsarError, topic: &str) -> Report<EmitterOpenError> {
        // The broker's server error stays with the failure, so a record the emitter gives up on
        // while its broker refuses the producer names it as `error.external_code`.
        let code = answered_server_error(&error);
        let failure = match PulsarSetupRefusal::of(&error, topic) {
            Some(refusal) => {
                let context = refusal.open_error();
                refusal.report(context)
            }
            None => {
                let message = error.to_string();
                let mut failure = Report::new(error).change_context(EmitterOpenError::Initialize {
                    connector: PULSAR.keyword(),
                });
                if let Some(code) = code {
                    failure = failure.attach(code);
                }
                return failure.attach_printable(message);
            }
        };
        match code {
            Some(code) => failure.attach(code),
            None => failure,
        }
    }

    /// A resume that failed to open what it needs, which the open error's outcome classifies: the
    /// setup's where the broker refused the client's setup, and transient otherwise.
    fn resume_failure(error: Report<EmitterOpenError>) -> Report<EmitterLifecycleError> {
        let connector = PULSAR.keyword();
        let context = match error.current_context().outcome() {
            ConnectorOutcome::Misconfiguration => {
                EmitterLifecycleError::ResumeMisconfigured { connector }
            }
            ConnectorOutcome::Transient | ConnectorOutcome::RecordRejection => {
                EmitterLifecycleError::Resume { connector }
            }
        };
        error.change_context(context)
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "formats the typed external Pulsar driver failure; no \
                                   internal runtime ownership is inferred")
    )]
    fn publish_error(error: PulsarError, topic: &str) -> Report<EmitterWriteError> {
        // The broker's server error stays with the failure, so a record the emitter gives up on
        // names it as `error.external_code`.
        let code = answered_server_error(&error);
        let connector = PULSAR.keyword();
        // A message the producer registers again for can find its topic gone, or its role refused.
        let failure = match PulsarSetupRefusal::of(&error, topic) {
            Some(refusal) => refusal.report(EmitterWriteError::Misconfigured { connector }),
            None => {
                let message = error.to_string();
                let mut failure =
                    Report::new(error).change_context(EmitterWriteError::Publish { connector });
                if let Some(code) = code {
                    failure = failure.attach(code);
                }
                return failure.attach_printable(message);
            }
        };
        match code {
            Some(code) => failure.attach(code),
            None => failure,
        }
    }
}

impl PulsarTopicEmitter {
    pub const KIND: nervix_models::EmitterEntityKind =
        nervix_models::EmitterEntityKind::Pulsar(nervix_models::PulsarEmitterEntity::Topic);
}

#[async_trait]
impl EmitterLifecycle for PulsarTopicEmitter {
    fn kind(&self) -> nervix_models::EmitterEntityKind {
        Self::KIND
    }

    /// The emitter has no producer yet, or its broker no longer holds the one it has: the
    /// connection ended, or the broker closed the producer. Nothing is sent meanwhile, because a
    /// broker answers no message of a producer it does not hold.
    fn needs_resume(&mut self) -> bool {
        match &self.producer {
            PulsarProducerState::Prepared(_) => true,
            PulsarProducerState::Ready(producer) => !producer.is_registered(),
        }
    }

    /// The first resume connects and opens the producer. Every later one registers that same
    /// producer again, so its broker goes on with the producer it knew.
    fn resume(
        &mut self,
    ) -> nervix_connector::EmitterLifecycleStep<'_, nervix_connector::EmitterResume> {
        if !self.needs_resume() {
            return nervix_connector::EmitterLifecycleStep::ready(Ok(
                nervix_connector::EmitterResume::Ready,
            ));
        }
        nervix_connector::EmitterLifecycleStep::run(async move {
            match &mut self.producer {
                PulsarProducerState::Prepared(prepared) => {
                    let PulsarProducerPreparation {
                        connection,
                        topic,
                        policy,
                    } = prepared.as_ref();
                    let client = match connection.open().await {
                        Ok(client) => client,
                        Err(error) => return Err(Self::resume_failure(Self::client_error(error))),
                    };
                    let built = client
                        .producer()
                        .with_topic(topic.clone())
                        .with_options(ProducerOptions {
                            routing_policy: Some(policy.clone()),
                            ..ProducerOptions::default()
                        })
                        .build()
                        .await;
                    let producer = match built {
                        Ok(producer) => producer,
                        Err(error) => {
                            return Err(Self::resume_failure(Self::start_error(error, topic)));
                        }
                    };
                    self.producer = PulsarProducerState::Ready(producer);
                }
                PulsarProducerState::Ready(producer) => {
                    let topic = producer.topic().to_owned();
                    if let Err(error) = producer.reconnect().await {
                        return Err(Self::resume_failure(Self::start_error(error, &topic)));
                    }
                }
            }
            Ok(nervix_connector::EmitterResume::Ready)
        })
    }

    /// Producer acceptance completes NO ACK records, while finish waits for their receipts before
    /// dropping the producer. An ACK publish already settled all answers it could observe.
    async fn finish(&mut self, deadline: Instant) -> EmitterFinishResult {
        let (publishing, _) = self.publishing.parts();
        match publishing {
            PulsarPublicationRef::NoAck(receipts) => receipts.finish(deadline).await,
            PulsarPublicationRef::Ack(_) => Ok(EmitterFinish::NothingHeld),
        }
    }
}

#[async_trait]
impl RecordEmitter for PulsarTopicEmitter {
    async fn publish(&mut self, records: Vec<EmitterRecord>) -> PerRecordOutcome<EmitterRecordId> {
        let producer = match &mut self.producer {
            PulsarProducerState::Prepared(_) => None,
            PulsarProducerState::Ready(producer) => Some(producer),
        }
        .verified("the host resumes the emitter before publishing");
        let (publishing, selected) = self.publishing.parts();
        let settings = match publishing {
            PulsarPublicationRef::NoAck(receipts) => {
                return receipts.publish(producer, records, selected).await;
            }
            PulsarPublicationRef::Ack(settings) => settings,
        };
        Self::publish_confirmed(producer, records, settings, selected).await
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::{num::NonZeroUsize, time::Duration};

    use futures_util::SinkExt as _;
    use meticulous::ResultExt as _;
    use nervix_connector::RecordEnvelope;
    use nervix_connector_fake::FakeEmitterHost;
    use nervix_models::RejectedErrorClass;
    use nervix_primitives::{
        net::{TcpListener, TcpStream},
        sync::{CancellationToken, mpsc},
        time::sleep,
    };
    use pulsar::message::{
        Codec as PulsarCodec, Message as PulsarFrame,
        proto::{
            BaseCommand, CommandConnected, CommandLookupTopicResponse,
            CommandPartitionedTopicMetadataResponse, CommandPong, CommandProducerSuccess,
            CommandSendError, CommandSendReceipt, CommandSuccess, MessageIdData, MessageMetadata,
            base_command::Type as CommandType,
            command_lookup_topic_response::LookupType as TopicLookupType,
            command_partitioned_topic_metadata_response::LookupType as PartitionLookupType,
        },
    };
    use tokio_util::codec::Framed;

    use super::*;

    /// The error a failed send or receipt carries when the broker answers with `kind`.
    fn server_error(kind: PulsarServerError, reason: Option<&str>) -> PulsarError {
        PulsarError::Producer(PulsarProducerError::Connection(
            PulsarConnectionError::PulsarError(Some(kind), reason.map(str::to_string)),
        ))
    }

    fn entry(key: &str, value: &str) -> ClientConfigEntry {
        ClientConfigEntry {
            key: key.to_string(),
            value: value.to_string(),
        }
    }

    fn rejection(error: PulsarError) -> PulsarRecordError {
        match PulsarSendFailure::from(error) {
            PulsarSendFailure::Rejected(rejection) => rejection,
            PulsarSendFailure::Infrastructure(error) => {
                panic!("expected a record rejection, got the infrastructure failure {error}")
            }
        }
    }

    fn is_infrastructure(error: PulsarError) -> bool {
        matches!(
            PulsarSendFailure::from(error),
            PulsarSendFailure::Infrastructure(_)
        )
    }

    fn topic(name: &str) -> PulsarTopicName {
        PulsarTopicName::parse(name).assured("each fixture is a valid Pulsar topic")
    }

    /// The topic the classification fixtures name.
    const ORDERS: &str = "persistent://public/default/orders";

    #[test]
    fn a_local_topic_is_qualified_by_its_clients_namespace_or_the_declared_default() {
        assert_eq!(
            qualified_topic(&[], &topic("events")),
            "persistent://public/default/events"
        );
        assert_eq!(
            qualified_topic(&[entry("namespace", "tenant/ns")], &topic("events")),
            "persistent://tenant/ns/events"
        );
        assert_eq!(
            qualified_topic(
                &[entry("namespace", "tenant/ns")],
                &topic("non-persistent://other/ns/events")
            ),
            "non-persistent://other/ns/events"
        );
        assert_eq!(
            qualified_topic(&[], &topic("persistent://tenant/ns/events")),
            "persistent://tenant/ns/events"
        );
    }

    #[test]
    fn a_message_above_the_announced_maximum_is_rejected_with_its_size_and_the_limit() {
        let refused = rejection(PulsarError::Producer(PulsarProducerError::Connection(
            PulsarConnectionError::MessageTooLarge {
                size: 1_200_163,
                max_message_size: 1_048_576,
            },
        )));

        assert_eq!(
            refused,
            PulsarRecordError::MessageTooLarge {
                message_bytes: 1_200_163,
                maximum: 1_048_576,
            }
        );
        assert_eq!(
            refused.to_string(),
            "PULSAR message of 1200163 bytes, counting its metadata and properties, exceeds the \
             broker's maximum message size of 1048576 bytes"
        );
        assert_eq!(
            refused.external_code(),
            None,
            "the client refused the message before any broker answered it"
        );
    }

    #[test]
    fn a_message_above_the_topic_maximum_is_over_the_destination_limit_with_the_broker_reason() {
        let refused = rejection(server_error(
            PulsarServerError::NotAllowedError,
            Some("Exceed maximum message size"),
        ));

        assert_eq!(
            refused,
            PulsarRecordError::AboveTopicMaximum {
                reason: "Exceed maximum message size".to_string(),
            }
        );
        assert_eq!(
            refused.to_string(),
            "the PULSAR broker does not allow the message: Exceed maximum message size"
        );
        assert_eq!(
            refused.external_code(),
            ExternalErrorCode::new("NotAllowedError"),
            "the broker's refusal carries the name of its server error"
        );
        assert_eq!(
            refused.verdict(),
            BrokerVerdict::OverDestinationLimit {
                message: refused.to_string(),
                external_code: ExternalErrorCode::new("NotAllowedError"),
            }
        );
    }

    #[test]
    fn a_message_due_beyond_the_maximum_delivery_delay_is_refused() {
        let reason = "Exceeds max allowed delivery delay of 3600000 milliseconds";
        let refused = rejection(server_error(
            PulsarServerError::NotAllowedError,
            Some(reason),
        ));

        assert_eq!(
            refused,
            PulsarRecordError::DelayAboveMaximum {
                reason: reason.to_string(),
            }
        );
        assert_eq!(
            refused.verdict(),
            BrokerVerdict::Rejected {
                message: refused.to_string(),
                external_code: ExternalErrorCode::new("NotAllowedError"),
            }
        );
    }

    /// Only the reasons the emitter's outcomes name refuse a message for good. A shadow topic's
    /// refusal of every message the emitter sends says nothing about the message, so the record is
    /// retried.
    #[test]
    fn a_message_the_broker_does_not_allow_for_a_reason_no_outcome_names_is_retried() {
        assert!(is_infrastructure(server_error(
            PulsarServerError::NotAllowedError,
            Some("Cannot send messages to a shadow topic"),
        )));
    }

    /// Every rejection the emitter makes of a message is one its declared outcomes name.
    #[test]
    fn each_refusal_of_a_message_is_a_rejection_the_emitter_declares() {
        let rejections = [
            rejection(PulsarError::Producer(PulsarProducerError::Connection(
                PulsarConnectionError::MessageTooLarge {
                    size: 2048,
                    max_message_size: 1024,
                },
            ))),
            rejection(server_error(
                PulsarServerError::NotAllowedError,
                Some("Exceed maximum message size: 2048 > 1024"),
            )),
            rejection(server_error(
                PulsarServerError::NotAllowedError,
                Some("Exceeds max allowed delivery delay of 1000 milliseconds"),
            )),
        ];
        for refused in rejections {
            let answer = refused.answer().assured("a refused message has an answer");
            assert_eq!(
                ExternalOutcomeDeclaration::outcome_of(emitter_outcomes(), answer),
                Some(ConnectorOutcome::RecordRejection),
                "{refused}"
            );
        }
    }

    #[test]
    fn checksum_failure_remains_an_infrastructure_failure() {
        assert!(is_infrastructure(server_error(
            PulsarServerError::ChecksumError,
            Some("Checksum failed on the broker"),
        )));
    }

    /// A failure the broker answered with a server error keeps its name, which a record the
    /// emitter gives up on reports as `error.external_code`; a failure no broker answered has none.
    #[test]
    fn a_failure_the_broker_answered_keeps_its_server_error() {
        let answered = PulsarTopicEmitter::publish_error(
            server_error(
                PulsarServerError::PersistenceError,
                Some("the bookies could not store the message"),
            ),
            ORDERS,
        );
        assert_eq!(
            answered.downcast_ref::<ExternalErrorCode>(),
            ExternalErrorCode::new("PersistenceError").as_ref()
        );
        let refused_lookup = PulsarTopicEmitter::start_error(
            PulsarError::ServiceDiscovery(PulsarServiceDiscoveryError::Query(
                Some(PulsarServerError::ServiceNotReady),
                Some("the topic moves to another broker".to_string()),
            )),
            ORDERS,
        );
        assert_eq!(
            refused_lookup.downcast_ref::<ExternalErrorCode>(),
            ExternalErrorCode::new("ServiceNotReady").as_ref()
        );

        let unanswered = PulsarTopicEmitter::publish_error(
            PulsarError::Producer(PulsarProducerError::Connection(
                PulsarConnectionError::Disconnected,
            )),
            ORDERS,
        );
        assert_eq!(unanswered.downcast_ref::<ExternalErrorCode>(), None);
        let unanswered_start = PulsarTopicEmitter::start_error(
            PulsarError::Producer(PulsarProducerError::Connection(
                PulsarConnectionError::Disconnected,
            )),
            ORDERS,
        );
        assert_eq!(unanswered_start.downcast_ref::<ExternalErrorCode>(), None);
    }

    /// A credential the broker refuses after the connection opened, as an answer to a lookup, is
    /// the emitter's setup too, though it says nothing about the topic.
    #[test]
    fn a_credential_refused_after_the_connection_is_the_setups_without_naming_the_topic() {
        let refused = PulsarTopicEmitter::resume_failure(PulsarTopicEmitter::start_error(
            PulsarError::ServiceDiscovery(PulsarServiceDiscoveryError::Query(
                Some(PulsarServerError::AuthenticationError),
                Some("the token expired".to_string()),
            )),
            ORDERS,
        ));
        assert_eq!(
            refused.current_context(),
            &EmitterLifecycleError::ResumeMisconfigured {
                connector: PULSAR.keyword()
            }
        );
        assert_eq!(refused.downcast_ref::<EntityVerificationError>(), None);
        assert_eq!(
            refused.downcast_ref::<ExternalErrorCode>(),
            ExternalErrorCode::new("AuthenticationError").as_ref()
        );
    }

    /// A broker that does not have the topic, and creates none in its namespace, answers the
    /// producer's registration or the lookup before it with `TopicNotFound`: the emitter's setup
    /// names the topic, and the broker's answer stays beneath it.
    #[test]
    fn a_topic_the_broker_does_not_have_is_a_missing_topic_named_by_its_resume() {
        let failures = [
            PulsarError::Producer(PulsarProducerError::Connection(
                PulsarConnectionError::PulsarError(
                    Some(PulsarServerError::TopicNotFound),
                    Some("Topic does not exist".to_string()),
                ),
            )),
            PulsarError::ServiceDiscovery(PulsarServiceDiscoveryError::Query(
                Some(PulsarServerError::TopicNotFound),
                Some("Topic does not exist".to_string()),
            )),
        ];
        for failure in failures {
            let missing = PulsarTopicEmitter::resume_failure(PulsarTopicEmitter::start_error(
                failure, ORDERS,
            ));
            assert_eq!(
                missing.current_context(),
                &EmitterLifecycleError::ResumeMisconfigured {
                    connector: PULSAR.keyword()
                }
            );
            assert_eq!(
                missing.downcast_ref::<EntityVerificationError>(),
                Some(&EntityVerificationError::Missing(MissingExternalEntity {
                    kind: "topic",
                    name: ORDERS.to_owned(),
                }))
            );
            assert_eq!(
                EntityVerificationError::description(&missing).as_deref(),
                Some("topic 'persistent://public/default/orders' does not exist")
            );
            assert_eq!(
                missing.downcast_ref::<ExternalErrorCode>(),
                ExternalErrorCode::new("TopicNotFound").as_ref()
            );
        }
    }

    /// A role that may not use the topic is refused access to it, which says nothing about whether
    /// it exists; a write that registers its producer again can meet the same refusal.
    #[test]
    fn a_role_the_broker_refuses_is_refused_access_to_the_topic() {
        let refused = || {
            PulsarError::Producer(PulsarProducerError::Connection(
                PulsarConnectionError::PulsarError(
                    Some(PulsarServerError::AuthorizationError),
                    Some("Client is not authorized to Produce".to_string()),
                ),
            ))
        };
        let resume =
            PulsarTopicEmitter::resume_failure(PulsarTopicEmitter::start_error(refused(), ORDERS));
        assert_eq!(
            resume.current_context(),
            &EmitterLifecycleError::ResumeMisconfigured {
                connector: PULSAR.keyword()
            }
        );
        assert_eq!(
            EntityVerificationError::description(&resume).as_deref(),
            Some(
                "access to topic 'persistent://public/default/orders' was refused: the PULSAR \
                 broker answered AuthorizationError: Client is not authorized to Produce"
            )
        );

        let write = PulsarTopicEmitter::publish_error(refused(), ORDERS);
        assert_eq!(
            write.current_context(),
            &EmitterWriteError::Misconfigured {
                connector: PULSAR.keyword()
            }
        );
        assert_eq!(
            write.downcast_ref::<ExternalErrorCode>(),
            ExternalErrorCode::new("AuthorizationError").as_ref()
        );
    }

    /// An answer the emitter's outcomes do not make the setup's keeps the producer's resume
    /// transient, such as a broker that is not ready for the topic yet or holds another producer
    /// of its name.
    #[test]
    fn an_answer_no_outcome_makes_the_setups_keeps_a_resume_transient() {
        for kind in [
            PulsarServerError::ServiceNotReady,
            PulsarServerError::ProducerBusy,
            PulsarServerError::PersistenceError,
        ] {
            let failure = PulsarTopicEmitter::resume_failure(PulsarTopicEmitter::start_error(
                server_error(kind, Some("broker failure")),
                ORDERS,
            ));
            assert_eq!(
                failure.current_context(),
                &EmitterLifecycleError::Resume {
                    connector: PULSAR.keyword()
                },
                "{kind:?}"
            );
        }
    }

    #[test]
    fn missing_or_incompatible_topics_reject_no_record() {
        for kind in [
            PulsarServerError::TopicNotFound,
            PulsarServerError::IncompatibleSchema,
            PulsarServerError::ServiceNotReady,
            PulsarServerError::PersistenceError,
        ] {
            assert!(is_infrastructure(server_error(
                kind,
                Some("broker failure")
            )));
        }
    }

    #[test]
    fn a_lost_connection_or_an_unexplained_refusal_remains_an_infrastructure_failure() {
        assert!(is_infrastructure(PulsarError::Producer(
            PulsarProducerError::Connection(PulsarConnectionError::Disconnected)
        )));
        assert!(is_infrastructure(PulsarError::Producer(
            PulsarProducerError::Connection(PulsarConnectionError::ProducerClosed)
        )));
        assert!(is_infrastructure(server_error(
            PulsarServerError::NotAllowedError,
            None
        )));
        assert!(is_infrastructure(PulsarError::Connection(
            PulsarConnectionError::PulsarError(
                Some(PulsarServerError::NotAllowedError),
                Some("Reached the maximum number of connections".to_string()),
            )
        )));
    }

    /// The host shows the message an emitter attached, so a client's whole failure reaches the
    /// emitter's status while the emitter's own context stays what a caller decides from.
    #[test]
    fn an_emitter_describes_a_client_that_did_not_connect_by_its_whole_failure_and_its_outcome() {
        let refused = PulsarTopicEmitter::client_error(Report::new(PulsarClientError::Refused {
            refusal: PulsarRefusal {
                error: Some(PulsarServerError::AuthenticationError),
                reason: Some("Unable to authenticate".to_string()),
            },
        }));
        let not_opened = PulsarTopicEmitter::client_error(
            Report::new(PulsarError::Connection(PulsarConnectionError::Disconnected))
                .change_context(PulsarClientError::NotOpened),
        );
        let configuration =
            PulsarTopicEmitter::client_error(Report::new(PulsarClientError::Configuration));

        let connector = PULSAR.keyword();
        assert_eq!(
            refused.current_context(),
            &EmitterOpenError::DestinationMisconfigured { connector }
        );
        assert_eq!(
            not_opened.current_context(),
            &EmitterOpenError::Initialize { connector }
        );
        assert_eq!(
            configuration.current_context(),
            &EmitterOpenError::InvalidConfiguration { connector }
        );
        assert_eq!(
            attached_message(&refused),
            "the PULSAR broker refused the connection with AuthenticationError: Unable to \
             authenticate"
        );
        assert_eq!(
            attached_message(&not_opened),
            format!(
                "no connection to the PULSAR broker opened: {}",
                PulsarError::Connection(PulsarConnectionError::Disconnected)
            )
        );
        assert_eq!(
            attached_message(&configuration),
            "invalid PULSAR client configuration"
        );
    }

    /// The printable attachment the host reads for an emitter's status.
    fn attached_message(error: &Report<EmitterOpenError>) -> String {
        let attached = error
            .downcast_ref::<String>()
            .assured("the emitter attached the client's failure as text");
        attached.clone()
    }

    /// How the fake broker answers one message, chosen by the first byte of its payload.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum BrokerAnswer {
        /// Any other byte: the send receipt of a stored message.
        Receipt,
        /// `r`: the send error a topic's own maximum message size produces.
        NotAllowed,
        /// `p`: a storage failure, which says nothing about the message itself.
        PersistenceError,
    }

    impl BrokerAnswer {
        fn for_payload(payload: &[u8]) -> Self {
            match payload.first() {
                Some(b'r') => Self::NotAllowed,
                Some(b'p') => Self::PersistenceError,
                _ => Self::Receipt,
            }
        }
    }

    /// When the fake broker answers the messages it receives.
    #[derive(Clone, Debug)]
    enum AnswerOrder {
        /// Each message is answered as it arrives.
        OnArrival,
        /// Every receipt waits for the declared dependency fault duration.
        After(Duration),
        /// A test's action explicitly releases the held broker answer.
        OnRelease(CancellationToken),
        /// The answers wait until this many messages arrived, and the oldest is answered last.
        OldestLastAfter(usize),
    }

    /// One message that reached the fake broker.
    struct ReceivedMessage {
        payload: Vec<u8>,
        metadata: MessageMetadata,
    }

    /// A Pulsar broker on loopback that serves the handshake one producer needs, announces
    /// `max_message_size`, and answers each message it receives by its payload. It reports every
    /// message that reaches it.
    struct FakeBroker {
        service_url: String,
        received: mpsc::UnboundedReceiver<ReceivedMessage>,
    }

    /// One message the fake broker received and has not answered yet.
    struct HeldMessage {
        producer_id: u64,
        sequence_id: u64,
        answer: BrokerAnswer,
    }

    impl FakeBroker {
        async fn start(max_message_size: Option<i32>, order: AnswerOrder) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("a loopback port is available");
            let addr = listener
                .local_addr()
                .expect("a bound listener has an address");
            let service_url = format!("pulsar://{addr}");
            let (received_tx, received) = mpsc::unbounded_channel();
            let lookup_url = service_url.clone();
            nervix_primitives::task::spawn(async move {
                loop {
                    nervix_primitives::task::consume_budget().await;
                    let Ok((stream, _)) = listener.accept().await else {
                        return;
                    };
                    nervix_primitives::task::spawn(Self::serve(
                        Framed::new(stream, PulsarCodec::default()),
                        lookup_url.clone(),
                        max_message_size,
                        order.clone(),
                        received_tx.clone(),
                    ));
                }
            });
            Self {
                service_url,
                received,
            }
        }

        async fn serve(
            mut connection: Framed<TcpStream, PulsarCodec>,
            service_url: String,
            max_message_size: Option<i32>,
            order: AnswerOrder,
            received: mpsc::UnboundedSender<ReceivedMessage>,
        ) {
            let mut held: Vec<HeldMessage> = Vec::new();
            while let Some(Ok(frame)) = connection.next().await {
                nervix_primitives::task::consume_budget().await;
                let command = frame.command;
                let is_send = command.send.is_some();
                let mut replies = Vec::new();
                if command.connect.is_some() {
                    replies.push(Self::connected(max_message_size));
                } else if let Some(request) = command.partition_metadata {
                    replies.push(Self::unpartitioned(request.request_id));
                } else if let Some(request) = command.lookup_topic {
                    replies.push(Self::served_here(&service_url, request.request_id));
                } else if let Some(request) = command.producer {
                    replies.push(Self::producer_ready(request.request_id));
                } else if let Some(send) = command.send {
                    let message = frame.payload.expect("a send carries its message");
                    held.push(HeldMessage {
                        producer_id: send.producer_id,
                        sequence_id: send.sequence_id,
                        answer: BrokerAnswer::for_payload(&message.data),
                    });
                    let received_message = ReceivedMessage {
                        payload: message.data,
                        metadata: message.metadata,
                    };
                    if received.send(received_message).is_err() {
                        // The test that reads the payloads has finished.
                        return;
                    }
                    replies.extend(Self::due_answers(&mut held, &order));
                } else if command.ping.is_some() {
                    replies.push(Self::pong());
                } else if let Some(request) = command.close_producer {
                    replies.push(Self::success(request.request_id));
                }
                for reply in replies {
                    if is_send {
                        match &order {
                            AnswerOrder::After(delay) => sleep(*delay).await,
                            AnswerOrder::OnRelease(release) => release.cancelled().await,
                            AnswerOrder::OnArrival | AnswerOrder::OldestLastAfter(_) => {}
                        }
                    }
                    if connection.send(reply).await.is_err() {
                        return;
                    }
                }
            }
        }

        /// The answers the broker writes now, in the order it writes them.
        fn due_answers(held: &mut Vec<HeldMessage>, order: &AnswerOrder) -> Vec<PulsarFrame> {
            let due = match order {
                AnswerOrder::OnArrival | AnswerOrder::After(_) | AnswerOrder::OnRelease(_) => {
                    std::mem::take(held)
                }
                AnswerOrder::OldestLastAfter(count) if held.len() >= *count => {
                    let mut due = std::mem::take(held);
                    due.rotate_left(1);
                    due
                }
                AnswerOrder::OldestLastAfter(_) => Vec::new(),
            };
            due.into_iter().map(Self::answer).collect()
        }

        fn refusal(message: &HeldMessage, error: PulsarServerError, reason: &str) -> BaseCommand {
            BaseCommand {
                r#type: i32::from(CommandType::SendError),
                send_error: Some(CommandSendError {
                    producer_id: message.producer_id,
                    sequence_id: message.sequence_id,
                    error: i32::from(error),
                    message: reason.to_string(),
                }),
                ..Default::default()
            }
        }

        fn answer(message: HeldMessage) -> PulsarFrame {
            let producer_id = message.producer_id;
            let sequence_id = message.sequence_id;
            let command = match message.answer {
                BrokerAnswer::Receipt => BaseCommand {
                    r#type: i32::from(CommandType::SendReceipt),
                    send_receipt: Some(CommandSendReceipt {
                        producer_id,
                        sequence_id,
                        message_id: Some(MessageIdData {
                            ledger_id: 1,
                            entry_id: sequence_id,
                            ..Default::default()
                        }),
                        highest_sequence_id: None,
                    }),
                    ..Default::default()
                },
                BrokerAnswer::NotAllowed => Self::refusal(
                    &message,
                    PulsarServerError::NotAllowedError,
                    "Exceed maximum message size",
                ),
                BrokerAnswer::PersistenceError => Self::refusal(
                    &message,
                    PulsarServerError::PersistenceError,
                    "bookie unavailable",
                ),
            };
            Self::frame(command)
        }

        fn frame(command: BaseCommand) -> PulsarFrame {
            PulsarFrame {
                command,
                payload: None,
            }
        }

        fn connected(max_message_size: Option<i32>) -> PulsarFrame {
            Self::frame(BaseCommand {
                r#type: i32::from(CommandType::Connected),
                connected: Some(CommandConnected {
                    server_version: "fake".to_string(),
                    protocol_version: Some(12),
                    max_message_size,
                }),
                ..Default::default()
            })
        }

        fn unpartitioned(request_id: u64) -> PulsarFrame {
            Self::frame(BaseCommand {
                r#type: i32::from(CommandType::PartitionedMetadataResponse),
                partition_metadata_response: Some(CommandPartitionedTopicMetadataResponse {
                    partitions: Some(0),
                    request_id,
                    response: Some(i32::from(PartitionLookupType::Success)),
                    ..Default::default()
                }),
                ..Default::default()
            })
        }

        fn served_here(service_url: &str, request_id: u64) -> PulsarFrame {
            Self::frame(BaseCommand {
                r#type: i32::from(CommandType::LookupResponse),
                lookup_topic_response: Some(CommandLookupTopicResponse {
                    broker_service_url: Some(service_url.to_string()),
                    response: Some(i32::from(TopicLookupType::Connect)),
                    request_id,
                    authoritative: Some(true),
                    proxy_through_service_url: Some(false),
                    ..Default::default()
                }),
                ..Default::default()
            })
        }

        fn producer_ready(request_id: u64) -> PulsarFrame {
            Self::frame(BaseCommand {
                r#type: i32::from(CommandType::ProducerSuccess),
                producer_success: Some(CommandProducerSuccess {
                    request_id,
                    producer_name: "fake-producer".to_string(),
                    last_sequence_id: Some(-1),
                    producer_ready: Some(true),
                    ..Default::default()
                }),
                ..Default::default()
            })
        }

        fn pong() -> PulsarFrame {
            Self::frame(BaseCommand {
                r#type: i32::from(CommandType::Pong),
                pong: Some(CommandPong {}),
                ..Default::default()
            })
        }

        fn success(request_id: u64) -> PulsarFrame {
            Self::frame(BaseCommand {
                r#type: i32::from(CommandType::Success),
                success: Some(CommandSuccess {
                    request_id,
                    schema: None,
                }),
                ..Default::default()
            })
        }

        /// The next message to reach the broker. Messages on one connection arrive in the order
        /// they were written.
        async fn next_message(&mut self) -> ReceivedMessage {
            nervix_primitives::time::timeout(Duration::from_secs(60), self.received.recv())
                .await
                .expect("the broker receives the next message")
                .expect("the broker keeps listening while the test runs")
        }

        /// The next payload to reach the broker.
        async fn next_payload(&mut self) -> Vec<u8> {
            self.next_message().await.payload
        }
    }

    /// The handle of a node whose outward TLS policy is the default one, for tests that only read
    /// the emitter's publish outcomes. The emitter takes nothing else from its host.
    fn host() -> EmitterHost {
        FakeEmitterHost::default().host()
    }

    async fn connector(broker: &FakeBroker, mode: BrokerPublishingMode) -> PulsarTopicEmitter {
        let config = PulsarTopicEmitterConfig {
            partition_from_branch: false,
            config: vec![
                entry("addr", &broker.service_url),
                entry("max_message_size", "5242880"),
            ],
            topic: PulsarTopicName::parse("limited").expect("the test topic is a valid topic name"),
            mode,
        };
        let mut emitter = PulsarTopicEmitter::open(config, host())
            .await
            .assured("the fake broker configuration is valid");
        emitter
            .resume()
            .await
            .assured("the fake broker serves the producer handshake");
        emitter
    }

    fn confirmed(max_in_flight: usize) -> BrokerPublishingMode {
        BrokerPublishingMode::Ack(AckConfirmation {
            max_in_flight: NonZeroUsize::new(max_in_flight)
                .expect("the test window is at least one message"),
            timeout: Duration::from_secs(60),
        })
    }

    fn record(index: usize, payload: Vec<u8>) -> EmitterRecord {
        EmitterRecord::new(
            EmitterRecordId::new(index),
            None,
            payload,
            vec![("source".to_string(), "web".to_string())],
            Timestamp::from_unix_nanos(0),
        )
    }

    fn rejected_messages(
        rejected: &[RejectedEmitterMember<EmitterRecordId>],
    ) -> Vec<(EmitterRecordId, String)> {
        rejected
            .iter()
            .map(|rejected| (rejected.id, rejected.error.message.clone()))
            .collect()
    }

    fn rejected_classes(
        rejected: &[RejectedEmitterMember<EmitterRecordId>],
    ) -> Vec<RejectedErrorClass> {
        rejected
            .iter()
            .map(|rejected| rejected.error.class)
            .collect()
    }

    #[nervix_primitives::test]
    async fn finishing_waits_for_the_receipt_of_an_unconfirmed_record() {
        let release = CancellationToken::new();
        let unconfirmed_broker =
            FakeBroker::start(None, AnswerOrder::OnRelease(release.clone())).await;
        let mut unconfirmed = connector(&unconfirmed_broker, BrokerPublishingMode::NoAck).await;
        let confirming_broker = FakeBroker::start(None, AnswerOrder::OnArrival).await;
        let mut confirming = connector(&confirming_broker, confirmed(1)).await;

        let published = unconfirmed
            .publish(vec![record(0, b"held".to_vec())])
            .await
            .into_parts();
        assert_eq!(published.delivered, vec![EmitterRecordId::new(0)]);
        let mut finishing = Box::pin(unconfirmed.finish(Instant::now() + Duration::from_secs(60)));
        assert!(
            finishing.as_mut().now_or_never().is_none(),
            "finish must await the held receipt"
        );
        release.cancel();
        let flushed = finishing
            .await
            .assured("the loopback broker answers the accepted record before the finish deadline");
        let nothing_held = confirming
            .finish(Instant::now())
            .await
            .assured("the confirming emitter has published no record and holds nothing");

        assert_eq!(flushed, EmitterFinish::Flushed);
        assert_eq!(nothing_held, EmitterFinish::NothingHeld);
    }

    #[nervix_primitives::test]
    async fn finishing_counts_the_unconfirmed_records_that_missed_its_deadline() {
        let mut broker = FakeBroker::start(None, AnswerOrder::OldestLastAfter(3)).await;
        let mut connector = connector(&broker, BrokerPublishingMode::NoAck).await;
        let published = connector
            .publish(vec![record(0, b"held".to_vec())])
            .await
            .into_parts();
        assert_eq!(published.delivered, vec![EmitterRecordId::new(0)]);
        assert_eq!(broker.next_payload().await, b"held");

        let Err(failure) = connector.finish(Instant::now()).await else {
            panic!("the finish must report the receipt the broker has not answered");
        };
        assert_eq!(
            *failure.current_context(),
            nervix_connector::EmitterFinishError::Unsent {
                connector: PULSAR.keyword(),
                records: 1
            }
        );
    }

    #[nervix_primitives::test]
    async fn a_receipt_waits_for_the_declared_timeout_above_the_driver_default() {
        let broker = FakeBroker::start(None, AnswerOrder::After(Duration::from_secs(35))).await;
        let mode = BrokerPublishingMode::Ack(AckConfirmation {
            max_in_flight: NonZeroUsize::new(1).assured("one record is a nonempty window"),
            timeout: Duration::from_secs(45),
        });
        let mut connector = connector(&broker, mode).await;
        let outcome = connector
            .publish(vec![record(0, b"delayed".to_vec())])
            .await
            .into_parts();
        assert!(
            outcome.infrastructure_error.is_none(),
            "{:?}",
            outcome.infrastructure_error
        );
        assert_eq!(outcome.delivered, vec![EmitterRecordId::new(0)]);
        assert!(outcome.rejected.is_empty());
    }

    /// A receipt the broker does not send within the declared timeout leaves its record neither
    /// delivered nor rejected: the attempt fails, so the host's retry sends the record again.
    #[nervix_primitives::test]
    async fn a_receipt_the_broker_does_not_send_in_time_leaves_its_record_to_the_retry() {
        let release = CancellationToken::new();
        let mut broker = FakeBroker::start(None, AnswerOrder::OnRelease(release.clone())).await;
        let mode = BrokerPublishingMode::Ack(AckConfirmation {
            max_in_flight: NonZeroUsize::new(1).assured("one record is a nonempty window"),
            timeout: Duration::from_millis(200),
        });
        let mut connector = connector(&broker, mode).await;

        let outcome = connector
            .publish(vec![record(0, b"unanswered".to_vec())])
            .await
            .into_parts();
        release.cancel();

        assert_eq!(broker.next_payload().await, b"unanswered");
        assert!(outcome.delivered.is_empty(), "{:?}", outcome.delivered);
        assert!(
            outcome.rejected.is_empty(),
            "{:?}",
            rejected_messages(&outcome.rejected)
        );
        assert!(
            outcome.lost_in_flight.is_empty(),
            "{:?}",
            outcome.lost_in_flight
        );
        let failure = outcome
            .infrastructure_error
            .expect("a receipt missing at the declared timeout fails the attempt");
        assert_eq!(
            *failure.current_context(),
            EmitterWriteError::Publish {
                connector: ConnectorKind::Pulsar.keyword()
            }
        );
    }

    #[nervix_primitives::test]
    async fn a_timeout_past_the_clock_range_is_refused_before_the_driver_uses_it() {
        let broker = FakeBroker::start(None, AnswerOrder::OnArrival).await;
        let config = PulsarTopicEmitterConfig {
            partition_from_branch: false,
            config: vec![
                entry("addr", &broker.service_url),
                entry("max_message_size", "5242880"),
            ],
            topic: PulsarTopicName::parse("limited").assured("the fixture topic is a valid name"),
            mode: BrokerPublishingMode::Ack(AckConfirmation {
                max_in_flight: NonZeroUsize::new(1).assured("one is nonzero"),
                timeout: Duration::MAX,
            }),
        };
        let Err(failure) = PulsarTopicEmitter::open(config, host()).await else {
            panic!("the driver's timer must not receive a timeout past the clock range");
        };
        assert_eq!(
            *failure.current_context(),
            EmitterOpenError::InvalidConfiguration {
                connector: PULSAR.keyword()
            }
        );
        assert_eq!(
            failure.downcast_ref::<nervix_connector::ConfirmationWindowError>(),
            Some(
                &nervix_connector::ConfirmationWindowError::DeadlineOutOfRange {
                    timeout: Duration::MAX
                }
            )
        );
    }

    #[nervix_primitives::test]
    async fn a_message_above_the_announced_maximum_is_rejected_before_it_is_written() {
        for mode in [BrokerPublishingMode::NoAck, confirmed(1)] {
            let mut broker = FakeBroker::start(Some(4096), AnswerOrder::OnArrival).await;
            let mut connector = connector(&broker, mode).await;

            let outcome = connector
                .publish(vec![
                    record(0, vec![b'd'; 5000]),
                    record(1, vec![b'd'; 100]),
                ])
                .await
                .into_parts();

            assert_eq!(outcome.delivered, vec![EmitterRecordId::new(1)], "{mode:?}");
            let rejected = rejected_messages(&outcome.rejected);
            let [(rejected, message)] = rejected.as_slice() else {
                panic!("exactly the oversize record is rejected: {rejected:?}");
            };
            assert_eq!(*rejected, EmitterRecordId::new(0));
            assert_eq!(
                rejected_classes(&outcome.rejected),
                vec![RejectedErrorClass::DestinationLimit],
                "{mode:?}"
            );
            assert!(message.starts_with("PULSAR message of 50"), "{message}");
            assert!(
                message.ends_with("exceeds the broker's maximum message size of 4096 bytes"),
                "{message}"
            );
            assert!(outcome.infrastructure_error.is_none(), "{mode:?}");
            assert_eq!(
                broker.next_payload().await,
                vec![b'd'; 100],
                "the oversize message, written first, never reaches the broker"
            );
        }
    }

    #[nervix_primitives::test]
    async fn a_message_the_broker_refuses_is_rejected_and_the_window_continues() {
        let broker = FakeBroker::start(Some(4096), AnswerOrder::OnArrival).await;
        let mut connector = connector(&broker, confirmed(2)).await;

        let outcome = connector
            .publish(vec![
                record(0, b"r-oversize-for-the-topic".to_vec()),
                record(1, b"d".to_vec()),
                record(2, b"d".to_vec()),
            ])
            .await
            .into_parts();

        assert_eq!(
            outcome.delivered,
            vec![EmitterRecordId::new(1), EmitterRecordId::new(2)]
        );
        assert_eq!(
            rejected_messages(&outcome.rejected),
            vec![(
                EmitterRecordId::new(0),
                "the PULSAR broker does not allow the message: Exceed maximum message size"
                    .to_string()
            )]
        );
        assert_eq!(
            rejected_classes(&outcome.rejected),
            vec![RejectedErrorClass::DestinationLimit]
        );
        assert!(outcome.infrastructure_error.is_none());
    }

    /// The broker answers the three newer messages before it fails the oldest one, so their
    /// answers are in by the time the emitter returns the failure. The delivered and the refused one
    /// are not sent again by the retry; the one that failed like the oldest is left to it.
    #[nervix_primitives::test]
    async fn answers_behind_a_failed_oldest_message_are_kept_including_a_refusal() {
        let broker = FakeBroker::start(None, AnswerOrder::OldestLastAfter(4)).await;
        let mut connector = connector(&broker, confirmed(4)).await;

        let outcome = connector
            .publish(vec![
                record(0, b"p".to_vec()),
                record(1, b"r".to_vec()),
                record(2, b"d".to_vec()),
                record(3, b"p".to_vec()),
            ])
            .await
            .into_parts();

        assert_eq!(outcome.delivered, vec![EmitterRecordId::new(2)]);
        assert_eq!(
            rejected_messages(&outcome.rejected)
                .into_iter()
                .map(|(id, _)| id)
                .collect::<Vec<_>>(),
            vec![EmitterRecordId::new(1)]
        );
        let failure = outcome
            .infrastructure_error
            .expect("the oldest message's storage failure fails the attempt");
        assert!(
            format!("{failure:?}").contains("PersistenceError"),
            "{failure:?}"
        );
    }

    /// A record of a batch that executed at 2001-02-03T04:05:06.789Z, which writes `timestamp` and
    /// `deliver_after`.
    fn timed_record(
        index: usize,
        payload: &[u8],
        timestamp: Timestamp,
        deliver_after: Option<Duration>,
    ) -> EmitterRecord {
        let envelope = RecordEnvelope {
            timestamp: Some(timestamp),
            deliver_after,
            ..RecordEnvelope::default()
        };
        let mut record = record(index, payload.to_vec()).with_envelope(envelope);
        record.occurred_at = Timestamp::from_unix_nanos(981_173_106_789_000_000);
        record
    }

    #[nervix_primitives::test]
    async fn a_messages_times_reach_the_broker_and_a_record_without_them_carries_none() {
        for mode in [BrokerPublishingMode::NoAck, confirmed(1)] {
            let mut broker = FakeBroker::start(None, AnswerOrder::OnArrival).await;
            let mut connector = connector(&broker, mode).await;
            let timestamp = Timestamp::from_unix_nanos(1_000_000_002_000_000);
            let deliver_after = Some(Duration::from_secs(5));

            let outcome = connector
                .publish(vec![
                    timed_record(0, b"timed", timestamp, deliver_after),
                    record(1, b"untimed".to_vec()),
                ])
                .await
                .into_parts();

            assert_eq!(
                outcome.delivered,
                vec![EmitterRecordId::new(0), EmitterRecordId::new(1)],
                "{mode:?}"
            );
            let timed = broker.next_message().await;
            assert_eq!(timed.payload, b"timed");
            assert_eq!(timed.metadata.event_time, Some(1_000_000_002));
            assert_eq!(timed.metadata.deliver_at_time, Some(981_173_111_789));
            let untimed = broker.next_message().await;
            assert_eq!(untimed.payload, b"untimed");
            assert_eq!(untimed.metadata.event_time, None);
            assert_eq!(untimed.metadata.deliver_at_time, None);
        }
    }

    #[nervix_primitives::test]
    async fn a_record_whose_time_no_message_carries_is_rejected_before_it_is_written() {
        for mode in [BrokerPublishingMode::NoAck, confirmed(1)] {
            let mut broker = FakeBroker::start(None, AnswerOrder::OnArrival).await;
            let mut connector = connector(&broker, mode).await;
            let before_the_epoch = Timestamp::from_unix_nanos(-1);

            let outcome = connector
                .publish(vec![
                    timed_record(0, b"refused", before_the_epoch, None),
                    record(1, b"written".to_vec()),
                ])
                .await
                .into_parts();

            assert_eq!(outcome.delivered, vec![EmitterRecordId::new(1)], "{mode:?}");
            assert_eq!(
                rejected_messages(&outcome.rejected),
                vec![(
                    EmitterRecordId::new(0),
                    "message TIMESTAMP 1969-12-31T23:59:59.999999999Z precedes \
                     1970-01-01T00:00:00.001Z, the earliest event time a PULSAR message carries"
                        .to_string()
                )],
                "{mode:?}"
            );
            assert_eq!(
                rejected_classes(&outcome.rejected),
                vec![RejectedErrorClass::Validation],
                "{mode:?}"
            );
            assert!(outcome.infrastructure_error.is_none(), "{mode:?}");
            assert_eq!(
                broker.next_payload().await,
                b"written",
                "the refused message, written first, never reaches the broker"
            );
        }
    }

    /// The host hands a record it retained to every attempt, so each one writes what the first
    /// wrote, however much later it runs.
    #[nervix_primitives::test]
    async fn every_attempt_at_a_record_writes_the_times_of_the_first() {
        let mut broker = FakeBroker::start(None, AnswerOrder::OnArrival).await;
        let mut connector = connector(&broker, confirmed(1)).await;
        let timestamp = Timestamp::from_unix_nanos(1_000_000_002_000_000);
        let deliver_after = Some(Duration::from_secs(5));

        for _attempt in 0..2 {
            let attempt = timed_record(0, b"timed", timestamp, deliver_after);
            let outcome = connector.publish(vec![attempt]).await.into_parts();
            assert_eq!(outcome.delivered, vec![EmitterRecordId::new(0)]);
        }

        let first = broker.next_message().await;
        let second = broker.next_message().await;
        assert_eq!(first.metadata.event_time, second.metadata.event_time);
        assert_eq!(
            first.metadata.deliver_at_time,
            second.metadata.deliver_at_time
        );
        assert_eq!(second.metadata.deliver_at_time, Some(981_173_111_789));
    }

    /// PULSAR TOPIC emitters declare last wins with exact names: a record's header writes become
    /// the producer message's properties, one per name, the last value written for it, and names
    /// that differ in letter case stay two names.
    #[test]
    fn a_records_headers_become_one_property_per_name_holding_the_last_value() {
        let mut headers = Vec::new();
        for (name, value) in [
            ("trace", "a"),
            ("Tenant", "x"),
            ("trace", "b"),
            ("tenant", "y"),
        ] {
            headers.push((name.to_string(), value.to_string()));
        }
        let mut record = record(0, b"{}".to_vec());
        record.headers = headers;
        let message = PulsarTopicEmitter::message(record).assured("the record sets no time");
        let properties: std::collections::BTreeMap<_, _> = message.properties.into_iter().collect();
        let expected = std::collections::BTreeMap::from([
            ("Tenant".to_string(), "x".to_string()),
            ("tenant".to_string(), "y".to_string()),
            ("trace".to_string(), "b".to_string()),
        ]);
        assert_eq!(properties, expected);
    }
}

#[cfg(test)]
mod destination_properties;
