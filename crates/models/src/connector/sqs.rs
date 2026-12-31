//! The SQS connector's vocabulary.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The SQS client Model, the queue ingestor and emitter Models with their delivery mode,
//!   request shape and FIFO grouping, the queue name an ingestor receives with and the rule SQS holds
//!   it to, the message size and delay SQS itself admits, the attribute types it carries, the most
//!   messages one receive returns, and what each entity declares.
//!   Client declarations also own public configuration keys, types and confidentiality.
//! - **Depends on.** The shared ingestor and emitter declarations, expressions and the names a body
//!   references.
//! - **Must not know.** The SQS driver, or how a queue is received from or
//!   sent to.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::{
    fmt,
    num::{NonZeroU8, NonZeroU64, NonZeroUsize},
    time::Duration,
};

use rkyv::{
    Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize,
    rancor::{Fallible, Source},
};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use super::{
    bounds::{
        BufferBound, BufferCapacity, BufferCounting, BufferName, BufferOverflow, DeclaredBounds,
        DeclaredBuffer, DeclaredWait, OmittedDeadline, WaitBound,
    },
    configured_client::configured_client,
    entity_union::{connector_emitters, connector_ingestors},
    external_name::{ExternalNameError, external_names, require_length},
};
use crate::{
    AcknowledgementConfirmation, ByteSizeUnit, ClientConfigKey, ClientName, ConnectorKind,
    ConnectorOutcome, DeclaredDelivery, DeclaredQuiesce, EmitterBatchLegality, EmitterBodyForm,
    EmitterClientReference, EmitterDeclaration, EmitterEntityBody, EmitterEntityCapabilities,
    EmitterReference, EmitterReferenceKind, EnvelopeClauseKind, Expression,
    ExternalOutcomeDeclaration, ExternalResponseCode, HeaderLayout, HeaderModel, HeaderValueType,
    IngestAcknowledgement, IngestDeliveryKind, IngestQuiesceMode, IngestorDeclaration,
    IngestorDrive, IngestorEntityBody, IngestorEntityCapabilities, IngestorExecution,
    IngestorHostPolicy, IngestorMetadataDeclaration, IngestorMetadataField, IngestorMetadataType,
    IngestorReference, IngestorReferenceKind, IntakeFlush, LocatorDeclaration, LocatorName,
    NodeResolverUse, OptionChoice, OptionDeclaration, OptionForm, OptionPresence, OptionValue,
    PayloadSizeLimit, PositionClass, PropertyType, RetryPolicy,
};

/// Outcomes both SQS entities share. AWS sends the dotted KMS codes in its query-compatible
/// header. A JSON error without that header carries the modeled error's name.
macro_rules! sqs_outcomes {
    ([$($before:expr),* $(,)?], [$($after:expr),* $(,)?]) => {{
        use ConnectorOutcome::{Misconfiguration, Transient};
        &[
            $($before,)*
            sqs_code("AccessDenied", Misconfiguration),
            sqs_code("AccessDeniedException", Misconfiguration),
            sqs_code(SQS_NON_EXISTENT_QUEUE_CODE, Misconfiguration),
            sqs_code(SQS_QUEUE_DOES_NOT_EXIST_CODE, Misconfiguration),
            sqs_code("KMS.AccessDeniedException", Misconfiguration),
            sqs_code("KmsAccessDenied", Misconfiguration),
            sqs_code("KMS.DisabledException", Misconfiguration),
            sqs_code("KmsDisabled", Misconfiguration),
            sqs_code("KMS.InvalidKeyUsageException", Misconfiguration),
            sqs_code("KmsInvalidKeyUsage", Misconfiguration),
            sqs_code("KMS.NotFoundException", Misconfiguration),
            sqs_code("KmsNotFound", Misconfiguration),
            sqs_code("KMS.OptInRequired", Misconfiguration),
            sqs_code("KmsOptInRequired", Misconfiguration),
            sqs_code("InvalidSecurity", Misconfiguration),
            sqs_code("InvalidClientTokenId", Misconfiguration),
            sqs_code("SignatureDoesNotMatch", Misconfiguration),
            sqs_code("UnrecognizedClientException", Misconfiguration),
            sqs_code("MissingAuthenticationToken", Misconfiguration),
            sqs_code("IncompleteSignature", Misconfiguration),
            // The configured session token is static.
            sqs_code("ExpiredToken", Misconfiguration),
            sqs_code("RequestThrottled", Transient),
            sqs_code("KMS.ThrottlingException", Transient),
            sqs_code("KmsThrottled", Transient),
            // A key can leave this state on its own, such as when AWS finishes creating a replica.
            sqs_code("KMS.InvalidStateException", Transient),
            sqs_code("KmsInvalidState", Transient),
            // A new attempt signs the request with a fresh timestamp.
            sqs_code("RequestExpired", Transient),
            $($after,)*
        ]
    }};
}

const fn sqs_code(code: &'static str, outcome: ConnectorOutcome) -> ExternalOutcomeDeclaration {
    ExternalOutcomeDeclaration {
        answer: ExternalResponseCode::Code(code),
        outcome,
    }
}

configured_client!(Sqs: unpooled, CreateClientSqs => SqsConfigEntry);

/// The longest queue name SQS admits, its `.fifo` suffix included.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "Amazon SQS refuses a queue name longer than 80 characters, a FIFO queue's .fifo \
                  suffix included"
    )
)]
const SQS_QUEUE_MAX: usize = 80;
/// The suffix the name of every FIFO queue ends in.
const SQS_FIFO_SUFFIX: &str = ".fifo";

external_names! {
    /// An SQS queue: 1 to 80 ASCII letters, digits, `-` and `_`, where the name of a FIFO queue
    /// ends in `.fifo`, as SQS itself requires.
    pub struct SqsQueueName => sqs_queue_rule, label "sqs_queue", example "orders";
}

fn sqs_queue_rule(text: &str) -> Result<(), ExternalNameError> {
    require_length(text, SQS_QUEUE_MAX)?;
    let base = text.strip_suffix(SQS_FIFO_SUFFIX).unwrap_or(text);
    if base.is_empty() {
        return Err(ExternalNameError::EmptyBeforeSuffix {
            suffix: SQS_FIFO_SUFFIX,
        });
    }
    let refused = base
        .chars()
        .find(|ch| !(ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_')));
    match refused {
        Some(ch) => Err(ExternalNameError::InvalidChar { ch }),
        None => Ok(()),
    }
}

/// One queue an SQS client receives from.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct SqsQueueIngestor {
    pub client: ClientName,
    pub queue: SqsQueueName,
    pub instances: crate::IngestorInstances,
    pub mode: SqsIngestMode,
    /// The `RATE LIMIT` clauses the body writes after its delivery mode, in order.
    pub rate_limits: crate::RateLimits,
    pub quiesce: IngestQuiesceMode,
}

/// What the connector of a SQS QUEUE ingestor holds and how long it waits.
const SQS_INGESTOR_BOUNDS: DeclaredBounds = DeclaredBounds {
    buffers: &[
        DeclaredBuffer {
            name: BufferName::new("receive_response"),
            owner: crate::BufferOwner::Operation,
            counting: BufferCounting::Unknown,
            holds: "one ReceiveMessage response, which the SDK reads whole before it is parsed; \
                    the service sends at most the messages it asks for, each at most 1 MiB",
            bound: BufferBound::Bounded {
                capacity: SQS_RECEIVE_RESPONSE_CAPACITY,
                overflow: BufferOverflow::Backpressure,
            },
        },
        DeclaredBuffer {
            name: BufferName::new("gathered_messages"),
            owner: crate::BufferOwner::Operation,
            counting: BufferCounting::Unknown,
            holds: "messages gathered for one host read",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Acknowledgements {
                    description: "1 under ACK SEQUENTIAL; ACK PARALLEL MAX otherwise, at most 10",
                    unit: crate::BufferLimitUnit::Messages,
                    scope: crate::BufferLimitScope::PerOwner,
                    additional: 0,
                },
                overflow: BufferOverflow::Backpressure,
            },
        },
    ],
    waits: &[
        DeclaredWait {
            wait: "gathering further messages after the first under ACK PARALLEL; cancellation \
                   hands over every message already gathered",
            bound: WaitBound::Clause("BATCH TIMEOUT"),
        },
        DeclaredWait {
            wait: "connection: name resolution, TCP and TLS",
            bound: WaitBound::Driver("3.1 s"),
        },
        DeclaredWait {
            wait: "the queue URL lookup, a deletion, a batch deletion and a batch visibility \
                   change",
            bound: WaitBound::Key {
                key: ClientConfigKey::TIMEOUT,
                omitted: OmittedDeadline::Unbounded,
            },
        },
        DeclaredWait {
            wait: "a receive, after the long poll of at most one second it asks the service to \
                   hold it for",
            bound: WaitBound::Key {
                key: ClientConfigKey::TIMEOUT,
                omitted: OmittedDeadline::Unbounded,
            },
        },
    ],
    driver_limits: &["A request that stalls below 1 byte a second for 5 s is cancelled."],
};

/// A parallel window of up to the ten messages one receive returns, gathered for up to its batch
/// timeout and confirmed together.
const SQS_ACK_PARALLEL: DeclaredDelivery = DeclaredDelivery {
    kind: IngestDeliveryKind::AckParallel,
    example: "ACK PARALLEL MAX 10 BATCH TIMEOUT 100ms ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX \
              30s",
    requires: &[],
};

/// What the connector of a SQS QUEUE emitter holds and how long it waits.
const SQS_EMITTER_BOUNDS: DeclaredBounds = DeclaredBounds {
    buffers: &[DeclaredBuffer {
        name: BufferName::new("send_request"),
        owner: crate::BufferOwner::Operation,
        counting: BufferCounting::Unknown,
        holds: "the request being sent: the SDK's copies of the records it carries, and the same \
                records serialized",
        bound: BufferBound::Bounded {
            capacity: SQS_SEND_REQUEST_CAPACITY,
            overflow: BufferOverflow::Backpressure,
        },
    }],
    waits: &[
        DeclaredWait {
            wait: "connection: name resolution, TCP and TLS",
            bound: WaitBound::Driver("3.1 s"),
        },
        DeclaredWait {
            wait: "the queue URL lookup at start and a send",
            bound: WaitBound::Key {
                key: ClientConfigKey::TIMEOUT,
                omitted: OmittedDeadline::Unbounded,
            },
        },
    ],
    driver_limits: &[
        "A batch request holds at most 10 entries and 1 MiB; a record above 1 MiB is rejected.",
    ],
};

const SQS_RECEIVE_RESPONSE_CAPACITY: BufferCapacity = BufferCapacity::Within {
    capacity: &BufferCapacity::Acknowledgements {
        description: "1 message under ACK SEQUENTIAL; ACK PARALLEL MAX otherwise, at most 10",
        unit: crate::BufferLimitUnit::Messages,
        scope: crate::BufferLimitScope::PerResponse,
        additional: 0,
    },
    enclosing: &BufferCapacity::Scoped {
        capacity: &BufferCapacity::Bytes(SQS_MESSAGE_SIZE_MAXIMUM.bytes().get()),
        scope: crate::BufferLimitScope::PerMessage,
    },
};

const SQS_SEND_REQUEST_CAPACITY: BufferCapacity = BufferCapacity::Within {
    capacity: &BufferCapacity::Items {
        count: 10,
        unit: crate::BufferLimitUnit::Records,
        detail: "records per request",
    },
    enclosing: &BufferCapacity::Scoped {
        capacity: &BufferCapacity::Bytes(SQS_MESSAGE_SIZE_MAXIMUM.bytes().get()),
        scope: crate::BufferLimitScope::PerRequest,
    },
};

impl IngestorDeclaration for SqsQueueIngestor {
    const CAPABILITIES: IngestorEntityCapabilities = IngestorEntityCapabilities {
        external_partitions: crate::IngestorExternalPartitions::None,
        events: crate::DeclaredEvents::NONE,
        instancing: crate::IngestorInstancingCapability::Instances,
        // An SQS message's attributes: one value per name, in no order.
        headers: Some(HeaderModel::exact(HeaderLayout::LastWins)),
        payload: crate::IngestorPayloadDeclaration::BYTES,
        metadata: IngestorMetadataDeclaration::new(&[
            IngestorMetadataField::new("message_id", IngestorMetadataType::String),
            IngestorMetadataField::new("sent_at", IngestorMetadataType::Datetime),
            IngestorMetadataField::new("receive_count", IngestorMetadataType::U32),
            IngestorMetadataField::new("first_received_at", IngestorMetadataType::Datetime),
            IngestorMetadataField::new("group_id", IngestorMetadataType::String),
            IngestorMetadataField::new("deduplication_id", IngestorMetadataType::String),
            IngestorMetadataField::new("sequence_number", IngestorMetadataType::String),
            IngestorMetadataField::new("sender_id", IngestorMetadataType::String),
        ]),
        host: IngestorHostPolicy {
            execution: IngestorExecution::ScheduledNode,
            drive: IngestorDrive::Reads {
                flush: IntakeFlush::WithIngestGroup,
            },
            resolver: NodeResolverUse::Required,
        },
        reference: IngestorReferenceKind::Client(ConnectorKind::Sqs),
        position_class: PositionClass::BrokerRedelivered,
        acknowledgement_confirmation: AcknowledgementConfirmation::Answered,
        delivery: &[DeclaredDelivery::ACK_SEQUENTIAL, SQS_ACK_PARALLEL],
        // The queue keeps each message until the ingestor deletes it, so suspending loses nothing.
        quiesce: &[DeclaredQuiesce::SUSPEND],
        // Excess messages read on PAUSE are made visible again at once via
        // ChangeMessageVisibilityBatch (up to ten per request), without failure reporting or
        // RETRY POLICY pacing.
        rate_limit: crate::RateLimitDeclaration::PauseAndSkip {
            returns: crate::RateLimitReturn::Return {
                guarantee: "every returned message has been made visible again at once via \
                            ChangeMessageVisibilityBatch (up to ten per request) once the queue \
                            service answered, with no receive outstanding during the pause",
            },
        },
        locator: Some(LocatorDeclaration {
            keywords: "QUEUE",
            name: LocatorName::External(SqsQueueName::DECLARATION),
        }),
        options: &[OptionDeclaration::INSTANCES],
        bounds: SQS_INGESTOR_BOUNDS,
    };

    /// A receive, a deletion or a visibility change refuses no message, so no answer rejects one:
    /// the service denies the client access to the queue or has no queue of the name, which the
    /// operator repairs, or it holds the request back for now. Any other answer, and one the
    /// service puts down to its own side, is transient.
    const EXTERNAL_OUTCOMES: &'static [ExternalOutcomeDeclaration] = sqs_outcomes!(
        [],
        [
            // A receive that would put more messages in flight than the queue allows.
            sqs_code("OverLimit", ConnectorOutcome::Transient),
        ]
    );
}

impl IngestorEntityBody for SqsQueueIngestor {
    fn instances(&self) -> Option<crate::IngestorInstances> {
        Some(self.instances)
    }

    fn reference(&self) -> IngestorReference<'_> {
        IngestorReference::Client(&self.client)
    }

    fn client_mut(&mut self) -> Option<&mut ClientName> {
        Some(&mut self.client)
    }

    fn quiesce(&self) -> &IngestQuiesceMode {
        &self.quiesce
    }

    fn quiesce_mut(&mut self) -> &mut IngestQuiesceMode {
        &mut self.quiesce
    }

    fn rate_limits(&self) -> &crate::RateLimits {
        &self.rate_limits
    }

    fn rate_limits_mut(&mut self) -> Option<&mut crate::RateLimits> {
        Some(&mut self.rate_limits)
    }

    fn acknowledgement(&self) -> IngestAcknowledgement<'_> {
        self.mode.acknowledgement()
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum SqsIngestMode {
    AckSequential {
        timeout: String,
        retry_policy: RetryPolicy,
    },
    /// Up to `max` messages, at most the ten one receive returns, wait on their acknowledgements
    /// together.
    AckParallel {
        max: SqsReceiveMax,
        batch_timeout: String,
        timeout: String,
        retry_policy: RetryPolicy,
    },
}

impl SqsIngestMode {
    pub fn acknowledgement(&self) -> IngestAcknowledgement<'_> {
        match self {
            Self::AckSequential {
                timeout,
                retry_policy,
            } => IngestAcknowledgement::Sequential {
                timeout,
                retry: retry_policy,
            },
            Self::AckParallel {
                max,
                batch_timeout,
                timeout,
                retry_policy,
            } => IngestAcknowledgement::Parallel {
                max: max.get(),
                batch_timeout,
                timeout,
                retry: retry_policy,
            },
        }
    }
}

/// One change an `ALTER SQS QUEUE INGESTOR` writes to the body of the ingestor it changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum SqsQueueIngestorChange {
    /// `SET QUEUE '<queue>'`.
    Queue(SqsQueueName),
    /// `SET MODE <mode>`.
    Mode(SqsIngestMode),
}

impl crate::IngestorEntityChange for SqsQueueIngestorChange {
    type Entity = SqsQueueIngestor;

    fn apply_to(
        &self,
        entity: &mut SqsQueueIngestor,
    ) -> error_stack::Result<(), crate::AlterIngestorError> {
        match self {
            Self::Queue(queue) => entity.queue = queue.clone(),
            Self::Mode(mode) => entity.mode = mode.clone(),
        }
        Ok(())
    }

    fn to_canonical_plexus(&self) -> error_stack::Result<String, crate::CanonicalPlexusError> {
        let text = match self {
            Self::Queue(queue) => format!("SET QUEUE {}", crate::string_literal(queue.as_str())),
            Self::Mode(mode) => {
                format!("SET MODE {}", mode.acknowledgement().to_canonical_plexus())
            }
        };
        Ok(text)
    }
}

/// How many messages an SQS ingestor's parallel window takes into one batch: 1 to
/// [`SqsReceiveMax::MAX`], the most messages one receive returns, so a whole batch arrives in one
/// receive when the queue holds it.
///
/// Every form of the count is decoded through its range check: the serde form through
/// `TryFrom<u64>`, the archived form through the same conversion.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Archive, RkyvSerialize,
)]
#[serde(try_from = "u64", into = "u64")]
pub struct SqsReceiveMax(NonZeroU8);

impl<D> RkyvDeserialize<SqsReceiveMax, D> for ArchivedSqsReceiveMax
where
    D: Fallible + ?Sized,
    D::Error: Source,
{
    fn deserialize(&self, deserializer: &mut D) -> Result<SqsReceiveMax, D::Error> {
        let count: NonZeroU8 = self.0.deserialize(deserializer)?;
        SqsReceiveMax::try_from(u64::from(count.get())).map_err(D::Error::new)
    }
}

impl SqsReceiveMax {
    /// The most messages one SQS `ReceiveMessage` returns, and so the largest window an SQS
    /// ingestor declares.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "the SQS ReceiveMessage API returns at most ten messages per request"
        )
    )]
    pub const MAX: u8 = 10;

    /// The largest window: as many messages as one receive returns.
    pub const LARGEST: Self = match NonZeroU8::new(Self::MAX) {
        Some(max) => Self(max),
        None => panic!("the receive maximum is ten messages"),
    };

    /// The window as the count a parallel acknowledgement states.
    pub fn get(self) -> NonZeroU64 {
        NonZeroU64::from(self.0)
    }
}

impl From<SqsReceiveMax> for NonZeroUsize {
    fn from(window: SqsReceiveMax) -> Self {
        NonZeroUsize::from(window.0)
    }
}

/// Why a count is not a window an SQS ingestor can take into one batch.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "receive-window construction returns a pure range validation refusal"
    )
)]
pub enum SqsReceiveMaxError {
    #[error(
        "{connector} ACK PARALLEL MAX must be between 1 and {max}, found {value}",
        connector = ConnectorKind::Sqs,
        max = SqsReceiveMax::MAX
    )]
    OutOfRange { value: u64 },
}

impl TryFrom<u64> for SqsReceiveMax {
    type Error = SqsReceiveMaxError;

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        let out_of_range = SqsReceiveMaxError::OutOfRange { value };
        let Ok(count) = u8::try_from(value) else {
            return Err(out_of_range);
        };
        if count > Self::MAX {
            return Err(out_of_range);
        }
        let Some(count) = NonZeroU8::new(count) else {
            return Err(out_of_range);
        };
        Ok(Self(count))
    }
}

impl From<SqsReceiveMax> for u64 {
    fn from(window: SqsReceiveMax) -> Self {
        u64::from(window.0.get())
    }
}

impl fmt::Display for SqsReceiveMax {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

connector_ingestors! {
    connector Sqs = "SQS";
    /// What an SQS ingestor reads.
    pub enum SqsIngestor;
    /// The alterations of the ingestors that read an SQS entity.
    pub enum SqsQueueIngestorAlteration;
    /// The entities an SQS ingestor reads.
    pub enum SqsIngestorEntity {
        Queue(SqsQueueIngestor => SqsQueueIngestorChange) = "QUEUE", "SQS";
    }
}

/// The largest message SQS accepts, 1 MiB counting its body and attributes, which is also the most
/// one `SendMessageBatch` request carries and the largest batch payload.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "SQS accepts a message, and a SendMessageBatch request, of at most 1 MiB"
    )
)]
pub const SQS_MESSAGE_SIZE_MAXIMUM: PayloadSizeLimit =
    match PayloadSizeLimit::new(nonzero_ext::nonzero!(1u64), ByteSizeUnit::MiB) {
        Some(maximum) => maximum,
        None => panic!("1 MiB fits in a 64-bit byte count"),
    };

/// The longest delay SQS gives one message, in the whole seconds `DelaySeconds` counts.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "SQS DelaySeconds accepts whole seconds from 0 to 900")
)]
pub const SQS_DELAY_MAXIMUM: Duration = Duration::from_secs(900);

/// The types an SQS message attribute's value carries, each under the data type SQS names it by: a
/// string as `String`, an integer as `Number` and bytes as `Binary`.
pub const SQS_ATTRIBUTE_VALUES: &[HeaderValueType] = &[
    HeaderValueType {
        ty: PropertyType::String,
        carried_as: "String",
    },
    HeaderValueType {
        ty: PropertyType::U8,
        carried_as: "Number",
    },
    HeaderValueType {
        ty: PropertyType::I8,
        carried_as: "Number",
    },
    HeaderValueType {
        ty: PropertyType::U16,
        carried_as: "Number",
    },
    HeaderValueType {
        ty: PropertyType::I16,
        carried_as: "Number",
    },
    HeaderValueType {
        ty: PropertyType::U32,
        carried_as: "Number",
    },
    HeaderValueType {
        ty: PropertyType::I32,
        carried_as: "Number",
    },
    HeaderValueType {
        ty: PropertyType::U64,
        carried_as: "Number",
    },
    HeaderValueType {
        ty: PropertyType::I64,
        carried_as: "Number",
    },
    HeaderValueType {
        ty: PropertyType::Bytes,
        carried_as: "Binary",
    },
];

/// The code AWS answers a request for a queue it does not have with, in the query-compatible form
/// its SDK reads a missing queue from.
pub const SQS_NON_EXISTENT_QUEUE_CODE: &str = "AWS.SimpleQueueService.NonExistentQueue";

/// The code a queue service answers a request for a queue it does not have with when it names only
/// the JSON protocol's error type, as ElasticMQ does.
pub const SQS_QUEUE_DOES_NOT_EXIST_CODE: &str = "QueueDoesNotExist";

/// The code SQS refuses a message longer than the queue accepts with.
pub const SQS_MESSAGE_TOO_LONG_CODE: &str = "MessageTooLong";

/// The code SQS refuses a value it does not accept with, whether the value is one message's body,
/// attribute or group or what the queue's deduplication needs: only the refusal's text tells them
/// apart.
const SQS_INVALID_PARAMETER_VALUE_CODE: &str = "InvalidParameterValue";

/// A refusal of one message's value, which its text names.
const fn sqs_refused_message_value(text: &'static str) -> ExternalOutcomeDeclaration {
    ExternalOutcomeDeclaration {
        answer: ExternalResponseCode::CodeWithText {
            code: SQS_INVALID_PARAMETER_VALUE_CODE,
            text,
        },
        outcome: ConnectorOutcome::RecordRejection,
    }
}

/// The outcomes an SQS QUEUE emitter declares for the queue service's answers, in the order they
/// match, whether the service refused a whole `SendMessage` or `SendMessageBatch` request or one
/// entry of a batch, so both request shapes classify an answer alike.
///
/// A refusal of the queue's deduplication comes first, because its text can also name the
/// message: a FIFO queue without content-based deduplication refuses a message without a
/// deduplication id until the queue or the emitter changes, which no message decides. A refusal of
/// a message's contents, length, body, attributes or group rejects that message. Queue access,
/// key configuration and credential refusals use the shared SQS outcomes.
pub const SQS_EMITTER_OUTCOMES: &[ExternalOutcomeDeclaration] = sqs_outcomes!(
    [
        ExternalOutcomeDeclaration {
            answer: ExternalResponseCode::CodeWithText {
                code: SQS_INVALID_PARAMETER_VALUE_CODE,
                text: "deduplication",
            },
            outcome: ConnectorOutcome::Transient,
        },
        sqs_code("InvalidMessageContents", ConnectorOutcome::RecordRejection),
        sqs_code(SQS_MESSAGE_TOO_LONG_CODE, ConnectorOutcome::RecordRejection),
        sqs_refused_message_value("message body"),
        sqs_refused_message_value("message attribute"),
        sqs_refused_message_value("messagegroupid"),
        sqs_refused_message_value("message group id"),
    ],
    []
);

/// One queue an SQS client sends to. The queue is kept as written: words and whole numbers joined
/// by hyphens, with an optional `.fifo` suffix.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct SqsQueueEmitter {
    pub mode: SqsQueuePublishingMode,
    pub client: ClientName,
    pub queue: SqsQueueName,
    pub fifo_group: Option<Expression>,
    pub send: SqsSend,
}

/// The request shape an SQS emitter sends its messages in.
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
    strum::IntoStaticStr,
)]
pub enum SqsSend {
    /// One `SendMessage` request for each message.
    #[strum(serialize = "SINGLE")]
    Single,
    /// `SendMessageBatch` requests of up to ten messages.
    #[strum(serialize = "BATCH")]
    Batch,
}

impl EmitterDeclaration for SqsQueueEmitter {
    const CAPABILITIES: EmitterEntityCapabilities = EmitterEntityCapabilities {
        events: crate::DeclaredEvents::NONE,
        instancing: crate::EmitterInstancingCapability::Instances,
        // An SQS message's attributes: one value per name, the last written, in no order, each a
        // string, a number or bytes.
        headers: Some(
            HeaderModel::exact(HeaderLayout::LastWins).with_typed_values(SQS_ATTRIBUTE_VALUES),
        ),
        reference: EmitterReferenceKind::Client(ConnectorKind::Sqs),
        body: EmitterBodyForm::Codec,
        payload: super::EmitterPayloadFormat::Codec,
        // A batch payload is one SQS message, so it fits within the message size SQS admits.
        batch: EmitterBatchLegality::Optional {
            maximum: Some(SQS_MESSAGE_SIZE_MAXIMUM),
        },
        requires_batch_transformation: false,
        publishing_modes: SqsQueuePublishingMode::KINDS,
        lost_in_flight: crate::LostInFlightDeclaration::Refused,
        locator: Some(LocatorDeclaration {
            keywords: "QUEUE",
            name: LocatorName::External(SqsQueueName::DECLARATION),
        }),
        options: &[
            OptionDeclaration {
                keywords: "FIFO GROUP",
                presence: OptionPresence::Optional { default: None },
                form: OptionForm::Value {
                    value: OptionValue::Expression,
                    example: "FIFO GROUP branch.tenant",
                },
            },
            OptionDeclaration {
                keywords: "SEND",
                presence: OptionPresence::Required,
                form: OptionForm::Choice(&[
                    OptionChoice {
                        name: "SINGLE",
                        value: None,
                        example: "SEND SINGLE",
                    },
                    OptionChoice {
                        name: "BATCH",
                        value: None,
                        example: "SEND BATCH",
                    },
                ]),
            },
        ],
        // A standard queue takes a per-message delay and a FIFO queue a deduplication id; the
        // registry holds each clause to the queue that takes it.
        envelope: &[
            EnvelopeClauseKind::Delay,
            EnvelopeClauseKind::DeduplicationId,
        ],
        external_code: Some(crate::ExternalCodeDeclaration {
            space: "queue service error code",
            form: "the error code the queue service names a refused entry or a failed request with",
            example: "InvalidMessageContents",
            outcomes: SQS_EMITTER_OUTCOMES,
        }),
        bounds: SQS_EMITTER_BOUNDS,
    };
}

impl EmitterEntityBody for SqsQueueEmitter {
    fn reference(&self) -> EmitterReference<'_> {
        EmitterReference::Client(EmitterClientReference {
            client: &self.client,
            connector: ConnectorKind::Sqs,
        })
    }

    fn client_mut(&mut self) -> Option<&mut ClientName> {
        Some(&mut self.client)
    }
}

/// One change an `ALTER SQS QUEUE EMITTER` writes to the body of the emitter it changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum SqsQueueEmitterChange {
    /// `SET QUEUE '<queue>'`.
    Queue(SqsQueueName),
    /// `SET FIFO GROUP <expression>`.
    FifoGroup(Expression),
    /// `DROP FIFO GROUP`: the emitter sends no message group.
    DropFifoGroup,
    /// `SET SEND SINGLE|BATCH`.
    Send(SqsSend),
    /// `SET MODE <mode>`.
    Mode(SqsQueuePublishingMode),
}

impl crate::EmitterEntityChange for SqsQueueEmitterChange {
    type Entity = SqsQueueEmitter;

    fn apply_to(
        &self,
        entity: &mut SqsQueueEmitter,
    ) -> error_stack::Result<(), crate::AlterEmitterError> {
        match self {
            Self::Queue(queue) => entity.queue = queue.clone(),
            Self::FifoGroup(group) => entity.fifo_group = Some(group.clone()),
            Self::DropFifoGroup => {
                if entity.fifo_group.take().is_none() {
                    return Err(error_stack::Report::new(
                        crate::AlterEmitterError::OptionNotWritten {
                            entity: <SqsQueueEmitter as crate::EmitterEntityModel>::KIND,
                            option: "FIFO GROUP",
                        },
                    ));
                }
            }
            Self::Send(send) => entity.send = *send,
            Self::Mode(mode) => entity.mode = mode.clone(),
        }
        Ok(())
    }

    fn to_canonical_plexus(&self) -> error_stack::Result<String, crate::CanonicalPlexusError> {
        let text = match self {
            Self::Queue(queue) => format!("SET QUEUE {}", crate::string_literal(queue.as_str())),
            Self::FifoGroup(group) => format!(
                "SET FIFO GROUP {}",
                crate::canonical::expression_to_plexus(group)?
            ),
            Self::DropFifoGroup => "DROP FIFO GROUP".to_owned(),
            Self::Send(send) => format!("SET SEND {}", send.keyword()),
            Self::Mode(mode) => format!("SET MODE {}", mode.publishing().to_canonical_plexus()),
        };
        Ok(text)
    }
}

connector_emitters! {
    connector Sqs = "SQS";
    /// What an SQS emitter writes.
    pub enum SqsEmitter;
    /// A publishing-policy change for one of this connector's emitter entities.
    pub enum SqsQueueEmitterMode;
    /// One change to the body of one of this connector's emitter entities.
    pub enum SqsEmitterChange;
    /// The entities an SQS emitter writes.
    pub enum SqsEmitterEntity {
        Queue(SqsQueueEmitter, SqsQueuePublishingMode, SqsQueueEmitterChange) = "QUEUE";
    }
}

super::publishing::emitter_modes! {
    pub enum SqsQueuePublishingMode {
        Ack { retry_policy: crate::EmitterRetryPolicy } => RequestAck,
    }
}

impl SqsQueueName {
    /// Whether this name identifies a FIFO queue, whose publication states its group.
    pub fn is_fifo(&self) -> bool {
        self.as_str().ends_with(SQS_FIFO_SUFFIX)
    }
}

impl SqsSend {
    /// The choice as a statement writes it after `SEND`.
    pub fn keyword(self) -> &'static str {
        self.into()
    }
}

#[cfg(test)]
#[path = "sqs_tests.rs"]
mod tests;
