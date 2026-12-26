//! The RabbitMQ connector's vocabulary.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The RabbitMQ client Model, the queue ingestor and emitter Models and the exchange
//!   emitter Model with their delivery modes, the queue and exchange names with the rule AMQP holds
//!   them to, the routing key an exchange emitter computes for every record, and what each entity
//!   declares, the metadata a delivery exposes and the outcomes of the broker's answers included.
//!   Client declarations also own public configuration keys, types and confidentiality.
//! - **Depends on.** The shared ingestor and emitter declarations and the names a body references.
//! - **Must not know.** The AMQP driver, or how a queue is consumed or a queue or an exchange is
//!   published to.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::num::NonZeroU16;

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use super::{
    bounds::{
        BufferBound, BufferCapacity, BufferOverflow, DEFAULT_CONNECT_TIMEOUT, DeadlineKey,
        DeclaredBounds, DeclaredBuffer, DeclaredWait, OmittedDeadline, WaitBound,
    },
    configured_client::configured_client,
    declaration::{OptionForm, OptionPresence, OptionValue},
    entity_union::{connector_emitters, connector_ingestors},
    external_name::{ExternalNameError, external_names, require_length},
};
use crate::{
    AcknowledgementConfirmation, ClientName, ConnectorKind, ConnectorOutcome, DeclaredDelivery,
    DeclaredQuiesce, EmitterBatchLegality, EmitterBodyForm, EmitterClientReference,
    EmitterDeclaration, EmitterEntityBody, EmitterEntityCapabilities, EmitterReference,
    EmitterReferenceKind, EnvelopeClauseKind, Expression, ExternalCodeDeclaration,
    ExternalOutcomeDeclaration, ExternalResponseCode, HeaderLayout, HeaderModel,
    IngestAcknowledgement, IngestQuiesceMode, IngestorDeclaration, IngestorDrive,
    IngestorEntityBody, IngestorEntityCapabilities, IngestorExecution, IngestorHostPolicy,
    IngestorMetadataDeclaration, IngestorMetadataField, IngestorMetadataType, IngestorReference,
    IngestorReferenceKind, IntakeFlush, LocatorDeclaration, LocatorName, NodeResolverUse,
    OptionDeclaration, PositionClass, RetryPolicy,
};

configured_client!(RabbitMq: unpooled, config CLIENT_CONFIG, CreateClientRabbitMq => RabbitMqConfigEntry);

/// The client key that sets how many deliveries Lapin holds for a `MODE NO ACK` ingestor before it
/// stops reading the connection.
pub const RABBITMQ_NO_ACK_BUFFER_MESSAGES: &str = "no_ack_buffer_messages";

/// The client key that sets the largest delivery body, in bytes, Lapin assembles for a QUEUE
/// ingestor. A queue ingestor requires it.
pub const RABBITMQ_MAX_MESSAGE_SIZE: &str = "max_message_size";

/// The current keys this connector reads, shared by validation, completion and inspection.
const CLIENT_CONFIG: crate::ClientConfigSchema = {
    use crate::{
        ClientConfigBlock, ClientConfigEntity, ClientConfigKey as K, ClientConfigReaders,
        ClientConfigSchema, ClientConfigValue as V, IngestorEntityKind,
    };
    ClientConfigSchema::new(
        &[
            K::required("addr", V::DriverAddress),
            K::CONNECT_TIMEOUT,
            // The largest delivery body Lapin assembles for a QUEUE ingestor, in bytes. A body its
            // content header announces as larger is read past and dropped frame by frame; the
            // ingestor settles that delivery for good and reports it. The broker never announces
            // its own maximum message size, so no default stands in for it.
            K::required(RABBITMQ_MAX_MESSAGE_SIZE, V::PositiveInteger).in_block(
                ClientConfigBlock::Ingestor,
                ClientConfigReaders::Only(&[ClientConfigEntity::Ingestor(
                    IngestorEntityKind::RabbitMq(RabbitMqIngestorEntity::Queue),
                )]),
            ),
            // The most deliveries Lapin holds for a `MODE NO ACK` ingestor before it stops reading
            // the connection, 8 where omitted: it reads again once half of them are taken. The
            // acknowledged modes keep the broker's prefetch window instead.
            K::defaulted(RABBITMQ_NO_ACK_BUFFER_MESSAGES, V::PositiveInteger, "8").in_block(
                ClientConfigBlock::Ingestor,
                ClientConfigReaders::Only(&[ClientConfigEntity::Ingestor(
                    IngestorEntityKind::RabbitMq(RabbitMqIngestorEntity::Queue),
                )]),
            ),
            K::TIMEOUT,
            K::TLS_CA.only_for_scheme("addr", "amqps"),
            K::TLS_CERT.only_for_scheme("addr", "amqps"),
            K::TLS_KEY.only_for_scheme("addr", "amqps"),
        ],
        &[],
        &[],
    )
};

/// The longest queue or exchange name AMQP 0-9-1 carries, in bytes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "AMQP 0-9-1 encodes queue and exchange names as one-byte-length short strings"
    )
)]
const RABBITMQ_NAME_MAX: usize = 255;

external_names! {
    /// A RabbitMQ queue: 1 to 255 bytes, the length AMQP 0-9-1 carries a queue name in.
    pub struct RabbitMqQueueName => rabbitmq_name_rule, label "rabbitmq_queue", example "orders";
    /// A RabbitMQ exchange: 1 to 255 bytes, the length AMQP 0-9-1 carries an exchange name in. The
    /// default exchange, whose name is empty, is the one a QUEUE emitter publishes through.
    pub struct RabbitMqExchangeName => rabbitmq_name_rule, label "rabbitmq_exchange", example "events";
}

fn rabbitmq_name_rule(text: &str) -> Result<(), ExternalNameError> {
    require_length(text, RABBITMQ_NAME_MAX)
}

/// What every reply text of RabbitMQ's refusal of a message above its `max_message_size` contains.
/// AMQP gives that refusal no code of its own. The broker closes the channel with the 406 of every
/// failed precondition, and only the text names the message's size and the limit.
pub const RABBITMQ_MESSAGE_SIZE_REFUSAL: &str = "PRECONDITION_FAILED - message size";

/// `ACCESS_REFUSED`: the broker does not accept the login, or its user may not do what it asked.
const ACCESS_REFUSED: ExternalOutcomeDeclaration = ExternalOutcomeDeclaration {
    answer: ExternalResponseCode::Number(403),
    outcome: ConnectorOutcome::Misconfiguration,
};
/// `NOT_FOUND`: the broker has no queue or exchange of the name it was asked for.
const NOT_FOUND: ExternalOutcomeDeclaration = ExternalOutcomeDeclaration {
    answer: ExternalResponseCode::Number(404),
    outcome: ConnectorOutcome::Misconfiguration,
};

/// What a RabbitMQ broker answers an emitter with, whichever entity it publishes to, and what each
/// answer means. A message comes back in a `basic.return`, which rejects its record. A channel or a
/// connection is closed with a reply code and a reply text, and a close named here by neither is
/// transient.
pub const RABBITMQ_REPLY_CODES: ExternalCodeDeclaration = ExternalCodeDeclaration {
    space: "AMQP reply code",
    form: "a decimal number, the reply code of the broker's basic.return, or of the channel or \
           connection close",
    example: "312",
    outcomes: &[
        // `CONTENT_TOO_LARGE` and `NO_ROUTE`, which a broker returns a message with.
        ExternalOutcomeDeclaration {
            answer: ExternalResponseCode::Number(311),
            outcome: ConnectorOutcome::RecordRejection,
        },
        ExternalOutcomeDeclaration {
            answer: ExternalResponseCode::Number(312),
            outcome: ConnectorOutcome::RecordRejection,
        },
        ACCESS_REFUSED,
        NOT_FOUND,
        ExternalOutcomeDeclaration {
            answer: ExternalResponseCode::Text(RABBITMQ_MESSAGE_SIZE_REFUSAL),
            outcome: ConnectorOutcome::RecordRejection,
        },
    ],
};

/// One queue a RabbitMQ client consumes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct RabbitMqQueueIngestor {
    pub client: ClientName,
    pub queue: RabbitMqQueueName,
    pub instances: crate::IngestorInstances,
    pub mode: RabbitMqIngestMode,
    /// The `RATE LIMIT` clauses the body writes after its delivery mode, in order.
    pub rate_limits: crate::RateLimits,
    pub quiesce: IngestQuiesceMode,
}

/// What the connector of a RABBITMQ QUEUE ingestor holds and how long it waits.
const RABBITMQ_INGESTOR_BOUNDS: DeclaredBounds = DeclaredBounds {
    buffers: &[
        DeclaredBuffer {
            holds: "Lapin's receive and send buffers, each starting at 64 KiB and grown to hold \
                    one frame, up to the negotiated frame_max; frame_max is the smaller of the \
                    URI's frame_max query and the broker's (RabbitMQ's default is 131,072 bytes), \
                    and at most 16 MiB where the URI leaves it out",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Setting("one frame_max each way, at least 64 KiB"),
                overflow: BufferOverflow::Backpressure,
            },
        },
        DeclaredBuffer {
            holds: "the body of one delivery Lapin assembles frame by frame; a delivery whose \
                    content header announces a larger body is read past without being held, one \
                    frame at a time, then rejected without requeue in an acknowledged mode and \
                    reported as a LIMIT failure",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Setting(RABBITMQ_MAX_MESSAGE_SIZE),
                overflow: BufferOverflow::DropAndCount,
            },
        },
        DeclaredBuffer {
            holds: "deliveries the broker sent that the host has not taken, in Lapin's consumer \
                    queue; broker prefetch bounds it in acknowledged modes, and under NO ACK \
                    Lapin stops reading the connection once the queue is full and reads again \
                    once half of it is taken",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Setting(
                    "no_ack_buffer_messages under NO ACK, 8 by default; 1 under ACK SEQUENTIAL; \
                     ACK PARALLEL MAX otherwise",
                ),
                overflow: BufferOverflow::Backpressure,
            },
        },
        DeclaredBuffer {
            holds: "deliveries gathered for one host read",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Setting(
                    "1 under NO ACK and ACK SEQUENTIAL; ACK PARALLEL MAX otherwise, at most 65,535",
                ),
                overflow: BufferOverflow::Backpressure,
            },
        },
    ],
    waits: &[
        DeclaredWait {
            wait: "gathering further deliveries after the first under ACK PARALLEL; cancellation \
                   hands over every delivery already gathered",
            bound: WaitBound::Clause("BATCH TIMEOUT"),
        },
        DeclaredWait {
            wait: "connection: name resolution, address attempts, TLS, the AMQP handshake, \
                   channel open and consume",
            bound: WaitBound::Key {
                key: DeadlineKey::ConnectTimeout,
                omitted: OmittedDeadline::Default(DEFAULT_CONNECT_TIMEOUT),
            },
        },
        DeclaredWait {
            wait: "a silent connection",
            bound: WaitBound::Driver("twice the negotiated heartbeat"),
        },
    ],
    driver_limits: &[
        "Consumer prefetch is 1 under ACK SEQUENTIAL and ACK PARALLEL MAX under ACK PARALLEL, at \
         most 65,535; the broker holds back deliveries beyond that window.",
        "NO ACK has no prefetch window: while the deliveries Lapin holds wait for the host, Lapin \
         reads nothing more from the connection, so TCP holds the broker back and what the broker \
         has not sent stays in the queue. Heartbeats continue, and the unread connection does not \
         count as a silent broker. What TCP and the broker's flow control hold in flight is lost \
         with the connection, as every NO ACK delivery is.",
        "A frame above the negotiated frame_max ends the connection.",
        "AMQP lets a client decline no message body, so the body of a delivery above \
         max_message_size still crosses the network: Lapin reads it, one frame at a time, before \
         the next delivery. The broker drops a rejected delivery, or routes it to the queue's \
         dead-letter exchange where one is configured.",
    ],
};

/// What the connector of a RabbitMQ emitter holds between its writes, whichever entity it
/// publishes to.
const RABBITMQ_EMITTER_BUFFERS: &[DeclaredBuffer] = &[
    DeclaredBuffer {
        holds: "Lapin's receive and send buffers, each starting at 64 KiB and grown to hold one \
                frame, up to the negotiated frame_max; frame_max is the smaller of the URI's \
                frame_max query and the broker's (RabbitMQ's default is 131,072 bytes), and at \
                most 16 MiB where the URI leaves it out",
        bound: BufferBound::Bounded {
            capacity: BufferCapacity::Setting("one frame_max each way, at least 64 KiB"),
            overflow: BufferOverflow::Backpressure,
        },
    },
    DeclaredBuffer {
        holds: "the frames of each publish Lapin queues for the connection, its whole payload",
        bound: BufferBound::Bounded {
            capacity: BufferCapacity::Setting("the publishes awaiting confirmation"),
            overflow: BufferOverflow::Backpressure,
        },
    },
    DeclaredBuffer {
        holds: "publishes awaiting confirmation",
        bound: BufferBound::Bounded {
            capacity: BufferCapacity::Setting("ACK PARALLEL MAX, 1 under ACK SEQUENTIAL"),
            overflow: BufferOverflow::Backpressure,
        },
    },
    DeclaredBuffer {
        holds: "messages the broker returns unrouted under MANDATORY, until the write that \
                published them reads them",
        bound: BufferBound::Bounded {
            capacity: BufferCapacity::Setting("the messages of one write"),
            overflow: BufferOverflow::Backpressure,
        },
    },
];

/// The waits of a RabbitMQ emitter after its connection opens, whichever entity it publishes to.
const PUBLISH_WAIT: DeclaredWait = DeclaredWait {
    wait: "a publish",
    bound: WaitBound::Unbounded,
};
const CONFIRMATION_WAIT: DeclaredWait = DeclaredWait {
    wait: "a confirmation under ACK",
    bound: WaitBound::Clause("ACK TIMEOUT"),
};
const ROUND_TRIP_WAIT: DeclaredWait = DeclaredWait {
    wait: "the round trip that ends a publish under NO ACK",
    bound: WaitBound::Key {
        key: DeadlineKey::Timeout,
        omitted: OmittedDeadline::Unbounded,
    },
};

/// What the connector of a RABBITMQ QUEUE emitter holds and how long it waits.
const RABBITMQ_QUEUE_EMITTER_BOUNDS: DeclaredBounds = DeclaredBounds {
    buffers: RABBITMQ_EMITTER_BUFFERS,
    waits: &[
        DeclaredWait {
            wait: "connection: name resolution, address attempts, TLS, the AMQP handshake, \
                   channel open, confirm select and the queue check",
            bound: WaitBound::Key {
                key: DeadlineKey::ConnectTimeout,
                omitted: OmittedDeadline::Default(DEFAULT_CONNECT_TIMEOUT),
            },
        },
        PUBLISH_WAIT,
        CONFIRMATION_WAIT,
        ROUND_TRIP_WAIT,
    ],
    driver_limits: &["A frame above the negotiated frame_max ends the connection."],
};

/// What the connector of a RABBITMQ EXCHANGE emitter holds and how long it waits.
const RABBITMQ_EXCHANGE_EMITTER_BOUNDS: DeclaredBounds = DeclaredBounds {
    buffers: RABBITMQ_EMITTER_BUFFERS,
    waits: &[
        DeclaredWait {
            wait: "connection: name resolution, address attempts, TLS, the AMQP handshake, \
                   channel open, confirm select and the exchange check",
            bound: WaitBound::Key {
                key: DeadlineKey::ConnectTimeout,
                omitted: OmittedDeadline::Default(DEFAULT_CONNECT_TIMEOUT),
            },
        },
        PUBLISH_WAIT,
        CONFIRMATION_WAIT,
        ROUND_TRIP_WAIT,
    ],
    driver_limits: &[
        "A frame above the negotiated frame_max ends the connection.",
        "A routing key longer than the 255 bytes an AMQP short string carries is not sent; its \
         record is rejected.",
    ],
};

/// What a RabbitMQ delivery exposes: the envelope its broker attached to it, then the AMQP basic
/// properties its publisher set, each in the exact type AMQP 0-9-1 writes. The timestamp is the
/// instant AMQP's count of whole seconds since the Unix epoch names.
const RABBITMQ_QUEUE_METADATA: IngestorMetadataDeclaration = IngestorMetadataDeclaration::new(&[
    IngestorMetadataField::new("exchange", IngestorMetadataType::String),
    IngestorMetadataField::new("routing_key", IngestorMetadataType::String),
    IngestorMetadataField::new("delivery_tag", IngestorMetadataType::U64),
    IngestorMetadataField::new("redelivered", IngestorMetadataType::Bool),
    IngestorMetadataField::new("content_type", IngestorMetadataType::String),
    IngestorMetadataField::new("content_encoding", IngestorMetadataType::String),
    IngestorMetadataField::new("message_id", IngestorMetadataType::String),
    IngestorMetadataField::new("correlation_id", IngestorMetadataType::String),
    IngestorMetadataField::new("reply_to", IngestorMetadataType::String),
    IngestorMetadataField::new("type", IngestorMetadataType::String),
    IngestorMetadataField::new("app_id", IngestorMetadataType::String),
    IngestorMetadataField::new("user_id", IngestorMetadataType::String),
    IngestorMetadataField::new("priority", IngestorMetadataType::U8),
    IngestorMetadataField::new("expiration", IngestorMetadataType::String),
    IngestorMetadataField::new("timestamp", IngestorMetadataType::Datetime),
]);

impl IngestorDeclaration for RabbitMqQueueIngestor {
    const CAPABILITIES: IngestorEntityCapabilities = IngestorEntityCapabilities {
        external_partitions: crate::IngestorExternalPartitions::None,
        events: crate::DeclaredEvents::NONE,
        instancing: crate::IngestorInstancingCapability::Instances,
        // An AMQP field table holds one value per name, in ascending order of name.
        headers: Some(HeaderModel::exact(HeaderLayout::SortedByName)),
        metadata: RABBITMQ_QUEUE_METADATA,
        payload: crate::IngestorPayloadDeclaration::BYTES,
        host: IngestorHostPolicy {
            execution: IngestorExecution::ScheduledNode,
            drive: IngestorDrive::Reads {
                flush: IntakeFlush::WithIngestGroup,
            },
            resolver: NodeResolverUse::Required,
        },
        reference: IngestorReferenceKind::Client(ConnectorKind::RabbitMq),
        position_class: PositionClass::BrokerRedelivered,
        acknowledgement_confirmation: AcknowledgementConfirmation::Written,
        delivery: &[
            DeclaredDelivery::NO_ACK,
            DeclaredDelivery::ACK_SEQUENTIAL,
            DeclaredDelivery::ACK_PARALLEL,
        ],
        quiesce: &[DeclaredQuiesce::SUSPEND],
        // An acknowledging consumer is sent at most its prefetch window of unacknowledged messages;
        // under NO ACK the connection stops being read while Lapin holds one delivery for the host.
        rate_limit: crate::RateLimitDeclaration::PauseIn {
            pause_modes: &[
                crate::IngestDeliveryKind::AckSequential,
                crate::IngestDeliveryKind::AckParallel,
            ],
            pause_refusal: crate::RateLimitPauseRefusal::BrokerDeletesNoAck,
        },
        locator: Some(LocatorDeclaration {
            keywords: "QUEUE",
            name: LocatorName::External(RabbitMqQueueName::DECLARATION),
        }),
        options: &[OptionDeclaration::INSTANCES],
        bounds: RABBITMQ_INGESTOR_BOUNDS,
    };

    /// A consumer publishes nothing, so no answer refuses a record of it.
    const EXTERNAL_OUTCOMES: &'static [ExternalOutcomeDeclaration] = &[ACCESS_REFUSED, NOT_FOUND];
}

impl IngestorEntityBody for RabbitMqQueueIngestor {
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
        self.mode.acknowledgement().map_parallel_max(Into::into)
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum RabbitMqIngestMode {
    AckSequential {
        timeout: String,
        retry_policy: RetryPolicy,
    },
    NoAck,
    AckParallel {
        /// AMQP's nonzero, 16-bit consumer prefetch count.
        max: NonZeroU16,
        batch_timeout: String,
        timeout: String,
        retry_policy: RetryPolicy,
    },
}

impl RabbitMqIngestMode {
    pub fn acknowledgement(&self) -> IngestAcknowledgement<'_, NonZeroU16> {
        match self {
            Self::NoAck => IngestAcknowledgement::Unacknowledged,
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
                max: *max,
                batch_timeout,
                timeout,
                retry: retry_policy,
            },
        }
    }
}

/// One change an `ALTER RABBITMQ QUEUE INGESTOR` writes to the body of the ingestor it changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum RabbitMqQueueIngestorChange {
    /// `SET QUEUE '<queue>'`.
    Queue(RabbitMqQueueName),
    /// `SET MODE <mode>`.
    Mode(RabbitMqIngestMode),
}

impl crate::IngestorEntityChange for RabbitMqQueueIngestorChange {
    type Entity = RabbitMqQueueIngestor;

    fn apply_to(
        &self,
        entity: &mut RabbitMqQueueIngestor,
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

connector_ingestors! {
    connector RabbitMq = "RABBITMQ";
    /// What a RabbitMQ ingestor reads.
    pub enum RabbitMqIngestor;
    /// The alterations of the ingestors that read a RabbitMQ entity.
    pub enum RabbitMqQueueIngestorAlteration;
    /// The entities a RabbitMQ ingestor reads.
    pub enum RabbitMqIngestorEntity {
        Queue(RabbitMqQueueIngestor => RabbitMqQueueIngestorChange) = "QUEUE", "RabbitMQ";
    }
}

/// One queue a RabbitMQ client publishes to.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct RabbitMqQueueEmitter {
    pub mode: RabbitMqQueuePublishingMode,
    pub client: ClientName,
    pub queue: RabbitMqQueueName,
}

/// AMQP Basic properties shared by queue and exchange publication.
const RABBITMQ_LOST_IN_FLIGHT: crate::LostInFlightDeclaration =
    crate::LostInFlightDeclaration::Partial(crate::PartialTransfers {
        unit: crate::TransferUnit::RoundTripMessages,
        modes: &[crate::EmitterPublishingModeKind::NoAck],
        transports: crate::LostInFlightTransports::Any,
    });

const RABBITMQ_EMITTER_PROPERTIES: &[crate::PropertyDeclaration] = &[
    crate::PropertyDeclaration {
        name: "content_type",
        ty: crate::PropertyType::String,
    },
    crate::PropertyDeclaration {
        name: "content_encoding",
        ty: crate::PropertyType::String,
    },
    crate::PropertyDeclaration {
        name: "message_id",
        ty: crate::PropertyType::String,
    },
    crate::PropertyDeclaration {
        name: "correlation_id",
        ty: crate::PropertyType::String,
    },
    crate::PropertyDeclaration {
        name: "reply_to",
        ty: crate::PropertyType::String,
    },
    crate::PropertyDeclaration {
        name: "expiration",
        ty: crate::PropertyType::String,
    },
    crate::PropertyDeclaration {
        name: "priority",
        ty: crate::PropertyType::U8,
    },
    crate::PropertyDeclaration {
        name: "type",
        ty: crate::PropertyType::String,
    },
    crate::PropertyDeclaration {
        name: "app_id",
        ty: crate::PropertyType::String,
    },
    crate::PropertyDeclaration {
        name: "user_id",
        ty: crate::PropertyType::String,
    },
];

const RABBITMQ_EMITTER_ENVELOPE: &[EnvelopeClauseKind] = &[
    EnvelopeClauseKind::Persistent,
    EnvelopeClauseKind::Mandatory,
    EnvelopeClauseKind::Timestamp,
];

impl EmitterDeclaration for RabbitMqQueueEmitter {
    const CAPABILITIES: EmitterEntityCapabilities = EmitterEntityCapabilities {
        events: crate::DeclaredEvents::NONE,
        instancing: crate::EmitterInstancingCapability::Instances,
        // An AMQP field table holds one value per name, in ascending order of name.
        headers: Some(HeaderModel::exact(HeaderLayout::SortedByName)),
        reference: EmitterReferenceKind::Client(ConnectorKind::RabbitMq),
        body: EmitterBodyForm::Codec,
        payload: super::EmitterPayloadFormat::Codec,
        batch: EmitterBatchLegality::Optional { maximum: None },
        requires_batch_transformation: false,
        publishing_modes: RabbitMqQueuePublishingMode::KINDS,
        lost_in_flight: RABBITMQ_LOST_IN_FLIGHT,
        locator: Some(LocatorDeclaration {
            keywords: "QUEUE",
            name: LocatorName::External(RabbitMqQueueName::DECLARATION),
        }),
        options: &[],
        envelope: RABBITMQ_EMITTER_ENVELOPE,
        properties: RABBITMQ_EMITTER_PROPERTIES,
        external_code: Some(RABBITMQ_REPLY_CODES),
        bounds: RABBITMQ_QUEUE_EMITTER_BOUNDS,
    };
}

impl EmitterEntityBody for RabbitMqQueueEmitter {
    fn reference(&self) -> EmitterReference<'_> {
        EmitterReference::Client(EmitterClientReference {
            client: &self.client,
            connector: ConnectorKind::RabbitMq,
        })
    }

    fn client_mut(&mut self) -> Option<&mut ClientName> {
        Some(&mut self.client)
    }
}

/// One exchange a RabbitMQ client publishes to, and the key the exchange routes each record by.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct RabbitMqExchangeEmitter {
    pub mode: RabbitMqExchangePublishingMode,
    pub client: ClientName,
    pub exchange: RabbitMqExchangeName,
    /// `ROUTING KEY <expression>`: the exact, non-null, non-sensitive `STRING` each record is
    /// routed by, which the host computes for every record it publishes.
    pub routing_key: Expression,
}

impl EmitterDeclaration for RabbitMqExchangeEmitter {
    const CAPABILITIES: EmitterEntityCapabilities = EmitterEntityCapabilities {
        events: crate::DeclaredEvents::NONE,
        instancing: crate::EmitterInstancingCapability::Instances,
        // An AMQP field table holds one value per name, in ascending order of name.
        headers: Some(HeaderModel::exact(HeaderLayout::SortedByName)),
        reference: EmitterReferenceKind::Client(ConnectorKind::RabbitMq),
        body: EmitterBodyForm::Codec,
        payload: super::EmitterPayloadFormat::Codec,
        batch: EmitterBatchLegality::Optional { maximum: None },
        requires_batch_transformation: false,
        publishing_modes: RabbitMqExchangePublishingMode::KINDS,
        lost_in_flight: RABBITMQ_LOST_IN_FLIGHT,
        locator: Some(LocatorDeclaration {
            keywords: "EXCHANGE",
            name: LocatorName::External(RabbitMqExchangeName::DECLARATION),
        }),
        options: &[OptionDeclaration {
            keywords: "ROUTING KEY",
            presence: OptionPresence::Required,
            form: OptionForm::Value {
                value: OptionValue::Expression,
                example: "ROUTING KEY input.category",
            },
        }],
        envelope: RABBITMQ_EMITTER_ENVELOPE,
        properties: RABBITMQ_EMITTER_PROPERTIES,
        external_code: Some(RABBITMQ_REPLY_CODES),
        bounds: RABBITMQ_EXCHANGE_EMITTER_BOUNDS,
    };
}

impl EmitterEntityBody for RabbitMqExchangeEmitter {
    fn reference(&self) -> EmitterReference<'_> {
        EmitterReference::Client(EmitterClientReference {
            client: &self.client,
            connector: ConnectorKind::RabbitMq,
        })
    }

    fn client_mut(&mut self) -> Option<&mut ClientName> {
        Some(&mut self.client)
    }

    fn routing_key(&self) -> Option<&Expression> {
        Some(&self.routing_key)
    }
}

/// One change an `ALTER RABBITMQ QUEUE EMITTER` writes to the body of the emitter it changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum RabbitMqQueueEmitterChange {
    /// `SET QUEUE '<name>'`.
    Queue(RabbitMqQueueName),
    /// `SET MODE <mode>`.
    Mode(RabbitMqQueuePublishingMode),
}

impl crate::EmitterEntityChange for RabbitMqQueueEmitterChange {
    type Entity = RabbitMqQueueEmitter;

    fn apply_to(
        &self,
        entity: &mut RabbitMqQueueEmitter,
    ) -> error_stack::Result<(), crate::AlterEmitterError> {
        match self {
            Self::Queue(name) => entity.queue = name.clone(),
            Self::Mode(mode) => entity.mode = mode.clone(),
        }
        Ok(())
    }

    fn to_canonical_plexus(&self) -> error_stack::Result<String, crate::CanonicalPlexusError> {
        let text = match self {
            Self::Queue(name) => format!("SET QUEUE {}", crate::string_literal(name.as_str())),
            Self::Mode(mode) => format!("SET MODE {}", mode.publishing().to_canonical_plexus()),
        };
        Ok(text)
    }
}

/// One change an `ALTER RABBITMQ EXCHANGE EMITTER` writes to the body of the emitter it changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum RabbitMqExchangeEmitterChange {
    /// `SET EXCHANGE '<name>'`.
    Exchange(RabbitMqExchangeName),
    /// `SET ROUTING KEY <expression>`.
    RoutingKey(Expression),
    /// `SET MODE <mode>`.
    Mode(RabbitMqExchangePublishingMode),
}

impl crate::EmitterEntityChange for RabbitMqExchangeEmitterChange {
    type Entity = RabbitMqExchangeEmitter;

    fn apply_to(
        &self,
        entity: &mut RabbitMqExchangeEmitter,
    ) -> error_stack::Result<(), crate::AlterEmitterError> {
        match self {
            Self::Exchange(name) => entity.exchange = name.clone(),
            Self::RoutingKey(routing_key) => entity.routing_key = routing_key.clone(),
            Self::Mode(mode) => entity.mode = mode.clone(),
        }
        Ok(())
    }

    fn to_canonical_plexus(&self) -> error_stack::Result<String, crate::CanonicalPlexusError> {
        let text = match self {
            Self::Exchange(name) => {
                format!("SET EXCHANGE {}", crate::string_literal(name.as_str()))
            }
            Self::RoutingKey(routing_key) => {
                format!(
                    "SET ROUTING KEY {}",
                    crate::expression_to_plexus(routing_key)?
                )
            }
            Self::Mode(mode) => format!("SET MODE {}", mode.publishing().to_canonical_plexus()),
        };
        Ok(text)
    }
}

connector_emitters! {
    connector RabbitMq = "RABBITMQ";
    /// What a RabbitMQ emitter writes.
    pub enum RabbitMqEmitter;
    /// A publishing-policy change for one of this connector's emitter entities.
    pub enum RabbitMqEmitterMode;
    /// One change to the body of one of this connector's emitter entities.
    pub enum RabbitMqEmitterChange;
    /// The entities a RabbitMQ emitter writes.
    pub enum RabbitMqEmitterEntity {
        Queue(RabbitMqQueueEmitter, RabbitMqQueuePublishingMode, RabbitMqQueueEmitterChange) = "QUEUE";
        Exchange(RabbitMqExchangeEmitter, RabbitMqExchangePublishingMode, RabbitMqExchangeEmitterChange) = "EXCHANGE";
    }
}

super::publishing::emitter_modes! {
    pub enum RabbitMqQueuePublishingMode {
        NoAck { retry_policy: crate::EmitterRetryPolicy } => NoAck,
        Ack { window: crate::AckWindow, ack_timeout: String, retry_policy: crate::EmitterRetryPolicy } => BrokerAck,
    }
}

super::publishing::emitter_modes! {
    pub enum RabbitMqExchangePublishingMode {
        NoAck { retry_policy: crate::EmitterRetryPolicy } => NoAck,
        Ack { window: crate::AckWindow, ack_timeout: String, retry_policy: crate::EmitterRetryPolicy } => BrokerAck,
    }
}

#[cfg(test)]
mod tests;
