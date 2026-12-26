//! The Kafka connector's vocabulary.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The Kafka client Model, the topic ingestor and emitter Models with their offset and
//!   delivery modes, a consumer group's start position and its alteration, the topic and consumer
//!   group names an ingestor reads with the rules Kafka holds them to, and what each entity declares.
//!   Client declarations also own public configuration keys, types and confidentiality, and the
//!   one name a client accepts for each librdkafka property.
//! - **Depends on.** The shared ingestor and emitter declarations and the names a body references.
//! - **Must not know.** The Kafka driver, or how a topic is consumed or
//!   produced to.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::{num::NonZeroU64, time::Duration};

use error_stack::Report;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use super::{
    bounds::{
        BufferBound, BufferCapacity, BufferOverflow, DeclaredBounds, DeclaredBuffer, DeclaredWait,
        WaitBound,
    },
    configured_client::configured_client,
    entity_union::{connector_emitters, connector_ingestors},
    external_name::{ExternalNameError, external_names, refuse_control_characters, require_length},
};
use crate::{
    AcknowledgementConfirmation, ChoiceRequirement, ClientName, ConnectorKind, DeclaredDelivery,
    DeclaredQuiesce, EmitterBatchLegality, EmitterBodyForm, EmitterClientReference,
    EmitterDeclaration, EmitterEntityBody, EmitterEntityCapabilities, EmitterReference,
    EmitterReferenceKind, EnvelopeClauseKind, HeaderLayout, HeaderModel, IngestAcknowledgement,
    IngestQuiesceMode, IngestStartPosition, IngestorDeclaration, IngestorDrive, IngestorEntityBody,
    IngestorEntityCapabilities, IngestorExecution, IngestorHostPolicy, IngestorMetadataDeclaration,
    IngestorMetadataField, IngestorMetadataType, IngestorReference, IngestorReferenceKind,
    IntakeFlush, LocatorDeclaration, LocatorName, NodeResolverUse, OptionChoice, OptionDeclaration,
    OptionForm, OptionPresence, OptionValue, PositionClass, RetryPolicy,
};

configured_client!(Kafka: unpooled, config CLIENT_CONFIG, CreateClientKafka => KafkaConfigEntry);

/// The current keys this connector reads, shared by validation, completion and inspection.
const CLIENT_CONFIG: crate::ClientConfigSchema = {
    use crate::{
        ClientConfigBlock::{Emitter, Ingestor},
        ClientConfigEntity, ClientConfigKey as K, ClientConfigNamespace, ClientConfigReaders,
        ClientConfigSchema, ClientConfigValue as V, EmitterEntityKind, IngestorEntityKind,
    };
    const CONSUMER: ClientConfigReaders =
        ClientConfigReaders::Only(&[ClientConfigEntity::Ingestor(IngestorEntityKind::Kafka(
            KafkaIngestorEntity::Topic,
        ))]);
    const PRODUCER: ClientConfigReaders =
        ClientConfigReaders::Only(&[ClientConfigEntity::Emitter(EmitterEntityKind::Kafka(
            KafkaEmitterEntity::Topic,
        ))]);
    ClientConfigSchema::new(
        &[
            K::required("bootstrap.servers", V::String).driver(),
            K::optional("client.id", V::String).driver(),
            K::optional("delivery.timeout.ms", V::UnsignedInteger)
                .driver()
                .in_block(Emitter, PRODUCER),
            K::optional("fetch.max.bytes", V::PositiveInteger)
                .driver()
                .in_block(Ingestor, CONSUMER),
            K::optional("fetch.wait.max.ms", V::UnsignedInteger)
                .driver()
                .in_block(Ingestor, CONSUMER),
            K::optional("heartbeat.interval.ms", V::PositiveInteger)
                .driver()
                .in_block(Ingestor, CONSUMER),
            K::optional("linger.ms", V::UnsignedInteger)
                .driver()
                .in_block(Emitter, PRODUCER),
            K::defaulted("max.partition.fetch.bytes", V::PositiveInteger, "1048576")
                .driver()
                .in_block(Ingestor, CONSUMER),
            K::optional("message.max.bytes", V::PositiveInteger).driver(),
            K::defaulted("queue.buffering.max.kbytes", V::PositiveInteger, "1048576")
                .driver()
                .in_block(Emitter, PRODUCER),
            K::optional("queue.buffering.max.messages", V::UnsignedInteger)
                .driver()
                .in_block(Emitter, PRODUCER),
            K::defaulted("queued.max.messages.kbytes", V::PositiveInteger, "65536")
                .driver()
                .in_block(Ingestor, CONSUMER),
            K::defaulted("queued.min.messages", V::PositiveInteger, "100000")
                .driver()
                .in_block(Ingestor, CONSUMER),
            K::optional("receive.message.max.bytes", V::PositiveInteger).driver(),
            K::optional("sasl.mechanism", V::String).driver(),
            K::optional("sasl.oauthbearer.config", V::String)
                .secret()
                .driver(),
            K::optional("sasl.password", V::String).secret().driver(),
            K::optional("sasl.username", V::String).secret().driver(),
            K::optional("security.protocol", V::String).driver(),
            K::optional("session.timeout.ms", V::PositiveInteger)
                .driver()
                .in_block(Ingestor, CONSUMER),
            K::optional("socket.timeout.ms", V::Milliseconds).driver(),
            K::optional(
                "ssl.ca.location",
                V::File(crate::ClientConfigFile::MountedFile),
            )
            .driver(),
            K::optional(
                "ssl.certificate.location",
                V::File(crate::ClientConfigFile::MountedFile),
            )
            .driver(),
            K::optional(
                "ssl.key.location",
                V::File(crate::ClientConfigFile::MountedFile),
            )
            .driver(),
            K::optional("ssl.key.password", V::String).secret().driver(),
            K::optional("ssl.key.pem", V::String).secret().driver(),
        ],
        &[ClientConfigNamespace::All],
        &[
            "auto.offset.reset",
            "delivery.report.only.error",
            "enable.auto.commit",
            "enable.partition.eof",
            "group.id",
        ],
    )
    .with_statement_keys(&[crate::ClientConfigStatementKey {
        key: "auto.offset.reset",
        clause: "START AT on the consumer group of the KAFKA TOPIC ingestor",
    }])
    .with_driver_aliases(LIBRDKAFKA_ALIASES, Some(LIBRDKAFKA_TOPIC_PREFIX))
};

/// The other names librdkafka reads for its properties, each with the name a Kafka client accepts
/// instead: the Apache Kafka Java client's, which librdkafka reads as an alias. Sorted by the name
/// refused, as read from the property table of librdkafka 2.12.1, which the Kafka connector links
/// and whose own name lookup its tests hold these pairs to.
const LIBRDKAFKA_ALIASES: &[crate::ClientConfigAlias] = {
    use crate::ClientConfigAlias as A;
    &[
        A {
            alias: "compression.codec",
            accepted: "compression.type",
        },
        A {
            alias: "fetch.message.max.bytes",
            accepted: "max.partition.fetch.bytes",
        },
        A {
            alias: "max.in.flight",
            accepted: "max.in.flight.requests.per.connection",
        },
        A {
            alias: "message.send.max.retries",
            accepted: "retries",
        },
        A {
            alias: "message.timeout.ms",
            accepted: "delivery.timeout.ms",
        },
        A {
            alias: "metadata.broker.list",
            accepted: "bootstrap.servers",
        },
        A {
            alias: "queue.buffering.max.ms",
            accepted: "linger.ms",
        },
        A {
            alias: "request.required.acks",
            accepted: "acks",
        },
        A {
            alias: "sasl.mechanisms",
            accepted: "sasl.mechanism",
        },
        A {
            alias: "sasl.oauthbearer.client.id",
            accepted: "sasl.oauthbearer.client.credentials.client.id",
        },
        A {
            alias: "sasl.oauthbearer.client.secret",
            accepted: "sasl.oauthbearer.client.credentials.client.secret",
        },
    ]
};

/// librdkafka reads a key that names none of its global properties as a property of the default
/// topic configuration, after stripping a leading `topic.`, so that spelling would be a second
/// name for each default-topic property. Its own global properties whose names begin with the
/// prefix, as read from librdkafka 2.12.1's property table, stay what they are.
const LIBRDKAFKA_TOPIC_PREFIX: crate::ClientConfigStrippedPrefix =
    crate::ClientConfigStrippedPrefix {
        prefix: "topic.",
        properties: &[
            "topic.blacklist",
            "topic.metadata.propagation.max.ms",
            "topic.metadata.refresh.fast.cnt",
            "topic.metadata.refresh.fast.interval.ms",
            "topic.metadata.refresh.interval.ms",
            "topic.metadata.refresh.sparse",
        ],
    };

/// The longest topic Kafka admits, in bytes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a Kafka broker refuses a topic name longer than 249 characters, the rule the \
                  Ingestors manual publishes for KAFKA TOPIC"
    )
)]
const KAFKA_TOPIC_MAX: usize = 249;
/// The longest consumer group Nervix joins, in bytes. Kafka bounds a group only by the length of
/// its protocol string, so this bound is Nervix's own.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the Ingestors manual publishes 1 to 255 bytes as the consumer-group rule CREATE \
                  and ALTER apply, a bound Kafka leaves to its protocol string"
    )
)]
const KAFKA_CONSUMER_GROUP_MAX: usize = 255;

external_names! {
    /// A Kafka topic: 1 to 249 ASCII letters, digits, `.`, `_` and `-`, and neither `.` nor `..`,
    /// as the broker itself requires.
    pub struct KafkaTopicName => kafka_topic_rule, label "kafka_topic", example "orders";
    /// A Kafka consumer group: 1 to 255 bytes without control characters.
    pub struct KafkaConsumerGroupName => kafka_consumer_group_rule, label "kafka_consumer_group",
        example "readers";
}

impl KafkaTopicName {
    /// Transfers the validated spelling into a fixed string allocation.
    pub fn into_boxed_str(self) -> Box<str> {
        self.0.into_boxed_str()
    }
}

fn kafka_topic_rule(text: &str) -> Result<(), ExternalNameError> {
    require_length(text, KAFKA_TOPIC_MAX)?;
    let refused = text
        .chars()
        .find(|ch| !(ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-')));
    if let Some(ch) = refused {
        return Err(ExternalNameError::InvalidChar { ch });
    }
    match text {
        "." => Err(ExternalNameError::Reserved { name: "." }),
        ".." => Err(ExternalNameError::Reserved { name: ".." }),
        _ => Ok(()),
    }
}

fn kafka_consumer_group_rule(text: &str) -> Result<(), ExternalNameError> {
    require_length(text, KAFKA_CONSUMER_GROUP_MAX)?;
    refuse_control_characters(text)
}

/// One topic a Kafka client consumes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct KafkaTopicIngestor {
    pub client: ClientName,
    pub topic: KafkaTopicName,
    pub offset_mode: KafkaOffsetMode,
    pub instances: crate::IngestorInstances,
    pub mode: KafkaIngestMode,
    /// The `RATE LIMIT` clauses the body writes after its delivery mode, in order.
    pub rate_limits: crate::RateLimits,
    pub quiesce: IngestQuiesceMode,
}

/// How long a KAFKA TOPIC ingestor's consumer-group commit waits for its coordinator's answer
/// before the commit fails. The ingestor's group commits and this entity's declared wait both read
/// it.
#[cfg_attr(
    nervix_lint,
    expect(
        nervix::hidden_tunable,
        reason = "how long a group coordinator takes to answer a commit depends on the Kafka \
                  cluster; the wait stays fixed until its repair task declares it on the KAFKA \
                  TOPIC ingestor's Plexus surface https://app.clickup.com/t/86bd5vvd3"
    )
)]
pub const KAFKA_COMMIT_ANSWER_DEADLINE: Duration = Duration::from_secs(30);

/// The same reconnect settings apply to the producer and consumer.
const KAFKA_DRIVER_RECONNECT: &str = "librdkafka uses reconnect.backoff.ms (100 ms) and \
                                      reconnect.backoff.max.ms (10 s) to schedule its own broker \
                                      reconnects. The host's retry policy paces its next call.";

const KAFKA_CLIENT_CREATION_ADMISSION: DeclaredWait = DeclaredWait {
    wait: "connector admission and local TLS file reads during client creation",
    bound: WaitBound::Unbounded,
};

const KAFKA_CLIENT_THREAD_START: DeclaredWait = DeclaredWait {
    wait: "librdkafka threads initializing during client creation",
    bound: WaitBound::Driver("60 s for the driver's threads to start"),
};

/// What the connector of a KAFKA TOPIC ingestor holds and how long it waits.
const KAFKA_INGESTOR_BOUNDS: DeclaredBounds = DeclaredBounds {
    buffers: &[
        DeclaredBuffer {
            holds: "an inherited consumer group's unadmitted native partition position",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Items {
                    count: 1,
                    unit: "position per inherited group reader",
                },
                overflow: BufferOverflow::Backpressure,
            },
        },
        DeclaredBuffer {
            holds: "a read failure report after a gathered prefix",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Items {
                    count: 1,
                    unit: "report per ingestor instance",
                },
                overflow: BufferOverflow::Backpressure,
            },
        },
        DeclaredBuffer {
            holds: "messages librdkafka prefetches for one consumer across its partitions: \
                    queued.max.messages.kbytes (default 65536 KiB of 1000 bytes) and \
                    queued.min.messages per partition (default 100000); a fetch sent below the \
                    bound can overshoot it by one fetch response per broker, each at most \
                    fetch.max.bytes, which librdkafka derives as the queue bound capped at \
                    52428800 and raised to message.max.bytes unless set",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Setting("queued.max.messages.kbytes"),
                overflow: BufferOverflow::Backpressure,
            },
        },
        DeclaredBuffer {
            holds: "a consumer-group rebalance taken from the driver before its native reply",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Items {
                    count: 1,
                    unit: "partition list per Kafka consumer",
                },
                overflow: BufferOverflow::Backpressure,
            },
        },
        // A consumer runs one control operation at a time, under its control turn, and one
        // group commit at a time; an emitter's producer looks its partitions up one publish at a
        // time; a client's destruction runs only once those jobs gave its last handle back.
        DeclaredBuffer {
            holds: "admitted synchronous control jobs waiting for or holding a connector worker",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Items {
                    count: 2,
                    unit: "jobs per Kafka client",
                },
                overflow: BufferOverflow::Backpressure,
            },
        },
    ],
    waits: &[
        KAFKA_CLIENT_CREATION_ADMISSION,
        KAFKA_CLIENT_THREAD_START,
        DeclaredWait {
            wait: "name resolution",
            bound: WaitBound::Unbounded,
        },
        DeclaredWait {
            wait: "connection setup: TCP, TLS and SASL",
            bound: WaitBound::Driver("socket.connection.setup.timeout.ms, 30 s"),
        },
        DeclaredWait {
            wait: "a fetch",
            bound: WaitBound::Driver("socket.timeout.ms, 60 s"),
        },
        DeclaredWait {
            wait: "a consumer-group offset commit",
            bound: WaitBound::Fixed(KAFKA_COMMIT_ANSWER_DEADLINE),
        },
        DeclaredWait {
            wait: "the driver giving up a commit whose deadline passed, or the last commit of a \
                   consumer it closes in MODE NO ACK",
            bound: WaitBound::Driver(
                "session.timeout.ms, 45 s, while it finds no coordinator, and socket.timeout.ms, \
                 60 s, for each of at most 3 attempts to send the commit and have it answered",
            ),
        },
        DeclaredWait {
            wait: "metadata, partition inspection, offset lookups, watermarks and seeks including \
                   executor admission",
            bound: WaitBound::Driver("socket.timeout.ms, 60 s per control job"),
        },
        DeclaredWait {
            wait: "subscribe, assign, pause, resume fetches and unsubscribe",
            bound: WaitBound::Unbounded,
        },
        DeclaredWait {
            wait: "taking up or giving up a consumer-group assignment, including connector \
                   admission",
            bound: WaitBound::Unbounded,
        },
        DeclaredWait {
            wait: "destroying a consumer that joined its group, for its LeaveGroup answer",
            bound: WaitBound::Driver("5 s per LeaveGroup request"),
        },
    ],
    driver_limits: &[
        "Kafka clients accept one name per property and refuse Nervix-owned keys. The ingestor \
         supplies group.id, auto.offset.reset and enable.auto.commit, and disables \
         enable.partition.eof. The client may set allow.auto.create.topics; otherwise \
         librdkafka's consumer default is false.",
        KAFKA_DRIVER_RECONNECT,
        "An inherited consumer-group reader disables automatic offset storage and stores only \
         positions in its committed external partition set. It pauses and rewinds an unadmitted \
         partition through connector control execution, retaining its position until that work \
         finishes. The broker confirms that exact unread starting offset before the reader can \
         retire, so even a subsequent START AT LATEST join cannot skip it; replacing the reader \
         after a topology commit admits the partition.",
        "Connector control execution uses the node's connector semaphore. librdkafka sends a \
         commit again by itself once the group has a reachable coordinator, and a commit still \
         unanswered after its caller's 30 s deadline retains its worker and the ingestor's one \
         in-flight commit until librdkafka ends it. Native subscribe, assign, pause, resume and \
         unsubscribe from explicit control calls have no cancellable deadline; their caller waits \
         socket.timeout.ms at most. A group rebalance yields its poll until the connector worker \
         finishes the native assignment or revocation, with no separate timer and no new fetch in \
         between.",
        "While the host holds the loop, during a read allowance hold or while a payload waits for \
         a data-path permit, a consumer-group ingestor services its group from half of \
         max.poll.interval.ms after it last took a record, the cadence on which the driver's \
         stream wakes a waiting reader. One job of the same control turn pauses fetching, and the \
         ingestor then polls the stream as a read does. Each rebalance takes one more job, which \
         also pauses what the group assigned. The driver can discard its own prefetched copies; \
         the next admitted read resumes from its unread position. No record buffer is added.",
        "A consumer whose last handle is gone is destroyed by one connector control job, which \
         waits for a place rather than being refused; no Nervix key changes librdkafka's 5 s \
         LeaveGroup timeout.",
        "A fetch response is at most receive.message.max.bytes, which librdkafka derives as \
         fetch.max.bytes + 512 and at least 100000000 unless set; a larger response fails the \
         broker connection, which librdkafka reconnects.",
    ],
};

/// What the connector of a KAFKA TOPIC emitter holds and how long it waits.
const KAFKA_EMITTER_BOUNDS: DeclaredBounds = DeclaredBounds {
    buffers: &[
        DeclaredBuffer {
            holds: "native topic metadata response for verification or PARTITION FROM BRANCH, at \
                    most receive.message.max.bytes (default 100000000)",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Setting("receive.message.max.bytes"),
                overflow: BufferOverflow::FailPublish,
            },
        },
        DeclaredBuffer {
            holds: "records the producer queues under ACK: queue.buffering.max.kbytes (default \
                    1048576 KiB) and queue.buffering.max.messages (default 100000)",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Setting("queue.buffering.max.kbytes"),
                overflow: BufferOverflow::Backpressure,
            },
        },
        DeclaredBuffer {
            holds: "records the producer queues under NO ACK: queue.buffering.max.kbytes (default \
                    1048576 KiB) and queue.buffering.max.messages (default 100000)",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Setting("queue.buffering.max.kbytes"),
                overflow: BufferOverflow::FailPublish,
            },
        },
        DeclaredBuffer {
            holds: "records awaiting confirmation under ACK",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Setting("ACK PARALLEL MAX"),
                overflow: BufferOverflow::Backpressure,
            },
        },
    ],
    waits: &[
        KAFKA_CLIENT_CREATION_ADMISSION,
        KAFKA_CLIENT_THREAD_START,
        DeclaredWait {
            wait: "commands memory and a connector worker before topic verification or PARTITION \
                   FROM BRANCH metadata (node backpressure)",
            bound: WaitBound::Unbounded,
        },
        DeclaredWait {
            wait: "the Kafka metadata call for topic verification or PARTITION FROM BRANCH",
            bound: WaitBound::Driver("socket.timeout.ms (60 s by default, maximum 300 s)"),
        },
        DeclaredWait {
            wait: "a produce request",
            bound: WaitBound::Driver("request.timeout.ms, 30 s"),
        },
        DeclaredWait {
            wait: "delivery under NO ACK",
            bound: WaitBound::Driver("delivery.timeout.ms, 300 s"),
        },
        DeclaredWait {
            wait: "delivery under ACK",
            bound: WaitBound::Clause("ACK TIMEOUT"),
        },
        DeclaredWait {
            wait: "a failed publish under ACK, for the reports of the records its purge gave up",
            bound: WaitBound::Clause("ACK TIMEOUT"),
        },
        DeclaredWait {
            wait: "destroying a producer, for its polling thread and the reports of the records \
                   its purge failed",
            bound: WaitBound::Driver("100 ms poll, then a 500 ms flush"),
        },
    ],
    driver_limits: &[
        "Kafka clients accept one name per property and refuse Nervix-owned keys. The emitter \
         checks the topic with the producer's allow.auto.create.topics setting before publishing; \
         librdkafka defaults it to true. MODE ACK sets delivery.timeout.ms from ACK TIMEOUT.",
        KAFKA_DRIVER_RECONNECT,
        "librdkafka can resend a failed produce request up to retries times, until the record's \
         delivery.timeout.ms passes. Under ACK the emitter's RETRY POLICY can then retry \
         unresolved records. Under NO ACK a record librdkafka gives up is lost. With idempotence \
         off, a resend after a lost answer can store the same record twice. With more than one \
         request in flight, a resend can also put one key's records out of order under NO ACK and \
         ACK PARALLEL. enable.idempotence=true lets the broker discard resent copies from the \
         same producer and preserves their order. max.in.flight.requests.per.connection=1 \
         preserves order alone.",
        "librdkafka ends an idempotent producer for good once it can no longer keep its promise, \
         such as when the broker lost records it had confirmed or does not let the client write \
         idempotently. The emitter opens another producer at its next attempt. Idempotence holds \
         within one producer: under ACK a record the ended one sent without an answer can be \
         stored twice; under NO ACK the records it queued are lost, and the first record through \
         the next one waits for the broker's answer.",
        "message.max.bytes 1000000",
        "A record whose payload exceeds the whole queue.buffering.max.kbytes is rejected through \
         the emitter's error arms.",
        "A producer whose last handle is gone is destroyed by one connector control job, which \
         waits for a place rather than being refused; no Nervix key changes rust-rdkafka's 100 ms \
         poll or 500 ms flush, and librdkafka then joins its threads, a broker thread still \
         resolving a name included.",
    ],
};

// The driver names the answers of the Kafka outcome table with rd_kafka_err2name. Broker codes are
// positive. The leading underscores identify errors librdkafka raises itself, which have no broker
// code. The table is written in sections, and a connector that has to tell one section's answers
// from the others' reads that section, never a list of its own.

/// The refusals of a produced record itself, each of the one record the broker or librdkafka
/// judged. Only a producer meets them.
const KAFKA_RECORD_REFUSALS: &[crate::ExternalOutcomeDeclaration] = {
    use crate::ConnectorOutcome::RecordRejection;
    &[
        kafka_outcome("INVALID_MSG", RecordRejection),
        kafka_outcome("INVALID_MSG_SIZE", RecordRejection),
        kafka_outcome("MSG_SIZE_TOO_LARGE", RecordRejection),
        kafka_outcome("INVALID_TIMESTAMP", RecordRejection),
        kafka_outcome("INVALID_RECORD", RecordRejection),
    ]
};

/// The refusals of a Kafka client's credentials: its SASL handshake and authentication, and
/// librdkafka's own authentication failure. They come as the client connects, before it sends a
/// request, so librdkafka reports one on the client's event queue rather than as the answer to a
/// request, and a request that waited for the connection ends without an answer of its own.
pub const KAFKA_AUTHENTICATION_REFUSALS: &[crate::ExternalOutcomeDeclaration] = {
    use crate::ConnectorOutcome::Misconfiguration;
    &[
        kafka_outcome("SASL_AUTHENTICATION_FAILED", Misconfiguration),
        kafka_outcome("_AUTHENTICATION", Misconfiguration),
        kafka_outcome("UNSUPPORTED_SASL_MECHANISM", Misconfiguration),
        kafka_outcome("ILLEGAL_SASL_STATE", Misconfiguration),
    ]
};

/// The answers to a connected client's requests that refuse what its role may do, or say that a
/// topic or a partition it names does not exist.
const KAFKA_ACCESS_REFUSALS: &[crate::ExternalOutcomeDeclaration] = {
    use crate::ConnectorOutcome::Misconfiguration;
    &[
        kafka_outcome("TOPIC_AUTHORIZATION_FAILED", Misconfiguration),
        kafka_outcome("GROUP_AUTHORIZATION_FAILED", Misconfiguration),
        kafka_outcome("CLUSTER_AUTHORIZATION_FAILED", Misconfiguration),
        kafka_outcome("TRANSACTIONAL_ID_AUTHORIZATION_FAILED", Misconfiguration),
        kafka_outcome("DELEGATION_TOKEN_AUTHORIZATION_FAILED", Misconfiguration),
        kafka_outcome("UNKNOWN_TOPIC_OR_PART", Misconfiguration),
        kafka_outcome("UNKNOWN_TOPIC_ID", Misconfiguration),
        kafka_outcome("_UNKNOWN_TOPIC", Misconfiguration),
        kafka_outcome("_UNKNOWN_PARTITION", Misconfiguration),
    ]
};

/// The sections of the Kafka outcome table, in its order. A produced record's own refusals come
/// first, so the ingestor's outcomes are the rows after them.
const KAFKA_OUTCOME_SECTIONS: &[&[crate::ExternalOutcomeDeclaration]] = &[
    KAFKA_RECORD_REFUSALS,
    KAFKA_AUTHENTICATION_REFUSALS,
    KAFKA_ACCESS_REFUSALS,
];

/// Every answer a Kafka entity declares an outcome for: the rows of each section, section after
/// section.
const KAFKA_OUTCOME_ROWS: [crate::ExternalOutcomeDeclaration;
    kafka_outcome_count(KAFKA_OUTCOME_SECTIONS)] = kafka_outcome_table(KAFKA_OUTCOME_SECTIONS);

const KAFKA_OUTCOMES: &[crate::ExternalOutcomeDeclaration] = &KAFKA_OUTCOME_ROWS;

const fn kafka_outcome(
    code: &'static str,
    outcome: crate::ConnectorOutcome,
) -> crate::ExternalOutcomeDeclaration {
    crate::ExternalOutcomeDeclaration {
        answer: crate::ExternalResponseCode::Code(code),
        outcome,
    }
}

/// How many rows `sections` hold together.
const fn kafka_outcome_count(sections: &[&[crate::ExternalOutcomeDeclaration]]) -> usize {
    let mut count = 0;
    let mut section = 0;
    while section < sections.len() {
        count += sections[section].len();
        section += 1;
    }
    count
}

/// The rows of `sections`, section after section, as one table of the `ROWS` rows they hold.
///
/// The table starts as copies of its first row, and every place of it is then written with its own
/// row.
const fn kafka_outcome_table<const ROWS: usize>(
    sections: &[&[crate::ExternalOutcomeDeclaration]],
) -> [crate::ExternalOutcomeDeclaration; ROWS] {
    assert!(kafka_outcome_count(sections) == ROWS);
    let mut table = [sections[0][0]; ROWS];
    let mut filled = 0;
    let mut section = 0;
    while section < sections.len() {
        let mut row = 0;
        while row < sections[section].len() {
            table[filled] = sections[section][row];
            filled += 1;
            row += 1;
        }
        section += 1;
    }
    table
}

/// An ingestor declares every section but a produced record's own refusals, which only a producer
/// meets.
const KAFKA_INGESTOR_OUTCOMES: &[crate::ExternalOutcomeDeclaration] =
    KAFKA_OUTCOMES.split_at(KAFKA_RECORD_REFUSALS.len()).1;

/// A Kafka record's position, key, timestamp and null-value state.
/// The external partition coordinate, filled from the connector's native position.
const PARTITION_METADATA: IngestorMetadataField =
    IngestorMetadataField::new("partition", IngestorMetadataType::I32);

const KAFKA_TOPIC_METADATA: IngestorMetadataDeclaration = IngestorMetadataDeclaration::new(&[
    IngestorMetadataField::new("topic", IngestorMetadataType::String),
    PARTITION_METADATA,
    IngestorMetadataField::new("offset", IngestorMetadataType::I64),
    IngestorMetadataField::new("key", IngestorMetadataType::Bytes),
    IngestorMetadataField::new("timestamp", IngestorMetadataType::Datetime),
    IngestorMetadataField::new("timestamp_type", IngestorMetadataType::String),
    IngestorMetadataField::new("tombstone", IngestorMetadataType::Bool),
]);

/// The keywords that open a `KAFKA TOPIC` ingestor's offset ownership.
const OFFSET_BY_OPTION: &str = "OFFSET BY";

/// The offsets the domain keeps, which `INSTANCES PER TRANSPORT PARTITION` needs: each instance owns
/// the offsets of the partitions dealt to its index and commits them through its own unit, while a
/// consumer group's coordinator deals the partitions among the group's members itself.
const DOMAIN_OWNED_OFFSETS: &[ChoiceRequirement] = &[ChoiceRequirement {
    option: OFFSET_BY_OPTION,
    choices: &[KafkaOffsetMode::DOMAIN_CHOICE],
}];

impl KafkaTopicIngestor {
    /// The choice a statement whose offsets `offset_mode` owns makes for the declared option opened
    /// by `option`: the option a requirement of this entity names.
    pub fn offsets_choice(offset_mode: &KafkaOffsetMode, option: &str) -> Option<&'static str> {
        match option {
            OFFSET_BY_OPTION => Some(offset_mode.choice()),
            _ => None,
        }
    }
}

impl IngestorDeclaration for KafkaTopicIngestor {
    const EXTERNAL_OUTCOMES: &'static [crate::ExternalOutcomeDeclaration] = KAFKA_INGESTOR_OUTCOMES;

    const CAPABILITIES: IngestorEntityCapabilities = IngestorEntityCapabilities {
        external_partitions: crate::IngestorExternalPartitions::Enumerated(PARTITION_METADATA),
        events: crate::DeclaredEvents::NONE,
        instancing: crate::IngestorInstancingCapability::PerTransportPartition {
            requires: DOMAIN_OWNED_OFFSETS,
            // Under either offset ownership the topic's partitions are dealt among the instances of
            // a fixed count, so every count fits beside every choice.
            competing_requires: &[],
        },
        // A Kafka record carries its headers as a list, in the order written, repeats included.
        headers: Some(
            HeaderModel::exact(HeaderLayout::OrderedRepeats).with_value_reading(
                "Nervix reads values as UTF-8, replacing each invalid sequence with U+FFFD. A \
                 null value reads as an empty string. Both keep the header in its original \
                 position.",
            ),
        ),
        metadata: KAFKA_TOPIC_METADATA,
        payload: crate::IngestorPayloadDeclaration::BYTES,
        host: IngestorHostPolicy {
            execution: IngestorExecution::ScheduledNode,
            drive: IngestorDrive::Reads {
                flush: IntakeFlush::WithIngestGroup,
            },
            // The driver resolves the brokers it connects to.
            resolver: NodeResolverUse::Unused,
        },
        reference: IngestorReferenceKind::Client(ConnectorKind::Kafka),
        position_class: PositionClass::Replayable,
        acknowledgement_confirmation: AcknowledgementConfirmation::Answered,
        delivery: &[
            DeclaredDelivery::NO_ACK,
            DeclaredDelivery::ACK_SEQUENTIAL,
            DeclaredDelivery::ACK_PARALLEL,
        ],
        quiesce: &[DeclaredQuiesce::SUSPEND],
        // The broker keeps every record until the consumer fetches it, so the host reads only what
        // its allowance admits.
        rate_limit: crate::RateLimitDeclaration::PauseAndSkip,
        locator: Some(LocatorDeclaration {
            keywords: "TOPIC",
            name: LocatorName::External(KafkaTopicName::DECLARATION),
        }),
        options: &[
            OptionDeclaration {
                keywords: OFFSET_BY_OPTION,
                presence: OptionPresence::Required,
                // A consumer group's name comes before its start position, as each example writes
                // the option in full.
                form: OptionForm::Choice(&[
                    OptionChoice {
                        name: KafkaOffsetMode::DOMAIN_CHOICE,
                        value: None,
                        example: "OFFSET BY DOMAIN",
                    },
                    OptionChoice {
                        name: KafkaOffsetMode::GROUP_FROM_EARLIEST_CHOICE,
                        value: Some(OptionValue::Name(KafkaConsumerGroupName::DECLARATION)),
                        example: "OFFSET BY CONSUMER GROUP 'readers' START AT EARLIEST",
                    },
                    OptionChoice {
                        name: KafkaOffsetMode::GROUP_FROM_LATEST_CHOICE,
                        value: Some(OptionValue::Name(KafkaConsumerGroupName::DECLARATION)),
                        example: "OFFSET BY CONSUMER GROUP 'readers' START AT LATEST",
                    },
                ]),
            },
            OptionDeclaration::TRANSPORT_PARTITION_INSTANCES,
        ],
        bounds: KAFKA_INGESTOR_BOUNDS,
    };
}

impl IngestorEntityBody for KafkaTopicIngestor {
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

    /// Who owns this ingestor's offsets, which writing `INSTANCES PER TRANSPORT PARTITION`
    /// requires.
    fn chosen(&self, option: &str) -> Option<&'static str> {
        match option {
            "INSTANCES" => Some(self.instances.choice()),
            _ => Self::offsets_choice(&self.offset_mode, option),
        }
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum KafkaOffsetMode {
    /// `CONSUMER GROUP '<group>' START AT EARLIEST|LATEST`: the group's offsets on the broker own
    /// the positions, and a partition without a usable committed offset starts at `start_at`.
    ConsumerGroup {
        group: KafkaConsumerGroupName,
        start_at: IngestStartPosition,
    },
    /// `DOMAIN`: the domain's offset records own the positions, and the domain's start point
    /// places every partition, so this mode has no start position of its own.
    Domain,
}

impl KafkaOffsetMode {
    /// The `OFFSET BY` choice that leaves the offsets to the domain, as the entity declares it.
    pub const DOMAIN_CHOICE: &'static str = "DOMAIN";
    /// The `OFFSET BY` choice of a consumer group that starts at the earliest retained record.
    pub const GROUP_FROM_EARLIEST_CHOICE: &'static str = "CONSUMER GROUP START AT EARLIEST";
    /// The `OFFSET BY` choice of a consumer group that starts at the broker's end.
    pub const GROUP_FROM_LATEST_CHOICE: &'static str = "CONSUMER GROUP START AT LATEST";

    /// The name of the `OFFSET BY` choice this mode makes, as the entity declares it.
    pub const fn choice(&self) -> &'static str {
        match self {
            Self::Domain => Self::DOMAIN_CHOICE,
            Self::ConsumerGroup {
                start_at: IngestStartPosition::Earliest,
                ..
            } => Self::GROUP_FROM_EARLIEST_CHOICE,
            Self::ConsumerGroup {
                start_at: IngestStartPosition::Latest,
                ..
            } => Self::GROUP_FROM_LATEST_CHOICE,
        }
    }

    fn set_start_at(
        &mut self,
        position: IngestStartPosition,
    ) -> error_stack::Result<(), crate::AlterIngestorError> {
        match self {
            Self::ConsumerGroup { start_at, .. } => *start_at = position,
            Self::Domain => {
                return Err(Report::new(
                    crate::AlterIngestorError::DomainKafkaStartPosition,
                ));
            }
        }
        Ok(())
    }
}

/// One change an `ALTER KAFKA TOPIC INGESTOR` writes to the body of the ingestor it changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum KafkaTopicIngestorChange {
    /// `SET TOPIC '<topic>'`.
    Topic(KafkaTopicName),
    /// `SET OFFSET BY DOMAIN | CONSUMER GROUP '<group>' START AT EARLIEST|LATEST`.
    OffsetBy(KafkaOffsetMode),
    /// `SET START AT EARLIEST|LATEST`: where a consumer group starts, its group kept.
    StartAt(IngestStartPosition),
    /// `SET MODE <mode>`.
    Mode(KafkaIngestMode),
}

impl crate::IngestorEntityChange for KafkaTopicIngestorChange {
    type Entity = KafkaTopicIngestor;

    fn apply_to(
        &self,
        entity: &mut KafkaTopicIngestor,
    ) -> error_stack::Result<(), crate::AlterIngestorError> {
        match self {
            Self::Topic(topic) => entity.topic = topic.clone(),
            Self::OffsetBy(offset_mode) => entity.offset_mode = offset_mode.clone(),
            Self::StartAt(position) => entity.offset_mode.set_start_at(*position)?,
            Self::Mode(mode) => entity.mode = mode.clone(),
        }
        Ok(())
    }

    fn to_canonical_plexus(&self) -> error_stack::Result<String, crate::CanonicalPlexusError> {
        let text = match self {
            Self::Topic(topic) => format!("SET TOPIC {}", crate::string_literal(topic.as_str())),
            Self::OffsetBy(offset_mode) => {
                format!("SET OFFSET BY {}", offset_mode.to_canonical_plexus())
            }
            Self::StartAt(position) => format!("SET START AT {position}"),
            Self::Mode(mode) => {
                format!("SET MODE {}", mode.acknowledgement().to_canonical_plexus())
            }
        };
        Ok(text)
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum KafkaIngestMode {
    AckParallel {
        max: NonZeroU64,
        batch_timeout: String,
        timeout: String,
        retry_policy: RetryPolicy,
    },
    AckSequential {
        timeout: String,
        retry_policy: RetryPolicy,
    },
    NoAck,
}

impl KafkaIngestMode {
    pub fn acknowledgement(&self) -> IngestAcknowledgement<'_> {
        match self {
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
            Self::AckSequential {
                timeout,
                retry_policy,
            } => IngestAcknowledgement::Sequential {
                timeout,
                retry: retry_policy,
            },
            Self::NoAck => IngestAcknowledgement::Unacknowledged,
        }
    }
}

connector_ingestors! {
    connector Kafka = "KAFKA";
    /// What a Kafka ingestor reads.
    pub enum KafkaIngestor;
    /// The alterations of the ingestors that read a Kafka entity.
    pub enum KafkaTopicIngestorAlteration;
    /// The entities a Kafka ingestor reads.
    pub enum KafkaIngestorEntity {
        Topic(KafkaTopicIngestor => KafkaTopicIngestorChange) = "TOPIC", "Kafka";
    }
}

/// One topic a Kafka client produces to.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct KafkaTopicEmitter {
    pub mode: KafkaTopicPublishingMode,
    pub client: ClientName,
    pub topic: KafkaTopicName,
}

impl EmitterDeclaration for KafkaTopicEmitter {
    const CAPABILITIES: EmitterEntityCapabilities = EmitterEntityCapabilities {
        events: crate::DeclaredEvents::NONE,
        instancing: crate::EmitterInstancingCapability::Instances,
        // A Kafka record carries its headers as a list, in the order written, repeats included.
        headers: Some(HeaderModel::exact(HeaderLayout::OrderedRepeats)),
        reference: EmitterReferenceKind::Client(ConnectorKind::Kafka),
        body: EmitterBodyForm::Codec,
        payload: super::EmitterPayloadFormat::Codec,
        batch: EmitterBatchLegality::Optional { maximum: None },
        requires_batch_transformation: false,
        publishing_modes: KafkaTopicPublishingMode::KINDS,
        lost_in_flight: crate::LostInFlightDeclaration::Refused,
        locator: Some(LocatorDeclaration {
            keywords: "TOPIC",
            name: LocatorName::External(KafkaTopicName::DECLARATION),
        }),
        options: &[],
        // A Kafka record carries its create time beside its key, headers and payload. It has no
        // persistence, routing or retention flag, no delayed delivery, no reply target and no
        // per-record message or deduplication identity, and its headers carry what properties
        // would.
        envelope: &[
            EnvelopeClauseKind::Key,
            EnvelopeClauseKind::PartitionFromBranch,
            EnvelopeClauseKind::Timestamp,
        ],
        properties: &[],
        external_code: Some(crate::ExternalCodeDeclaration {
            space: "Kafka broker error, by librdkafka's name",
            form: "upper-case words joined by underscores, as rd_kafka_err2name names the code \
                   the broker answered with",
            example: "MSG_SIZE_TOO_LARGE",
            outcomes: KAFKA_OUTCOMES,
        }),
        bounds: KAFKA_EMITTER_BOUNDS,
    };
}

impl EmitterEntityBody for KafkaTopicEmitter {
    fn reference(&self) -> EmitterReference<'_> {
        EmitterReference::Client(EmitterClientReference {
            client: &self.client,
            connector: ConnectorKind::Kafka,
        })
    }

    fn client_mut(&mut self) -> Option<&mut ClientName> {
        Some(&mut self.client)
    }
}

/// One change an `ALTER KAFKA TOPIC EMITTER` writes to the body of the emitter it changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum KafkaTopicEmitterChange {
    /// `SET TOPIC '<name>'`.
    Topic(KafkaTopicName),
    /// `SET MODE <mode>`.
    Mode(KafkaTopicPublishingMode),
}

impl crate::EmitterEntityChange for KafkaTopicEmitterChange {
    type Entity = KafkaTopicEmitter;

    fn apply_to(
        &self,
        entity: &mut KafkaTopicEmitter,
    ) -> error_stack::Result<(), crate::AlterEmitterError> {
        match self {
            Self::Topic(name) => entity.topic = name.clone(),
            Self::Mode(mode) => entity.mode = mode.clone(),
        }
        Ok(())
    }

    fn to_canonical_plexus(&self) -> error_stack::Result<String, crate::CanonicalPlexusError> {
        let text = match self {
            Self::Topic(name) => format!("SET TOPIC {}", crate::string_literal(name.as_str())),
            Self::Mode(mode) => format!("SET MODE {}", mode.publishing().to_canonical_plexus()),
        };
        Ok(text)
    }
}

connector_emitters! {
    connector Kafka = "KAFKA";
    /// What a Kafka emitter writes.
    pub enum KafkaEmitter;
    /// A publishing-policy change for one of this connector's emitter entities.
    pub enum KafkaTopicEmitterMode;
    /// One change to the body of one of this connector's emitter entities.
    pub enum KafkaEmitterChange;
    /// The entities a Kafka emitter writes.
    pub enum KafkaEmitterEntity {
        Topic(KafkaTopicEmitter, KafkaTopicPublishingMode, KafkaTopicEmitterChange) = "TOPIC";
    }
}

super::publishing::emitter_modes! {
    pub enum KafkaTopicPublishingMode {
        NoAck { retry_policy: crate::EmitterRetryPolicy } => NoAck,
        Ack { window: crate::AckWindow, ack_timeout: String, retry_policy: crate::EmitterRetryPolicy } => BrokerAck,
    }
}

#[cfg(test)]
#[path = "kafka_tests.rs"]
mod tests;
