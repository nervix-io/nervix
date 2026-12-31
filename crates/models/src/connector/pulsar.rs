//! The Pulsar connector's vocabulary.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The Pulsar client Model, the topic ingestor and emitter Models with their delivery
//!   modes, the topic and subscription names an ingestor reads with the rules Pulsar holds them to,
//!   the namespace that qualifies a local topic name, who owns an ingestor's subscription and the
//!   type it reads as, and what each entity declares, its broker's answers among them.
//!   Client declarations also own public configuration keys, types, defaults and confidentiality.
//! - **Depends on.** The shared ingestor and emitter declarations and the names a body references.
//! - **Must not know.** The Pulsar driver, or how a topic is consumed or
//!   produced to.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::num::NonZeroU64;

use error_stack::Report;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

mod outcomes;

pub use outcomes::{
    PULSAR_AUTHENTICATION_ERROR, PULSAR_AUTHORIZATION_ERROR, PULSAR_DELIVERY_DELAY_REFUSAL,
    PULSAR_MAX_MESSAGE_SIZE_EXCEEDED, PULSAR_NOT_ALLOWED_ERROR, PULSAR_SUBSCRIPTION_NOT_FOUND,
    PULSAR_TOPIC_EMITTER_CODES, PULSAR_TOPIC_NOT_FOUND, PULSAR_TOPIC_SIZE_REFUSAL,
};

use super::{
    bounds::{
        BufferBound, BufferCapacity, BufferCounting, BufferName, BufferOverflow, DeclaredBounds,
        DeclaredBuffer, DeclaredWait, WaitBound,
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

configured_client!(Pulsar: unpooled, CreateClientPulsar => PulsarConfigEntry);

/// The longest topic Nervix consumes, in bytes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the Ingestors manual's Pulsar topic rule admits 1 to 1,024 UTF-8 bytes for \
                  ingestion and emission alike"
    )
)]
const PULSAR_TOPIC_MAX: usize = 1024;
/// The longest subscription Nervix consumes through, in bytes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the Ingestors manual publishes 1 to 255 bytes as the Pulsar subscription rule \
                  CREATE and ALTER apply"
    )
)]
const PULSAR_SUBSCRIPTION_MAX: usize = 255;
/// The domains a qualified topic may name, which Pulsar defines.
const PULSAR_TOPIC_DOMAINS: [&str; 2] = ["persistent", "non-persistent"];
/// The levels a qualified topic names after its domain: its tenant, its namespace and itself.
const PULSAR_QUALIFIED_TOPIC_LEVELS: [&str; 3] = ["tenant", "namespace", "topic"];

external_names! {
    /// A Pulsar topic: a local name, which the connector places in its client's namespace, or a
    /// qualified `persistent://tenant/namespace/topic` or `non-persistent://tenant/namespace/topic`;
    /// at most 1,024 bytes without whitespace or control characters, and with no empty level.
    pub struct PulsarTopicName => pulsar_topic_rule, label "pulsar_topic", example "orders";
    /// A Pulsar subscription: 1 to 255 bytes without control characters.
    pub struct PulsarSubscriptionName => pulsar_subscription_rule, label "pulsar_subscription",
        example "readers";
}

fn pulsar_topic_rule(text: &str) -> Result<(), ExternalNameError> {
    require_length(text, PULSAR_TOPIC_MAX)?;
    if let Some(ch) = text
        .chars()
        .find(|ch| ch.is_whitespace() || ch.is_control())
    {
        return Err(ExternalNameError::InvalidChar { ch });
    }
    let Some((domain, path)) = text.split_once("://") else {
        // The connector places a local name in its client's namespace, so a local name is one
        // level.
        if text.contains('/') {
            return Err(ExternalNameError::LevelsWithoutDomain {
                separator: '/',
                known: &PULSAR_TOPIC_DOMAINS,
            });
        }
        return Ok(());
    };
    // The scan reads the two domains Pulsar defines, a fixed array.
    if !PULSAR_TOPIC_DOMAINS.contains(&domain) {
        return Err(ExternalNameError::UnknownDomain {
            domain: domain.to_string(),
            known: &PULSAR_TOPIC_DOMAINS,
        });
    }
    if path.split('/').any(str::is_empty) {
        return Err(ExternalNameError::EmptyLevel { separator: '/' });
    }
    let levels = path.split('/').count();
    if levels != PULSAR_QUALIFIED_TOPIC_LEVELS.len() {
        return Err(ExternalNameError::QualifiedLevels {
            levels,
            expected: &PULSAR_QUALIFIED_TOPIC_LEVELS,
        });
    }
    Ok(())
}

fn pulsar_subscription_rule(text: &str) -> Result<(), ExternalNameError> {
    require_length(text, PULSAR_SUBSCRIPTION_MAX)?;
    refuse_control_characters(text)
}

/// One topic a Pulsar client consumes through a subscription.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct PulsarTopicIngestor {
    pub client: ClientName,
    pub topic: PulsarTopicName,
    pub subscription: PulsarSubscription,
    pub instances: crate::IngestorInstances,
    pub mode: PulsarIngestMode,
    /// The `RATE LIMIT` clauses the body writes after its delivery mode, in order.
    pub rate_limits: crate::RateLimits,
    pub quiesce: IngestQuiesceMode,
}

/// The durable subscription a Pulsar ingestor reads through, who owns it on the broker, and the type
/// its consumers read it as.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct PulsarSubscription {
    pub name: PulsarSubscriptionName,
    pub ownership: PulsarSubscriptionOwnership,
    pub kind: PulsarSubscriptionType,
}

/// How a Pulsar subscription shares what its topic holds among the consumers that join it, which
/// its statement declares after the subscription's owner.
///
/// The type decides ordering, parallelism and failover, so a statement states it rather than Nervix
/// choosing one. The broker holds one type per subscription while any consumer is connected, and
/// takes a new one from the first consumer to join an empty subscription.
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
    strum::EnumIter,
    strum::Display,
    strum::IntoStaticStr,
)]
#[strum(serialize_all = "SCREAMING_SNAKE_CASE")]
pub enum PulsarSubscriptionType {
    /// `SHARED`: every consumer takes messages, with no order across them.
    Shared,
    /// `KEY_SHARED`: every consumer takes messages, and one consumer takes all of a key's.
    KeyShared,
    /// `FAILOVER`: one consumer takes messages while the others stand by to replace it.
    Failover,
    /// `EXCLUSIVE`: the broker admits one consumer and refuses any other.
    Exclusive,
}

impl PulsarSubscriptionType {
    /// The word a statement writes for this type after `TYPE`, which names the choice the
    /// `PULSAR TOPIC` declaration offers for it.
    pub const fn keyword(self) -> &'static str {
        match self {
            Self::Shared => "SHARED",
            Self::KeyShared => "KEY_SHARED",
            Self::Failover => "FAILOVER",
            Self::Exclusive => "EXCLUSIVE",
        }
    }
}

/// Who owns a Pulsar ingestor's subscription, which its statement declares after the
/// subscription's name.
///
/// The broker cannot say later who created a subscription, so the statement states it rather than
/// Nervix inferring it when the subscription is first opened.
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
pub enum PulsarSubscriptionOwnership {
    /// `OWNED BY INGESTOR START AT EARLIEST|LATEST`: joining creates an absent subscription at
    /// the declared position, and dropping the ingestor or its domain removes it.
    Ingestor { start_at: IngestStartPosition },
    /// `PROVISIONED`: an operator provisioned the subscription. Every open verifies that it exists,
    /// and Nervix never creates or removes it.
    Provisioned,
}

impl PulsarSubscriptionOwnership {
    /// Every complete subscription choice the declaration and visual draft offer.
    pub const CHOICES: [Self; 3] = [
        Self::Ingestor {
            start_at: IngestStartPosition::Earliest,
        },
        Self::Ingestor {
            start_at: IngestStartPosition::Latest,
        },
        Self::Provisioned,
    ];

    pub const fn is_owned(self) -> bool {
        matches!(self, Self::Ingestor { .. })
    }

    /// The words a statement writes after the subscription's name to declare this ownership.
    pub const fn keywords(self) -> &'static str {
        match self {
            Self::Ingestor {
                start_at: IngestStartPosition::Earliest,
            } => "OWNED BY INGESTOR START AT EARLIEST",
            Self::Ingestor {
                start_at: IngestStartPosition::Latest,
            } => "OWNED BY INGESTOR START AT LATEST",
            Self::Provisioned => "PROVISIONED",
        }
    }
}

impl PulsarSubscription {
    fn set_start_at(
        &mut self,
        position: IngestStartPosition,
    ) -> error_stack::Result<(), crate::AlterIngestorError> {
        match &mut self.ownership {
            PulsarSubscriptionOwnership::Ingestor { start_at } => *start_at = position,
            PulsarSubscriptionOwnership::Provisioned => {
                return Err(Report::new(
                    crate::AlterIngestorError::ProvisionedPulsarStartPosition {
                        subscription: self.name.clone(),
                    },
                ));
            }
        }
        Ok(())
    }
}

/// One change an `ALTER PULSAR TOPIC INGESTOR` writes to the body of the ingestor it changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum PulsarTopicIngestorChange {
    /// `SET TOPIC '<topic>'`.
    Topic(PulsarTopicName),
    /// `SET SUBSCRIPTION '<name>' OWNED BY INGESTOR START AT … | PROVISIONED`: the subscription and
    /// who owns it, the type it reads as kept.
    Subscription {
        name: PulsarSubscriptionName,
        ownership: PulsarSubscriptionOwnership,
    },
    /// `SET START AT EARLIEST|LATEST`: where an owned subscription starts, its name kept.
    StartAt(IngestStartPosition),
    /// `SET TYPE SHARED|KEY_SHARED|FAILOVER|EXCLUSIVE`: the type the next join reads the
    /// subscription as, its cursor and backlog kept.
    Type(PulsarSubscriptionType),
    /// `SET MODE <mode>`.
    Mode(PulsarIngestMode),
}

impl crate::IngestorEntityChange for PulsarTopicIngestorChange {
    type Entity = PulsarTopicIngestor;

    fn apply_to(
        &self,
        entity: &mut PulsarTopicIngestor,
    ) -> error_stack::Result<(), crate::AlterIngestorError> {
        match self {
            Self::Topic(topic) => entity.topic = topic.clone(),
            Self::Subscription { name, ownership } => {
                entity.subscription.name = name.clone();
                entity.subscription.ownership = *ownership;
            }
            Self::StartAt(position) => entity.subscription.set_start_at(*position)?,
            Self::Type(kind) => entity.subscription.kind = *kind,
            Self::Mode(mode) => entity.mode = mode.clone(),
        }
        Ok(())
    }

    fn to_canonical_plexus(&self) -> error_stack::Result<String, crate::CanonicalPlexusError> {
        let text = match self {
            Self::Topic(topic) => format!("SET TOPIC {}", crate::string_literal(topic.as_str())),
            Self::Subscription { name, ownership } => {
                format!("SET SUBSCRIPTION {}", ownership.subscription_clause(name))
            }
            Self::StartAt(position) => format!("SET START AT {position}"),
            Self::Type(kind) => format!("SET TYPE {kind}"),
            Self::Mode(mode) => {
                format!("SET MODE {}", mode.acknowledgement().to_canonical_plexus())
            }
        };
        Ok(text)
    }
}

/// How a Pulsar ingestor acknowledges what its subscription delivers.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum PulsarIngestMode {
    /// `ACK PARALLEL`: up to `max` messages wait on their acknowledgements together.
    AckParallel {
        max: NonZeroU64,
        batch_timeout: String,
        timeout: String,
        retry_policy: RetryPolicy,
    },
    /// `ACK SEQUENTIAL`: one message at a time waits on its acknowledgement.
    AckSequential {
        timeout: String,
        retry_policy: RetryPolicy,
    },
    /// `NO ACK`: each message is acknowledged without waiting for the broker's answer.
    NoAck,
}

impl PulsarIngestMode {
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

/// The extra room the pinned codec leaves for the frame's command and metadata.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the pinned Pulsar codec adds 10 KiB for commands and metadata"
    )
)]
const PULSAR_FRAME_HEADROOM_BYTES: u64 = 10 * 1024;

/// The frame a Pulsar connection is reading, which every connection of a client bounds the same way:
/// its consumers' messages, its producers' receipts and its lookups' answers.
const PULSAR_CONNECTION_RECEIVE_BUFFER: DeclaredBuffer = DeclaredBuffer {
    name: BufferName::new("receive_frame"),
    owner: crate::BufferOwner::Connection,
    counting: BufferCounting::Unknown,
    holds: "the frame the broker is sending, held whole once its length is read: a message of up \
            to max_message_size and 10 KiB of room for the frame's command and metadata",
    bound: BufferBound::Bounded {
        capacity: BufferCapacity::ClientLimit {
            key: &nervix_connector_pulsar_declarations::MAX_MESSAGE_SIZE,
            unit: crate::BufferLimitUnit::Bytes,
            driver_default: None,
            scope: crate::BufferLimitScope::PerFrame,
            overhead: PULSAR_FRAME_HEADROOM_BYTES,
        },
        overflow: BufferOverflow::StopClient,
    },
};

/// What the connector of a PULSAR TOPIC ingestor holds and how long it waits.
const PULSAR_INGESTOR_BOUNDS: DeclaredBounds = DeclaredBounds {
    // The pulsar driver at the pinned revision: its codec holds a frame whole once it read the
    // frame's length, and refuses a length above the client's max_message_size and the 10 KiB of
    // room the Java client also gives a frame's command and metadata, whatever the broker
    // announced; the flow-permit window (`batch_size`) lets the broker send that many messages
    // into unbounded channels ahead of the receiver queue, and the receiver queue
    // (`receiver_queue_size`) holds what the host has not read.
    buffers: &[
        PULSAR_CONNECTION_RECEIVE_BUFFER,
        DeclaredBuffer {
            name: BufferName::new("flow_permit_window"),
            owner: crate::BufferOwner::TopicPartitionConsumer,
            counting: BufferCounting::Unknown,
            holds: "messages the broker sends each partition consumer under its flow-permit \
                    window, in the driver's channels before the receiver queue; the driver asks \
                    for more once fewer than half its permits remain, stops sending flow permits \
                    while paused for a rate limit (leaving at most permits already granted before \
                    the pause in flight), and one batch entry can exceed the window",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::driver(
                    "a flow-permit window of 1000 permits",
                    1000,
                    crate::BufferLimitUnit::FlowPermits,
                    crate::BufferLimitScope::PerOwner,
                ),
                overflow: BufferOverflow::Backpressure,
            },
        },
        DeclaredBuffer {
            name: BufferName::new("receive_queue"),
            owner: crate::BufferOwner::TopicPartitionConsumer,
            counting: BufferCounting::Unknown,
            holds: "messages each partition consumer receives ahead of the host",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::driver(
                    "a receiver queue of 1000 messages",
                    1000,
                    crate::BufferLimitUnit::Messages,
                    crate::BufferLimitScope::PerOwner,
                ),
                overflow: BufferOverflow::Backpressure,
            },
        },
    ],
    waits: &[
        DeclaredWait {
            wait: "name resolution",
            bound: WaitBound::Unbounded,
        },
        DeclaredWait {
            wait: "connection: TCP, TLS and CONNECT",
            bound: WaitBound::Driver("10 s per address, one attempt"),
        },
        DeclaredWait {
            wait: "topic lookup and subscribe",
            bound: WaitBound::Driver("30 s, one attempt"),
        },
        DeclaredWait {
            wait: "partition topology observation, including resolution and connection",
            bound: WaitBound::Driver("one operation timeout per connection or metadata lookup"),
        },
        DeclaredWait {
            wait: "the read of an instance dealt no partition topic",
            bound: WaitBound::HostCancellation,
        },
        DeclaredWait {
            wait: "an acknowledgement under ACK",
            bound: WaitBound::Driver("30 s operation timeout"),
        },
        DeclaredWait {
            wait: "close",
            bound: WaitBound::Unbounded,
        },
    ],
    driver_limits: &[PULSAR_ANNOUNCED_LIMIT],
};

/// What a broker's announcement does to a client whose own maximum message size is smaller.
const PULSAR_ANNOUNCED_LIMIT: &str =
    "A broker that announces a larger maximum message size than the client's max_message_size, 5 \
     MiB when it announces none, is refused whenever a connection opens, and the instance using \
     the client stops with a client error naming both sizes.";

/// How many messages a PULSAR TOPIC emitter's client queues for its connection, which also bounds
/// the receipts the emitter holds under NO ACK: one bound sizes both.
#[cfg_attr(
    nervix_lint,
    expect(
        nervix::hidden_tunable,
        reason = "how many messages must wait for a Pulsar connection depends on the broker's \
                  round trip and the publish rate; the bound stays fixed until its repair task \
                  declares it on the PULSAR TOPIC emitter's Plexus surface \
                  https://app.clickup.com/t/86bd5vvd7"
    )
)]
pub const PULSAR_OUTBOUND_CAPACITY: u64 = 100;

/// What the connector of a PULSAR TOPIC emitter holds and how long it waits.
const PULSAR_EMITTER_BOUNDS: DeclaredBounds = DeclaredBounds {
    buffers: &[
        PULSAR_CONNECTION_RECEIVE_BUFFER,
        DeclaredBuffer {
            name: BufferName::new("receipts"),
            owner: crate::BufferOwner::Instance,
            counting: BufferCounting::NoData,
            holds: "receipts held under NO ACK",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Items {
                    count: PULSAR_OUTBOUND_CAPACITY,
                    unit: crate::BufferLimitUnit::Receipts,
                    detail: "receipts",
                },
                overflow: BufferOverflow::Backpressure,
            },
        },
        DeclaredBuffer {
            name: BufferName::new("send_queue"),
            owner: crate::BufferOwner::Connection,
            counting: BufferCounting::Unknown,
            holds: "messages the driver queues for its broker connection, shared by the producers \
                    on that connection",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Items {
                    count: PULSAR_OUTBOUND_CAPACITY,
                    unit: crate::BufferLimitUnit::Messages,
                    detail: "messages per broker connection",
                },
                overflow: BufferOverflow::FailPublish,
            },
        },
        DeclaredBuffer {
            name: BufferName::new("unconfirmed_records"),
            owner: crate::BufferOwner::Instance,
            counting: BufferCounting::NoData,
            holds: "records awaiting confirmation under ACK",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Acknowledgements {
                    description: "ACK PARALLEL MAX",
                    unit: crate::BufferLimitUnit::Records,
                    scope: crate::BufferLimitScope::PerOwner,
                    additional: 0,
                },
                overflow: BufferOverflow::Backpressure,
            },
        },
    ],
    waits: &[
        DeclaredWait {
            wait: "name resolution",
            bound: WaitBound::Unbounded,
        },
        DeclaredWait {
            wait: "connection",
            bound: WaitBound::Driver("10 s per address"),
        },
        DeclaredWait {
            wait: "topic lookup, producer creation and receipts",
            bound: WaitBound::Driver(
                "the operation timeout: ACK TIMEOUT under ACK, 30 s under NO ACK",
            ),
        },
    ],
    driver_limits: &[
        "Messages above the broker's announced maximum are rejected.",
        PULSAR_ANNOUNCED_LIMIT,
    ],
};

/// The external partition coordinate, filled from the connector's native position.
const PARTITION_METADATA: IngestorMetadataField =
    IngestorMetadataField::new("partition", IngestorMetadataType::I32);

const PULSAR_TOPIC_METADATA: IngestorMetadataDeclaration = IngestorMetadataDeclaration::new(&[
    IngestorMetadataField::new("topic", IngestorMetadataType::String),
    IngestorMetadataField::new("message_id", IngestorMetadataType::String),
    IngestorMetadataField::new("publish_time", IngestorMetadataType::Datetime),
    IngestorMetadataField::new("event_time", IngestorMetadataType::Datetime),
    IngestorMetadataField::new("key", IngestorMetadataType::String),
    IngestorMetadataField::new("ordering_key", IngestorMetadataType::Bytes),
    IngestorMetadataField::new("producer_name", IngestorMetadataType::String),
    IngestorMetadataField::new("sequence_id", IngestorMetadataType::I64),
    IngestorMetadataField::new("redelivery_count", IngestorMetadataType::I64),
    PARTITION_METADATA,
]);

/// The keywords that open a `PULSAR TOPIC` ingestor's subscription type.
const TYPE_OPTION: &str = "TYPE";

/// The subscription types more than one consumer reads at a time, which a fixed count above one
/// needs: each of its instances joins the whole topic's subscription as one more consumer, while
/// `FAILOVER` keeps every consumer but one standing by and `EXCLUSIVE` refuses every consumer but
/// one.
const SEVERAL_CONSUMER_TYPES: &[ChoiceRequirement] = &[ChoiceRequirement {
    option: TYPE_OPTION,
    choices: &[
        PulsarSubscriptionType::Shared.keyword(),
        PulsarSubscriptionType::KeyShared.keyword(),
    ],
}];

impl PulsarTopicIngestor {
    /// The choice a statement whose subscription is `subscription` makes for the declared option
    /// opened by `option`: the option a requirement of this entity names.
    pub fn subscription_choice(
        subscription: &PulsarSubscription,
        option: &str,
    ) -> Option<&'static str> {
        match option {
            TYPE_OPTION => Some(subscription.kind.keyword()),
            _ => None,
        }
    }
}

impl IngestorDeclaration for PulsarTopicIngestor {
    const CAPABILITIES: IngestorEntityCapabilities = IngestorEntityCapabilities {
        external_partitions: crate::IngestorExternalPartitions::Enumerated(PARTITION_METADATA),
        events: crate::DeclaredEvents::NONE,
        // Every subscription type deals the partition topics among the instances, so each partition
        // topic keeps one consumer and a statement writes the transport-partition form beside any
        // type. Each instance of a fixed count joins the whole topic's subscription instead.
        instancing: crate::IngestorInstancingCapability::PerTransportPartition {
            requires: &[],
            competing_requires: SEVERAL_CONSUMER_TYPES,
        },
        // A Pulsar message carries its properties as a list, in the order the producer wrote them.
        headers: Some(HeaderModel::exact(HeaderLayout::OrderedRepeats)),
        metadata: PULSAR_TOPIC_METADATA,
        payload: crate::IngestorPayloadDeclaration::BYTES,
        host: IngestorHostPolicy {
            execution: IngestorExecution::ScheduledNode,
            drive: IngestorDrive::Reads {
                flush: IntakeFlush::WithIngestGroup,
            },
            // The driver resolves the brokers it connects to.
            resolver: NodeResolverUse::Unused,
        },
        reference: IngestorReferenceKind::Client(ConnectorKind::Pulsar),
        position_class: PositionClass::Replayable,
        // In an `ACK` mode; `MODE NO ACK` acknowledges without waiting for the broker.
        acknowledgement_confirmation: AcknowledgementConfirmation::Answered,
        delivery: &[
            DeclaredDelivery::NO_ACK,
            DeclaredDelivery::ACK_SEQUENTIAL,
            DeclaredDelivery::ACK_PARALLEL,
        ],
        quiesce: &[DeclaredQuiesce::SUSPEND],
        // The consumer pauses flow permits while waiting and asks the broker to redeliver the
        // returned unacknowledged messages, advancing the consumer epoch on FAILOVER and EXCLUSIVE
        // subscriptions so accepted messages acknowledged before the request are not repeated.
        rate_limit: crate::RateLimitDeclaration::PauseAndSkip {
            returns: crate::RateLimitReturn::Return {
                guarantee: "the consumer pauses flow permits so the broker sends no more messages \
                            while waiting, asks the broker to redeliver the returned \
                            unacknowledged message ids in one request per topic, and on FAILOVER \
                            or EXCLUSIVE subscriptions advances the consumer epoch and discards \
                            stale prefetched deliveries so accepted messages acknowledged before \
                            the request are not repeated",
            },
        },
        locator: Some(LocatorDeclaration {
            keywords: "TOPIC",
            name: LocatorName::External(PulsarTopicName::DECLARATION),
        }),
        options: &[
            OptionDeclaration {
                keywords: "SUBSCRIPTION",
                presence: OptionPresence::Required,
                // The subscription's name comes first and its ownership follows it, as each
                // example writes the option in full.
                form: OptionForm::Choice(&[
                    OptionChoice {
                        name: PulsarSubscriptionOwnership::CHOICES[0].keywords(),
                        value: Some(OptionValue::Name(PulsarSubscriptionName::DECLARATION)),
                        example: "SUBSCRIPTION 'readers' OWNED BY INGESTOR START AT EARLIEST",
                    },
                    OptionChoice {
                        name: PulsarSubscriptionOwnership::CHOICES[1].keywords(),
                        value: Some(OptionValue::Name(PulsarSubscriptionName::DECLARATION)),
                        example: "SUBSCRIPTION 'readers' OWNED BY INGESTOR START AT LATEST",
                    },
                    OptionChoice {
                        name: PulsarSubscriptionOwnership::Provisioned.keywords(),
                        value: Some(OptionValue::Name(PulsarSubscriptionName::DECLARATION)),
                        example: "SUBSCRIPTION 'readers' PROVISIONED",
                    },
                ]),
            },
            OptionDeclaration {
                keywords: TYPE_OPTION,
                presence: OptionPresence::Required,
                form: OptionForm::Choice(&[
                    OptionChoice {
                        name: PulsarSubscriptionType::Shared.keyword(),
                        value: None,
                        example: "TYPE SHARED",
                    },
                    OptionChoice {
                        name: PulsarSubscriptionType::KeyShared.keyword(),
                        value: None,
                        example: "TYPE KEY_SHARED",
                    },
                    OptionChoice {
                        name: PulsarSubscriptionType::Failover.keyword(),
                        value: None,
                        example: "TYPE FAILOVER",
                    },
                    OptionChoice {
                        name: PulsarSubscriptionType::Exclusive.keyword(),
                        value: None,
                        example: "TYPE EXCLUSIVE",
                    },
                ]),
            },
            OptionDeclaration::TRANSPORT_PARTITION_INSTANCES,
        ],
        bounds: PULSAR_INGESTOR_BOUNDS,
    };

    const EXTERNAL_OUTCOMES: &'static [crate::ExternalOutcomeDeclaration] =
        outcomes::TOPIC_INGESTOR_OUTCOMES;
}

impl IngestorEntityBody for PulsarTopicIngestor {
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

    /// The subscription's type, which writing a fixed count above one requires.
    fn chosen(&self, option: &str) -> Option<&'static str> {
        match option {
            "INSTANCES" => Some(self.instances.choice()),
            _ => Self::subscription_choice(&self.subscription, option),
        }
    }
}

connector_ingestors! {
    connector Pulsar = "PULSAR";
    /// What a Pulsar ingestor reads.
    pub enum PulsarIngestor;
    /// The alterations of the ingestors that read a Pulsar entity.
    pub enum PulsarTopicIngestorAlteration;
    /// The entities a Pulsar ingestor reads.
    pub enum PulsarIngestorEntity {
        Topic(PulsarTopicIngestor => PulsarTopicIngestorChange) = "TOPIC", "Pulsar";
    }
}

/// One topic a Pulsar client produces to.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct PulsarTopicEmitter {
    pub mode: PulsarTopicPublishingMode,
    pub client: ClientName,
    pub topic: PulsarTopicName,
}

impl EmitterDeclaration for PulsarTopicEmitter {
    const CAPABILITIES: EmitterEntityCapabilities = EmitterEntityCapabilities {
        events: crate::DeclaredEvents::NONE,
        instancing: crate::EmitterInstancingCapability::Instances,
        // The producer keeps a message's properties in a map: one value per name, the last written.
        headers: Some(HeaderModel::exact(HeaderLayout::LastWins)),
        reference: EmitterReferenceKind::Client(ConnectorKind::Pulsar),
        body: EmitterBodyForm::Codec,
        payload: super::EmitterPayloadFormat::Codec,
        batch: EmitterBatchLegality::Optional { maximum: None },
        requires_batch_transformation: false,
        publishing_modes: PulsarTopicPublishingMode::KINDS,
        lost_in_flight: crate::LostInFlightDeclaration::Refused,
        locator: Some(LocatorDeclaration {
            keywords: "TOPIC",
            name: LocatorName::External(PulsarTopicName::DECLARATION),
        }),
        options: &[],
        // A Pulsar message carries its event time and the time it is due beside its key,
        // properties and payload. Its topic decides how it is stored, and it has no routing or
        // retention flag, no reply target and no per-message identity a producer chooses. Its
        // properties carry what a PROPERTIES block would, and its ordering key is a key.
        envelope: &[
            EnvelopeClauseKind::Key,
            EnvelopeClauseKind::PartitionFromBranch,
            EnvelopeClauseKind::Timestamp,
            EnvelopeClauseKind::DeliverAfter,
        ],
        external_code: Some(PULSAR_TOPIC_EMITTER_CODES),
        bounds: PULSAR_EMITTER_BOUNDS,
    };
}

impl EmitterEntityBody for PulsarTopicEmitter {
    fn reference(&self) -> EmitterReference<'_> {
        EmitterReference::Client(EmitterClientReference {
            client: &self.client,
            connector: ConnectorKind::Pulsar,
        })
    }

    fn client_mut(&mut self) -> Option<&mut ClientName> {
        Some(&mut self.client)
    }
}

/// One change an `ALTER PULSAR TOPIC EMITTER` writes to the body of the emitter it changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum PulsarTopicEmitterChange {
    /// `SET TOPIC '<name>'`.
    Topic(PulsarTopicName),
    /// `SET MODE <mode>`.
    Mode(PulsarTopicPublishingMode),
}

impl crate::EmitterEntityChange for PulsarTopicEmitterChange {
    type Entity = PulsarTopicEmitter;

    fn apply_to(
        &self,
        entity: &mut PulsarTopicEmitter,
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
    connector Pulsar = "PULSAR";
    /// What a Pulsar emitter writes.
    pub enum PulsarEmitter;
    /// A publishing-policy change for one of this connector's emitter entities.
    pub enum PulsarTopicEmitterMode;
    /// One change to the body of one of this connector's emitter entities.
    pub enum PulsarEmitterChange;
    /// The entities a Pulsar emitter writes.
    pub enum PulsarEmitterEntity {
        Topic(PulsarTopicEmitter, PulsarTopicPublishingMode, PulsarTopicEmitterChange) = "TOPIC";
    }
}

super::publishing::emitter_modes! {
    pub enum PulsarTopicPublishingMode {
        NoAck { retry_policy: crate::EmitterRetryPolicy } => NoAck,
        Ack { window: crate::AckWindow, ack_timeout: String, retry_policy: crate::EmitterRetryPolicy } => BrokerAck,
    }
}

#[cfg(test)]
#[path = "pulsar_tests.rs"]
mod tests;
