//! The Redis connector's vocabulary.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The Redis client Model with its connection pool, the Pub/Sub ingestor and emitter
//!   Models with their delivery mode, the channel or channel pattern an ingestor subscribes to and the
//!   channel an emitter publishes to with the rules they follow, the metadata a delivered message
//!   carries, and what each entity declares.
//!   Client declarations also own public configuration keys, types and confidentiality.
//! - **Depends on.** The shared ingestor and emitter declarations and the names a body references.
//! - **Must not know.** The Redis driver, how a connection is opened, or how a channel is
//!   subscribed or published to.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::{fmt, time::Duration};

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use super::{
    bounds::{
        BufferBound, BufferCapacity, BufferOverflow, DEFAULT_CONNECT_TIMEOUT, DeadlineKey,
        DeclaredBounds, DeclaredBuffer, DeclaredWait, OmittedDeadline, WaitBound,
    },
    configured_client::configured_client,
    entity_union::{connector_emitters, connector_ingestors},
    external_name::{ExternalNameError, external_names, require_length},
};
use crate::{
    AcknowledgementConfirmation, ClientDeadline, ClientName, ConnectorKind, ConnectorOutcome,
    DeclaredDelivery, DeclaredQuiesce, EmitterBatchLegality, EmitterBodyForm,
    EmitterClientReference, EmitterDeclaration, EmitterEntityBody, EmitterEntityCapabilities,
    EmitterReference, EmitterReferenceKind, ExternalCodeDeclaration, ExternalOutcomeDeclaration,
    ExternalResponseCode, IngestAcknowledgement, IngestQuiesceMode, IngestorDeclaration,
    IngestorDrive, IngestorEntityBody, IngestorEntityCapabilities, IngestorExecution,
    IngestorHostPolicy, IngestorMetadataDeclaration, IngestorMetadataField, IngestorMetadataType,
    IngestorReference, IngestorReferenceKind, IntakeFlush, LocatorDeclaration, LocatorName,
    NodeResolverUse, PositionClass,
};

configured_client!(Redis: pooled, config CLIENT_CONFIG, CreateClientRedis => RedisConfigEntry);

/// The current keys this connector reads, shared by validation, completion and inspection.
const CLIENT_CONFIG: crate::ClientConfigSchema = {
    use crate::{
        ClientConfigBlock, ClientConfigEntity, ClientConfigKey as K, ClientConfigReaders,
        ClientConfigSchema, ClientConfigValue as V, EmitterEntityKind,
    };
    ClientConfigSchema::new(
        &[
            K::required("addr", V::DriverAddress),
            K::CONNECT_TIMEOUT,
            K::IDLE_TIMEOUT,
            K::optional("max_message_size", V::PositiveInteger),
            K::defaulted("pool_idle_timeout_ms", V::Milliseconds, "600000"),
            K::defaulted("pool_max_lifetime_ms", V::Milliseconds, "1800000"),
            K::TIMEOUT.in_block(
                ClientConfigBlock::Emitter,
                ClientConfigReaders::Only(&[ClientConfigEntity::Emitter(
                    EmitterEntityKind::Redis(RedisEmitterEntity::PubSub),
                )]),
            ),
            K::TLS_CA,
            K::TLS_CERT,
            K::TLS_KEY,
        ],
        &[],
        &[],
    )
};

/// The longest channel or channel pattern Nervix subscribes or publishes to, in bytes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the Ingestors manual publishes 1 to 1,024 bytes as the Redis channel and \
                  pattern rule, which the Emitters manual applies to a published channel"
    )
)]
const REDIS_CHANNEL_MAX: usize = 1024;

external_names! {
    /// A Redis Pub/Sub channel: 1 to 1,024 bytes. A Redis channel is binary-safe, so any text is a
    /// channel, and a `*` is the character itself. The same rule serves both directions; neither
    /// trims, lowercases or interprets the channel as a subscription pattern.
    pub struct RedisChannelName => redis_channel_rule, label "redis_channel", example "orders";
    /// A Redis Pub/Sub channel pattern: 1 to 1,024 bytes that Redis matches, byte by byte, against
    /// the channel each message is published to. `*` matches any run of bytes, `?` any one byte,
    /// `[...]` one byte of a set or range, `[^...]` one byte outside it, and `\` makes the next byte
    /// literal. Redis accepts any text as a pattern, so its rule is the channel's length bound, and
    /// Nervix sends it exactly as written.
    pub struct RedisChannelPattern => redis_channel_rule,
        label "redis_channel_pattern", example "orders.*";
}

fn redis_channel_rule(text: &str) -> Result<(), ExternalNameError> {
    require_length(text, REDIS_CHANNEL_MAX)
}

/// `CHANNEL '<channel>'`: the one channel of that exact name, which both directions locate.
const CHANNEL_LOCATOR: LocatorDeclaration = LocatorDeclaration {
    keywords: "CHANNEL",
    name: LocatorName::External(RedisChannelName::DECLARATION),
};

/// `PATTERN '<pattern>'`: every channel a pattern matches, which only a subscription locates.
const PATTERN_LOCATOR: LocatorDeclaration = LocatorDeclaration {
    keywords: "PATTERN",
    name: LocatorName::External(RedisChannelPattern::DECLARATION),
};

/// What a REDIS PUBSUB ingestor subscribes to.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum RedisSubscriptionTarget {
    /// The one channel of this exact name, through Redis's `SUBSCRIBE`.
    Channel(RedisChannelName),
    /// Every channel this pattern matches, through Redis's `PSUBSCRIBE`.
    Pattern(RedisChannelPattern),
}

impl RedisSubscriptionTarget {
    /// The declared locator a statement writes this subscription with.
    pub fn locator(&self) -> LocatorDeclaration {
        match self {
            Self::Channel(_) => CHANNEL_LOCATOR,
            Self::Pattern(_) => PATTERN_LOCATOR,
        }
    }

    /// The channel or the pattern, exactly as written.
    pub fn as_str(&self) -> &str {
        match self {
            Self::Channel(channel) => channel.as_str(),
            Self::Pattern(pattern) => pattern.as_str(),
        }
    }
}

/// A subscription reads as what Redis subscribes to: `channel 'orders'` or `pattern 'orders.*'`.
impl fmt::Display for RedisSubscriptionTarget {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Channel(channel) => write!(formatter, "channel '{channel}'"),
            Self::Pattern(pattern) => write!(formatter, "pattern '{pattern}'"),
        }
    }
}

/// One Pub/Sub subscription a Redis client holds: one channel, or every channel a pattern matches.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct RedisPubSubIngestor {
    pub client: ClientName,
    pub subscription: RedisSubscriptionTarget,
    pub mode: RedisPubSubIngestMode,
    pub rate_limits: crate::RateLimits,
    pub quiesce: IngestQuiesceMode,
}

/// The metadata of every message a subscription delivers, in the order its ingestor hands it over:
/// the channel the message was published to, and the pattern that matched it, which a channel
/// subscription leaves null.
const REDIS_PUBSUB_METADATA: IngestorMetadataDeclaration = IngestorMetadataDeclaration::new(&[
    IngestorMetadataField::new("channel", IngestorMetadataType::String),
    IngestorMetadataField::new("pattern", IngestorMetadataType::String),
]);

const NOAUTH: ExternalOutcomeDeclaration = ExternalOutcomeDeclaration {
    answer: ExternalResponseCode::Code("NOAUTH"),
    outcome: ConnectorOutcome::Misconfiguration,
};
const WRONGPASS: ExternalOutcomeDeclaration = ExternalOutcomeDeclaration {
    answer: ExternalResponseCode::Code("WRONGPASS"),
    outcome: ConnectorOutcome::Misconfiguration,
};
const NOPERM: ExternalOutcomeDeclaration = ExternalOutcomeDeclaration {
    answer: ExternalResponseCode::Code("NOPERM"),
    outcome: ConnectorOutcome::Misconfiguration,
};
const AUTH_WITH_NO_DEFAULT_PASSWORD: ExternalOutcomeDeclaration = ExternalOutcomeDeclaration {
    answer: ExternalResponseCode::Text(
        "called without any password configured for the default user",
    ),
    outcome: ConnectorOutcome::Misconfiguration,
};
const AUTH_WITH_NO_SERVER_PASSWORD: ExternalOutcomeDeclaration = ExternalOutcomeDeclaration {
    answer: ExternalResponseCode::Text("client sent auth, but no password is set"),
    outcome: ConnectorOutcome::Misconfiguration,
};

/// What the connector of a REDIS PUBSUB ingestor holds and how long it waits.
const REDIS_INGESTOR_BOUNDS: DeclaredBounds = DeclaredBounds {
    buffers: &[DeclaredBuffer {
        holds: "the message the reply decoder is reading, counted in bytes as Redis sends it with \
                its channel, pattern and framing, plus one 8 KiB read; nothing is read while the \
                host asks for no batch, and a longer message is discarded as it arrives",
        bound: BufferBound::Bounded {
            capacity: BufferCapacity::Setting("max_message_size"),
            overflow: BufferOverflow::DropAndCount,
        },
    }],
    waits: &[
        DeclaredWait {
            wait: "subscription: name resolution, address attempts, TLS, Redis setup and \
                   SUBSCRIBE or PSUBSCRIBE",
            bound: WaitBound::Key {
                key: DeadlineKey::ConnectTimeout,
                omitted: OmittedDeadline::Default(DEFAULT_CONNECT_TIMEOUT),
            },
        },
        DeclaredWait {
            wait: "idle subscription activity, including its PING probe",
            bound: WaitBound::Key {
                key: DeadlineKey::IdleTimeout,
                omitted: OmittedDeadline::Required,
            },
        },
    ],
    driver_limits: &[
        "Redis closes a subscription whose unsent messages pass the server's \
         client-output-buffer-limit for Pub/Sub clients, by default 32 MiB at once or 8 MiB held \
         for 60 seconds; the messages it held are lost.",
    ],
};

/// How long a command connection waits for Redis to answer one command, the checkout's `PING` or a
/// `PUBLISH`, where the client leaves `timeout_ms` out: the half second the Redis driver gives an
/// answer of its own accord.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the Emitters manual and the connector contract publish 500 ms as the Redis \
                  answer deadline where a client leaves timeout_ms out, and the key is how a \
                  client changes it"
    )
)]
pub const DEFAULT_REDIS_COMMAND_TIMEOUT: Duration = Duration::from_millis(500);

const _: () = assert!(
    !DEFAULT_REDIS_COMMAND_TIMEOUT.is_zero()
        && DEFAULT_REDIS_COMMAND_TIMEOUT.as_nanos() <= ClientDeadline::LONGEST.as_nanos(),
    "the default answer deadline is a deadline a client could write"
);

/// What the connector of a REDIS PUBSUB emitter holds and how long it waits.
const REDIS_EMITTER_BOUNDS: DeclaredBounds = DeclaredBounds {
    buffers: &[DeclaredBuffer {
        holds: "connections the command pool holds",
        bound: BufferBound::Bounded {
            capacity: BufferCapacity::Setting("POOL SIZE MAX"),
            overflow: BufferOverflow::Backpressure,
        },
    }],
    waits: &[
        DeclaredWait {
            wait: "room in the command pool",
            bound: WaitBound::Unbounded,
        },
        DeclaredWait {
            wait: "opening or testing a command connection after a pool place is granted: PING, \
                   name resolution, connection, TLS and Redis setup",
            bound: WaitBound::Key {
                key: DeadlineKey::ConnectTimeout,
                omitted: OmittedDeadline::Default(DEFAULT_CONNECT_TIMEOUT),
            },
        },
        DeclaredWait {
            wait: "the answer to the checkout's PING and to the PUBLISH",
            bound: WaitBound::Key {
                key: DeadlineKey::Timeout,
                omitted: OmittedDeadline::Default(DEFAULT_REDIS_COMMAND_TIMEOUT),
            },
        },
    ],
    driver_limits: &[
        "A payload above the server's proto-max-bulk-len is rejected, and Redis then closes the \
         connection that sent it.",
        "The pool tries again to open a connection that failed, after 400 ms and then twice as \
         long each time, at most half of connect_timeout_ms, and stops at the first failure after \
         connect_timeout_ms has passed since its first try. A publish whose checkout ends without \
         a connection fails, and RETRY POLICY decides the next attempt.",
    ],
};

impl IngestorDeclaration for RedisPubSubIngestor {
    const CAPABILITIES: IngestorEntityCapabilities = IngestorEntityCapabilities {
        external_partitions: crate::IngestorExternalPartitions::None,
        events: crate::DeclaredEvents::NONE,
        instancing: crate::IngestorInstancingCapability::Single,
        // Redis Pub/Sub carries the channel, the pattern that matched it and the payload, without
        // transport headers.
        headers: None,
        metadata: REDIS_PUBSUB_METADATA,
        payload: crate::IngestorPayloadDeclaration::BYTES,
        host: IngestorHostPolicy {
            execution: IngestorExecution::ScheduledNode,
            drive: IngestorDrive::Reads {
                flush: IntakeFlush::WithIngestGroup,
            },
            resolver: NodeResolverUse::Required,
        },
        reference: IngestorReferenceKind::Client(ConnectorKind::Redis),
        position_class: PositionClass::None,
        acknowledgement_confirmation: AcknowledgementConfirmation::None,
        delivery: &[DeclaredDelivery::NO_ACK],
        // Redis has no retained Pub/Sub backlog. Intake must keep reading and buffer or drop.
        quiesce: &[DeclaredQuiesce::BUFFER, DeclaredQuiesce::DROP],
        // Redis sends every Pub/Sub message the moment it is published and keeps none.
        rate_limit: crate::RateLimitDeclaration::SkipOnly {
            pause_refusal: crate::RateLimitPauseRefusal::ServerPushesWithoutKeeping,
        },
        locator: Some(CHANNEL_LOCATOR),
        options: &[],
        bounds: REDIS_INGESTOR_BOUNDS,
    };

    const ALTERNATIVE_LOCATORS: &'static [LocatorDeclaration] = &[PATTERN_LOCATOR];

    const EXTERNAL_OUTCOMES: &'static [ExternalOutcomeDeclaration] = &[
        NOAUTH,
        WRONGPASS,
        NOPERM,
        AUTH_WITH_NO_DEFAULT_PASSWORD,
        AUTH_WITH_NO_SERVER_PASSWORD,
    ];
}

impl IngestorEntityBody for RedisPubSubIngestor {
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
pub enum RedisPubSubIngestMode {
    NoAck,
}

impl RedisPubSubIngestMode {
    pub const fn acknowledgement(&self) -> IngestAcknowledgement<'_> {
        match self {
            Self::NoAck => IngestAcknowledgement::Unacknowledged,
        }
    }
}

/// One change an `ALTER REDIS PUBSUB INGESTOR` writes to the body of the ingestor it changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum RedisPubSubIngestorChange {
    /// `SET CHANNEL '<channel>'` or `SET PATTERN '<pattern>'`: the one subscription the body
    /// writes, whichever locator names it.
    Subscription(RedisSubscriptionTarget),
    /// `SET MODE <mode>`.
    Mode(RedisPubSubIngestMode),
}

impl crate::IngestorEntityChange for RedisPubSubIngestorChange {
    type Entity = RedisPubSubIngestor;

    fn apply_to(
        &self,
        entity: &mut RedisPubSubIngestor,
    ) -> error_stack::Result<(), crate::AlterIngestorError> {
        match self {
            Self::Subscription(subscription) => entity.subscription = subscription.clone(),
            Self::Mode(mode) => entity.mode = mode.clone(),
        }
        Ok(())
    }

    fn to_canonical_plexus(&self) -> error_stack::Result<String, crate::CanonicalPlexusError> {
        let text = match self {
            Self::Subscription(subscription) => format!(
                "SET {} {}",
                subscription.locator().keywords,
                crate::string_literal(subscription.as_str())
            ),
            Self::Mode(mode) => {
                format!("SET MODE {}", mode.acknowledgement().to_canonical_plexus())
            }
        };
        Ok(text)
    }
}

connector_ingestors! {
    connector Redis = "REDIS";
    /// What a Redis ingestor reads.
    pub enum RedisIngestor;
    /// The alterations of the ingestors that read a Redis entity.
    pub enum RedisIngestorAlteration;
    /// The entities a Redis ingestor reads.
    pub enum RedisIngestorEntity {
        PubSub(RedisPubSubIngestor => RedisPubSubIngestorChange) = "PUBSUB", "Redis Pub/Sub";
    }
}

/// One Pub/Sub channel a Redis client publishes to.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct RedisPubSubEmitter {
    pub mode: RedisPubSubPublishingMode,
    pub client: ClientName,
    pub channel: RedisChannelName,
}

/// Replies the Redis Pub/Sub emitter and its command pool classify.
pub const REDIS_PUBSUB_EXTERNAL_CODES: ExternalCodeDeclaration = ExternalCodeDeclaration {
    space: "Redis error prefix",
    form: "the upper-case word the server's error reply begins with",
    example: "ERR",
    outcomes: &[
        NOAUTH,
        WRONGPASS,
        NOPERM,
        AUTH_WITH_NO_DEFAULT_PASSWORD,
        AUTH_WITH_NO_SERVER_PASSWORD,
        ExternalOutcomeDeclaration {
            answer: ExternalResponseCode::Text("protocol error: invalid bulk length"),
            outcome: ConnectorOutcome::RecordRejection,
        },
        ExternalOutcomeDeclaration {
            answer: ExternalResponseCode::Text("string exceeds maximum allowed size"),
            outcome: ConnectorOutcome::RecordRejection,
        },
    ],
};

impl EmitterDeclaration for RedisPubSubEmitter {
    const CAPABILITIES: EmitterEntityCapabilities = EmitterEntityCapabilities {
        events: crate::DeclaredEvents::new(&[crate::ConnectorEvent::PublishedWithoutSubscribers]),
        instancing: crate::EmitterInstancingCapability::Instances,
        // PUBLISH accepts a channel and payload, without transport headers or an envelope.
        headers: None,
        reference: EmitterReferenceKind::Client(ConnectorKind::Redis),
        body: EmitterBodyForm::Codec,
        payload: super::EmitterPayloadFormat::Codec,
        // The server enforces proto-max-bulk-len; this transport learns no size ceiling.
        batch: EmitterBatchLegality::Optional { maximum: None },
        requires_batch_transformation: false,
        publishing_modes: RedisPubSubPublishingMode::KINDS,
        lost_in_flight: crate::LostInFlightDeclaration::Refused,
        locator: Some(CHANNEL_LOCATOR),
        options: &[],
        envelope: &[],
        properties: &[],
        external_code: Some(REDIS_PUBSUB_EXTERNAL_CODES),
        bounds: REDIS_EMITTER_BOUNDS,
    };
}

impl EmitterEntityBody for RedisPubSubEmitter {
    fn reference(&self) -> EmitterReference<'_> {
        EmitterReference::Client(EmitterClientReference {
            client: &self.client,
            connector: ConnectorKind::Redis,
        })
    }

    fn client_mut(&mut self) -> Option<&mut ClientName> {
        Some(&mut self.client)
    }
}

/// One change an `ALTER REDIS PUBSUB EMITTER` writes to the body of the emitter it changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum RedisPubSubEmitterChange {
    /// `SET CHANNEL '<name>'`.
    Channel(RedisChannelName),
    /// `SET MODE <mode>`.
    Mode(RedisPubSubPublishingMode),
}

impl crate::EmitterEntityChange for RedisPubSubEmitterChange {
    type Entity = RedisPubSubEmitter;

    fn apply_to(
        &self,
        entity: &mut RedisPubSubEmitter,
    ) -> error_stack::Result<(), crate::AlterEmitterError> {
        match self {
            Self::Channel(name) => entity.channel = name.clone(),
            Self::Mode(mode) => entity.mode = mode.clone(),
        }
        Ok(())
    }

    fn to_canonical_plexus(&self) -> error_stack::Result<String, crate::CanonicalPlexusError> {
        let text = match self {
            Self::Channel(name) => format!("SET CHANNEL {}", crate::string_literal(name.as_str())),
            Self::Mode(mode) => format!("SET MODE {}", mode.publishing().to_canonical_plexus()),
        };
        Ok(text)
    }
}

connector_emitters! {
    connector Redis = "REDIS";
    /// What a Redis emitter writes.
    pub enum RedisEmitter;
    /// A publishing-policy change for one of this connector's emitter entities.
    pub enum RedisPubSubEmitterMode;
    /// One change to the body of one of this connector's emitter entities.
    pub enum RedisEmitterChange;
    /// The entities a Redis emitter writes.
    pub enum RedisEmitterEntity {
        PubSub(RedisPubSubEmitter, RedisPubSubPublishingMode, RedisPubSubEmitterChange) = "PUBSUB";
    }
}

super::publishing::emitter_modes! {
    pub enum RedisPubSubPublishingMode {
        NoAck { retry_policy: crate::EmitterRetryPolicy } => NoAck,
    }
}

#[cfg(test)]
#[path = "redis_tests.rs"]
mod tests;
