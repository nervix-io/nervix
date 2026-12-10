//! The MQTT connector's vocabulary.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The MQTT client Model, the topic ingestor and emitter Models with their session,
//!   quality-of-service and delivery modes, the topic filter an ingestor subscribes to with the rules
//!   MQTT holds it to, and what each entity declares.
//!   Client declarations also own public configuration keys, types and confidentiality, and the
//!   typed values of a configuration that satisfies them.
//! - **Depends on.** The shared ingestor and emitter declarations, the shared client configuration
//!   schema and the names a body references.
//! - **Must not know.** The MQTT driver, or how a topic filter is
//!   subscribed or published to.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::num::NonZeroU64;

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use strum::AsRefStr;

use super::{
    bounds::{
        BufferBound, BufferCapacity, BufferOverflow, DeclaredBounds, DeclaredBuffer, DeclaredWait,
        WaitBound,
    },
    configured_client::configured_client,
    entity_union::{connector_emitters, connector_ingestors},
    external_name::{ExternalNameError, external_names, require_length},
};
use crate::{
    AcknowledgementConfirmation, ChoiceRequirement, ClientConfigKey, ClientConfigSchema,
    ClientConfigValue, ClientName, ConnectorKind, DeclaredDelivery, DeclaredQuiesce,
    EmitterBatchLegality, EmitterBodyForm, EmitterClientReference, EmitterDeclaration,
    EmitterEntityBody, EmitterEntityCapabilities, EmitterReference, EmitterReferenceKind,
    EnvelopeClauseKind, HeaderLayout, HeaderModel, IngestAcknowledgement, IngestQuiesceMode,
    IngestorDeclaration, IngestorDrive, IngestorEntityBody, IngestorEntityCapabilities,
    IngestorExecution, IngestorHostPolicy, IngestorMetadataDeclaration, IngestorMetadataField,
    IngestorMetadataType, IngestorReference, IngestorReferenceKind, IntakeFlush,
    LocatorDeclaration, LocatorName, NodeResolverUse, OptionChoice, OptionDeclaration, OptionForm,
    OptionPresence, PositionClass, PropertyDeclaration, PropertyType, RetryPolicy,
};

mod config;
#[cfg(test)]
mod config_tests;
mod outcomes;

pub use config::{
    MqttBroker, MqttClientConfig, MqttClientConfigError, MqttPassword, MqttTlsFiles,
    MqttTlsIdentity, MqttTransport,
};
pub use outcomes::{
    MQTT_EMITTER_REASON_CODES, MQTT_SHARED_SUBSCRIPTIONS_UNAVAILABLE, MqttConnectRefusal,
};

configured_client!(Mqtt: unpooled, config CLIENT_CONFIG, CreateClientMqtt => MqttConfigEntry);

/// The broker every connection dials. A connection reads only its scheme, host and port.
const ADDR: ClientConfigKey =
    ClientConfigKey::required("addr", ClientConfigValue::HostPortUrl(&["mqtt", "mqtts"]));
/// The identity template every connection renders: its `{{instance}}` placeholder renders the
/// index of the ingestor instance that connects, and an emitter connects as instance 0.
const CLIENT_ID: ClientConfigKey =
    ClientConfigKey::optional("client_id", ClientConfigValue::String);
/// The keep-alive every `CONNECT` asks for, in whole seconds written as milliseconds: 60 seconds
/// where omitted.
const KEEP_ALIVE: ClientConfigKey =
    ClientConfigKey::defaulted("keep_alive_ms", ClientConfigValue::Milliseconds, "60000");
/// The largest complete publish an ingestor admits, its topic, properties and framing included:
/// 10,240 bytes where omitted. Emitters receive no publish.
const MAX_PACKET_SIZE: ClientConfigKey = ClientConfigKey::defaulted(
    "max_packet_size",
    ClientConfigValue::PositiveInteger,
    "10240",
)
.in_block(
    crate::ClientConfigBlock::Ingestor,
    crate::ClientConfigReaders::Only(&[crate::ClientConfigEntity::Ingestor(
        crate::IngestorEntityKind::Mqtt(MqttIngestorEntity::Topic),
    )]),
);
/// The password every `CONNECT` carries, which public inspection redacts.
const PASSWORD: ClientConfigKey =
    ClientConfigKey::optional("password", ClientConfigValue::String).secret();
/// The username every `CONNECT` carries.
const USERNAME: ClientConfigKey = ClientConfigKey::optional("username", ClientConfigValue::String);

/// The current keys this connector reads, shared by validation, completion and inspection.
///
/// A connection reads only the scheme, host and port of `addr`, and reads the TLS files only for
/// `mqtts`, where its trust has no other root than `tls_ca_file`. Credentials, the keep-alive and
/// the admission bound are keys of their own.
const CLIENT_CONFIG: ClientConfigSchema = ClientConfigSchema::new(
    &[
        ADDR,
        CLIENT_ID,
        KEEP_ALIVE,
        MAX_PACKET_SIZE,
        PASSWORD,
        ClientConfigKey::TLS_CA.exactly_for_scheme(ADDR.name, "mqtts"),
        ClientConfigKey::TLS_CERT.only_for_scheme(ADDR.name, "mqtts"),
        ClientConfigKey::TLS_KEY.only_for_scheme(ADDR.name, "mqtts"),
        USERNAME,
    ],
    &[],
    &[],
);

/// The longest topic filter MQTT carries, in bytes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "MQTT carries a topic filter as a UTF-8 Encoded String, whose two-byte length \
                  prefix bounds it at 65,535 bytes"
    )
)]
const MQTT_TOPIC_FILTER_MAX: usize = 65_535;

/// The first level of an MQTT shared subscription. Every topic ingestor subscribes through the
/// shared subscription `$share/<domain>~<ingestor>/<filter>`, which Nervix forms around the filter.
pub const MQTT_SHARED_SUBSCRIPTION_LEVEL: &str = "$share";

external_names! {
    /// An MQTT topic filter: 1 to 65,535 bytes without the NUL character, whose levels are joined by
    /// `/` and may be empty. `+` stands for one level and `#` for every remaining level, each only as
    /// a whole level, and `#` only as the last one, as MQTT itself requires. Its first level is not
    /// `$share`: the ingestor subscribes through a shared subscription Nervix forms around the filter,
    /// within which a filter naming its own would match nothing. It is subscribed to exactly as
    /// written, letter case included.
    pub struct MqttTopicFilter => mqtt_topic_filter_rule, label "mqtt_topic_filter",
        example "devices/+/orders";
}

fn mqtt_topic_filter_rule(text: &str) -> Result<(), ExternalNameError> {
    require_length(text, MQTT_TOPIC_FILTER_MAX)?;
    if text.contains('\0') {
        return Err(ExternalNameError::InvalidChar { ch: '\0' });
    }
    let mut levels = text.split('/').peekable();
    if levels.peek() == Some(&MQTT_SHARED_SUBSCRIPTION_LEVEL) {
        return Err(ExternalNameError::ReservedFirstLevel {
            level: MQTT_SHARED_SUBSCRIPTION_LEVEL,
        });
    }
    while let Some(level) = levels.next() {
        if level.len() > 1
            && let Some(wildcard) = level.chars().find(|ch| matches!(ch, '+' | '#'))
        {
            return Err(ExternalNameError::WildcardInsideLevel { wildcard });
        }
        if level == "#" && levels.peek().is_some() {
            return Err(ExternalNameError::WildcardBeforeLastLevel { wildcard: '#' });
        }
    }
    Ok(())
}

/// The keywords of the option that chooses a subscriber's session.
const SESSION_OPTION: &str = "SESSION";
/// The keywords of the option that chooses the quality of service a subscriber receives at or a
/// publisher sends at.
const QOS_OPTION: &str = "QOS";

/// `QOS 0 | QOS 1 | QOS 2`, which every statement of either side writes.
const MQTT_QOS: OptionDeclaration = OptionDeclaration {
    keywords: QOS_OPTION,
    presence: OptionPresence::Required,
    form: OptionForm::Choice(&[
        OptionChoice {
            name: MqttQos::Qos0.spelling(),
            value: None,
            example: "QOS 0",
        },
        OptionChoice {
            name: MqttQos::Qos1.spelling(),
            value: None,
            example: "QOS 1",
        },
        OptionChoice {
            name: MqttQos::Qos2.spelling(),
            value: None,
            example: "QOS 2",
        },
    ]),
};

/// The session a broker keeps a subscriber's messages for while the subscriber is away: a
/// persistent one, at a quality of service whose messages the broker holds until they are
/// acknowledged, QoS 1 or QoS 2. Suspending a subscriber and acknowledging its messages both rely
/// on it.
const BROKER_KEPT_SESSION: &[ChoiceRequirement] = &[
    ChoiceRequirement {
        option: SESSION_OPTION,
        choices: &[MqttSession::Persistent.keyword()],
    },
    ChoiceRequirement {
        option: QOS_OPTION,
        choices: &[MqttQos::Qos1.spelling(), MqttQos::Qos2.spelling()],
    },
];

/// The publish no broker answers, QoS 0, which only `NO ACK` can complete.
const UNANSWERED_PUBLISH: &[ChoiceRequirement] = &[ChoiceRequirement {
    option: QOS_OPTION,
    choices: &[MqttQos::Qos0.spelling()],
}];

/// The publish a broker answers, QoS 1 with `PUBACK` and QoS 2 with `PUBCOMP`, whose answer `ACK`
/// waits for.
const ANSWERED_PUBLISH: &[ChoiceRequirement] = &[ChoiceRequirement {
    option: QOS_OPTION,
    choices: &[MqttQos::Qos1.spelling(), MqttQos::Qos2.spelling()],
}];

/// One topic filter an MQTT client subscribes to, kept exactly as written: MQTT topics are
/// case-sensitive and routinely hold `/`, `.`, `+` or `#`.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct MqttTopicIngestor {
    pub client: ClientName,
    pub topic: MqttTopicFilter,
    pub instances: crate::IngestorInstances,
    pub session: MqttSession,
    pub qos: MqttQos,
    pub mode: MqttIngestMode,
    /// The `RATE LIMIT` clauses the body writes after its delivery mode, in order.
    pub rate_limits: crate::RateLimits,
    pub quiesce: IngestQuiesceMode,
}

/// The node setting that sets the extra acknowledged publishes every `ACK`-mode `CONNECT`
/// advertises, the separate QoS 0 read-ahead quota beside them, and the whole read-ahead under
/// `NO ACK`, named as its definition in the MQTT connector names it.
const READ_AHEAD_HEADROOM: &str = "mqtt-read-ahead-headroom";

/// The largest Remaining Length an MQTT packet can declare. Its variable byte integer holds at most
/// four bytes of seven value bits each.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "MQTT encodes Remaining Length as a variable byte integer of at most four \
                  seven-bit groups, whose largest value is 268,435,455"
    )
)]
pub const MQTT_MAX_REMAINING_LENGTH: u64 = (1 << 28) - 1;

/// The most bytes MQTT's fixed header takes: the byte of packet type and flags, then the Remaining
/// Length in at most four bytes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "MQTT 5 writes a fixed header as one byte of packet type and flags followed by \
                  the Remaining Length's variable byte integer of at most four bytes"
    )
)]
const MQTT_FIXED_HEADER_MAX_BYTES: u64 = 5;

/// MQTT's largest packet: the largest fixed header and the largest Remaining Length after it.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the largest packet MQTT 5 can frame is its largest fixed header followed by its \
                  largest Remaining Length"
    )
)]
pub const MQTT_MAXIMUM_PACKET_BYTES: u64 = MQTT_MAX_REMAINING_LENGTH + MQTT_FIXED_HEADER_MAX_BYTES;

/// The largest value MQTT's Four Byte Integer, which carries the Maximum Packet Size, can hold.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "MQTT 5's Four Byte Integer is a 32-bit unsigned value, so 0xFFFF_FFFF is the \
                  largest it holds"
    )
)]
const MQTT_FOUR_BYTE_INTEGER_MAX: u64 = 0xFFFF_FFFF;

const _: () = assert!(
    MQTT_MAXIMUM_PACKET_BYTES <= MQTT_FOUR_BYTE_INTEGER_MAX,
    "MQTT carries the Maximum Packet Size as a Four Byte Integer, so every admission bound up to \
     its largest packet fits thirty-two bits"
);

/// One interval of the keep-alive a connection keeps to, which bounds a wait for a write.
const KEEP_ALIVE_INTERVAL: WaitBound = WaitBound::ClientKey {
    key: KEEP_ALIVE.name,
    rule: "one interval of it, or of the broker's Server Keep Alive; 60 s when omitted",
};

/// How long a connection that hears nothing from its broker lasts: it pings after one interval
/// without traffic and ends when the following interval passes without an answer.
const SILENT_CONNECTION: WaitBound = WaitBound::ClientKey {
    key: KEEP_ALIVE.name,
    rule: "two intervals of it, pinging after the first, or of the broker's Server Keep Alive; 60 \
           s when omitted",
};

/// What the connector of a MQTT TOPIC ingestor holds and how long it waits.
const MQTT_INGESTOR_BOUNDS: DeclaredBounds = DeclaredBounds {
    buffers: &[
        DeclaredBuffer {
            holds: "each raw MQTT frame, whose protocol bound every CONNECT advertises as its \
                    Maximum Packet Size; one packet is decoded before admission",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Bytes(MQTT_MAXIMUM_PACKET_BYTES),
                overflow: BufferOverflow::PeerDiscards,
            },
        },
        DeclaredBuffer {
            holds: "each admitted publish including its packet headers, copied out of raw framing",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Setting("max_packet_size, 10240 bytes when omitted"),
                overflow: BufferOverflow::DropAndCount,
            },
        },
        DeclaredBuffer {
            holds: "ACK-mode QoS 1/2 outcomes in the packet-ordered read-ahead queue",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Setting(
                    "the Receive Maximum every CONNECT advertises, ACK PARALLEL MAX or 1 under \
                     ACK SEQUENTIAL plus node setting mqtt-read-ahead-headroom up to 65,535",
                ),
                overflow: BufferOverflow::Backpressure,
            },
        },
        DeclaredBuffer {
            holds: "ACK-mode QoS 0 outcomes alongside the reserved acknowledged capacity in the \
                    same packet-ordered read-ahead queue",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::NodeSetting(READ_AHEAD_HEADROOM),
                overflow: BufferOverflow::DropAndCount,
            },
        },
        DeclaredBuffer {
            holds: "NO ACK outcomes in the packet-ordered read-ahead queue",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::NodeSetting(READ_AHEAD_HEADROOM),
                overflow: BufferOverflow::Backpressure,
            },
        },
        DeclaredBuffer {
            holds: "the next classified packet outcome held for room in read-ahead",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Items {
                    count: 1,
                    unit: "outcome",
                },
                overflow: BufferOverflow::Backpressure,
            },
        },
        DeclaredBuffer {
            holds: "a deferred or in-progress size rejection retained across reads",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Items {
                    count: 1,
                    unit: "discard",
                },
                overflow: BufferOverflow::Backpressure,
            },
        },
        DeclaredBuffer {
            holds: "SUBSCRIBE, PUBACK and PUBREC requests for the connection",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Setting("the Receive Maximum, or 1 under NO ACK"),
                overflow: BufferOverflow::Backpressure,
            },
        },
    ],
    waits: &[
        DeclaredWait {
            wait: "connection: name resolution, TCP, TLS and CONNECT",
            bound: WaitBound::Driver("5 s"),
        },
        DeclaredWait {
            wait: "SUBACK",
            bound: WaitBound::Unbounded,
        },
        DeclaredWait {
            wait: "retire a refused or downgraded subscription, or a session its preceding input \
                   left with another subscription, before subscribing",
            bound: WaitBound::Driver("5 s"),
        },
        DeclaredWait {
            wait: "ordinary and oversized-discard acknowledgements written to the connection",
            bound: KEEP_ALIVE_INTERVAL,
        },
        DeclaredWait {
            wait: "a silent connection",
            bound: SILENT_CONNECTION,
        },
    ],
    driver_limits: &[
        "A publish above the admission bound is acknowledged before it is counted as oversized; \
         its topic, payload and properties never enter read-ahead. The raw framing bound is \
         MQTT's protocol maximum, separate from the admission bound.",
        "ACK-mode QoS 0 overflow is counted immediately and never consumes an acknowledged \
         outcome's reserved capacity. An oversized QoS 0 publish refused here counts as overflow \
         only. NO ACK retains backpressure.",
    ],
};

/// The Maximum Packet Size every emitter `CONNECT` advertises and its driver reads within. An
/// emitter receives only CONNACK, the acknowledgements of its publishes, PINGRESP and DISCONNECT,
/// and MQTT 5 has the broker leave out of them the reason string and user properties that would
/// exceed this size, so it bounds only properties the emitter never reads.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "MQTT 5 sections 3.1.2.11.4 and 3.4.2.2 make a broker omit the optional \
                  properties of an acknowledgement that would exceed the client's Maximum Packet \
                  Size; an emitter reads none of them, and 10,240 bytes is rumqttc 0.34's own \
                  default, now written explicitly"
    )
)]
pub const MQTT_EMITTER_INCOMING_PACKET_BYTES: u64 = 10_240;

/// What the connector of a MQTT TOPIC emitter holds and how long it waits.
const MQTT_EMITTER_BOUNDS: DeclaredBounds = DeclaredBounds {
    buffers: &[
        DeclaredBuffer {
            holds: "publishes queued for the driver",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Setting(
                    "1 under NO ACK and ACK SEQUENTIAL, ACK PARALLEL MAX under ACK PARALLEL",
                ),
                overflow: BufferOverflow::FailPublish,
            },
        },
        DeclaredBuffer {
            holds: "QOS 1 and 2 publishes the driver keeps, whole, until the broker answers them, \
                    also after ACK TIMEOUT ended the emitter's wait",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Driver(
                    "the broker's Receive Maximum, at most 65,535 publishes",
                ),
                overflow: BufferOverflow::Backpressure,
            },
        },
        DeclaredBuffer {
            holds: "each packet the broker sends the emitter, decoded whole: an acknowledgement, \
                    ping or disconnect, within the Maximum Packet Size its CONNECT advertises",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Bytes(MQTT_EMITTER_INCOMING_PACKET_BYTES),
                overflow: BufferOverflow::PeerDiscards,
            },
        },
    ],
    waits: &[
        DeclaredWait {
            wait: "connection: name resolution, TCP, TLS and CONNECT",
            bound: WaitBound::Driver("5 s"),
        },
        DeclaredWait {
            wait: "answers to QOS 1 and 2 publishes",
            bound: WaitBound::Clause("ACK TIMEOUT"),
        },
        DeclaredWait {
            wait: "writes to the connection",
            bound: WaitBound::Unbounded,
        },
        DeclaredWait {
            wait: "a silent connection",
            bound: SILENT_CONNECTION,
        },
    ],
    driver_limits: &[
        "Packets above the broker's maximum packet size are rejected.",
        "QOS 0 connects a clean session; QOS 1 and 2 connect a persistent one with the maximum \
         Session Expiry Interval, and SESSION is not an emitter option: a publisher without \
         acknowledgement needs no session, and an acknowledged one always keeps it.",
        "At QOS 1 and 2 the client sends again by itself, after each reconnect whose CONNACK \
         resumes its session, every publish the broker has not acknowledged, and at QOS 2 the \
         PUBREL of every publish the broker answered with PUBREC. A CONNACK that resumes no \
         session makes it fail them instead, for RETRY POLICY to retry their records. At QOS 0 it \
         sends nothing again.",
        "The client keeps a QOS 1 or 2 publish until the broker answers it, also after ACK \
         TIMEOUT has ended the emitter's wait, so the broker can receive that record twice: the \
         kept publish, answered late or sent again, and the new publish RETRY POLICY sends. At \
         QOS 1 the broker also delivers again a publish it acknowledged when the connection lost \
         that PUBACK; at QOS 2 the broker delivers a publish sent again under its packet \
         identifier once.",
        "A new client is refused while the broker keeps a session under its identity, since it \
         holds no state to resume it with.",
    ],
};

/// A delivered publish's topic and flags, then its MQTT 5 properties.
const MQTT_TOPIC_METADATA: IngestorMetadataDeclaration = IngestorMetadataDeclaration::new(&[
    IngestorMetadataField::new("topic", IngestorMetadataType::String),
    IngestorMetadataField::new("retain", IngestorMetadataType::Bool),
    IngestorMetadataField::new("qos", IngestorMetadataType::U8),
    IngestorMetadataField::new("duplicate", IngestorMetadataType::Bool),
    IngestorMetadataField::new("content_type", IngestorMetadataType::String),
    IngestorMetadataField::new("response_topic", IngestorMetadataType::String),
    IngestorMetadataField::new("correlation_data", IngestorMetadataType::Bytes),
    IngestorMetadataField::new("message_expiry", IngestorMetadataType::U32),
]);

impl IngestorDeclaration for MqttTopicIngestor {
    const EXTERNAL_OUTCOMES: &'static [crate::ExternalOutcomeDeclaration] =
        outcomes::INGESTOR_OUTCOMES;

    const CAPABILITIES: IngestorEntityCapabilities = IngestorEntityCapabilities {
        external_partitions: crate::IngestorExternalPartitions::None,
        events: crate::DeclaredEvents::NONE,
        instancing: crate::IngestorInstancingCapability::Instances,
        // MQTT 5 user properties: a broker keeps their order and repeats from the publisher, and
        // their names compare exactly.
        headers: Some(HeaderModel::exact(HeaderLayout::OrderedRepeats)),
        metadata: MQTT_TOPIC_METADATA,
        payload: crate::IngestorPayloadDeclaration::BYTES,
        host: IngestorHostPolicy {
            execution: IngestorExecution::ScheduledNode,
            drive: IngestorDrive::Reads {
                // In an acknowledging mode the host takes in unacknowledged only what a quiesce
                // retained, and each retained publish replays as an ingest group of its own, as
                // each batch such a mode reads is.
                flush: IntakeFlush::EachIntakeOfAcknowledgedMode,
            },
            resolver: NodeResolverUse::Required,
        },
        reference: IngestorReferenceKind::Client(ConnectorKind::Mqtt),
        // A persistent session's broker delivers again every publish a lost connection did not
        // acknowledge, and an acknowledgement is complete once its PUBACK, or at QoS 2 its PUBREC,
        // is written: the broker answers a PUBACK with nothing, and a PUBREC with the PUBREL the
        // connection completes on its own.
        position_class: PositionClass::BrokerRedelivered,
        acknowledgement_confirmation: AcknowledgementConfirmation::Written,
        delivery: &[
            DeclaredDelivery::NO_ACK,
            DeclaredDelivery::ACK_SEQUENTIAL.requiring(BROKER_KEPT_SESSION),
            DeclaredDelivery::ACK_PARALLEL.requiring(BROKER_KEPT_SESSION),
        ],
        // Suspending disconnects while the broker keeps the session's publishes, which only a
        // persistent session at QoS 1 or 2 holds; buffering and dropping stay connected.
        quiesce: &[
            DeclaredQuiesce::SUSPEND.requiring(BROKER_KEPT_SESSION),
            DeclaredQuiesce::BUFFER,
            DeclaredQuiesce::DROP,
        ],
        // The broker keeps what an acknowledging session has not acknowledged and sends no more
        // than its window; without acknowledgements it sends every message the moment it arrives.
        rate_limit: crate::RateLimitDeclaration::HeldIn(&[
            crate::IngestDeliveryKind::AckSequential,
            crate::IngestDeliveryKind::AckParallel,
        ]),
        locator: Some(LocatorDeclaration {
            keywords: "TOPIC",
            name: LocatorName::External(MqttTopicFilter::DECLARATION),
        }),
        options: &[
            OptionDeclaration::INSTANCES,
            OptionDeclaration {
                keywords: SESSION_OPTION,
                presence: OptionPresence::Required,
                form: OptionForm::Choice(&[
                    OptionChoice {
                        name: MqttSession::Clean.keyword(),
                        value: None,
                        example: "SESSION CLEAN",
                    },
                    OptionChoice {
                        name: MqttSession::Persistent.keyword(),
                        value: None,
                        example: "SESSION PERSISTENT",
                    },
                ]),
            },
            MQTT_QOS,
        ],
        bounds: MQTT_INGESTOR_BOUNDS,
    };
}

impl MqttTopicIngestor {
    /// Whether the broker session an instance of `replacement` connects may still hold a
    /// subscription this input declared and `replacement` does not: both keep their sessions, and
    /// the topic or the quality of service differs. The clients are not compared, so an instance
    /// that may share its session with this input's instance of the same index owes a retirement
    /// whichever client it reaches the broker through.
    pub fn may_leave_subscription_for(&self, replacement: &Self) -> bool {
        let persistent = self.session == MqttSession::Persistent
            && replacement.session == MqttSession::Persistent;
        persistent && (self.topic != replacement.topic || self.qos != replacement.qos)
    }

    /// The choice a statement that subscribes with `session` at `qos` makes for the declared
    /// option opened by `option`: the two options a requirement of this entity names.
    pub fn subscription_choice(
        session: MqttSession,
        qos: MqttQos,
        option: &str,
    ) -> Option<&'static str> {
        match option {
            SESSION_OPTION => Some(session.keyword()),
            QOS_OPTION => Some(qos.spelling()),
            _ => None,
        }
    }
}

impl IngestorEntityBody for MqttTopicIngestor {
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

    /// The session and the quality of service this ingestor subscribes with, which suspending it
    /// and acknowledging its messages require.
    fn chosen(&self, option: &str) -> Option<&'static str> {
        match option {
            "INSTANCES" => Some(self.instances.choice()),
            _ => Self::subscription_choice(self.session, self.qos, option),
        }
    }
}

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
    AsRefStr,
    strum::EnumIter,
)]
#[strum(serialize_all = "SCREAMING_SNAKE_CASE")]
pub enum MqttSession {
    Clean,
    Persistent,
}

impl MqttSession {
    /// The keyword a statement chooses this session with after `SESSION`.
    pub const fn keyword(self) -> &'static str {
        match self {
            Self::Clean => "CLEAN",
            Self::Persistent => "PERSISTENT",
        }
    }
}

/// The quality of service an MQTT TOPIC ingestor subscribes with or an MQTT TOPIC emitter publishes
/// at, named by its level as a statement writes it after `QOS`.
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
)]
pub enum MqttQos {
    /// QoS 0: each message is delivered at most once, and nothing answers it.
    Qos0,
    /// QoS 1: each message is delivered at least once, until its receiver's `PUBACK`.
    Qos1,
    /// QoS 2: each message is delivered exactly once, through its receiver's `PUBREC` and the
    /// `PUBREL` and `PUBCOMP` that complete it.
    Qos2,
}

impl MqttQos {
    pub const fn level(self) -> u8 {
        match self {
            Self::Qos0 => 0,
            Self::Qos1 => 1,
            Self::Qos2 => 2,
        }
    }

    /// The literal a statement chooses this quality of service with after `QOS`.
    pub const fn spelling(self) -> &'static str {
        match self {
            Self::Qos0 => "0",
            Self::Qos1 => "1",
            Self::Qos2 => "2",
        }
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum MqttIngestMode {
    NoAck,
    AckSequential {
        timeout: String,
        retry_policy: RetryPolicy,
    },
    AckParallel {
        max: NonZeroU64,
        batch_timeout: String,
        timeout: String,
        retry_policy: RetryPolicy,
    },
}

impl MqttIngestMode {
    pub const fn is_ack(&self) -> bool {
        match self {
            Self::AckSequential { .. } | Self::AckParallel { .. } => true,
            Self::NoAck => false,
        }
    }

    /// How many of its publishes may wait on their acknowledgements at once: one under
    /// `ACK SEQUENTIAL` and `MAX` under `ACK PARALLEL`. `NO ACK` acknowledges nothing, so none wait.
    pub const fn acknowledgement_window(&self) -> Option<NonZeroU64> {
        match self {
            Self::NoAck => None,
            Self::AckSequential { .. } => Some(NonZeroU64::MIN),
            Self::AckParallel { max, .. } => Some(*max),
        }
    }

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

/// One change an `ALTER MQTT TOPIC INGESTOR` writes to the body of the ingestor it changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum MqttTopicIngestorChange {
    /// `SET TOPIC '<filter>'`.
    Topic(MqttTopicFilter),
    /// `SET SESSION CLEAN|PERSISTENT`.
    Session(MqttSession),
    /// `SET QOS 0|1|2`.
    Qos(MqttQos),
    /// `SET MODE <mode>`.
    Mode(MqttIngestMode),
}

impl crate::IngestorEntityChange for MqttTopicIngestorChange {
    type Entity = MqttTopicIngestor;

    fn apply_to(
        &self,
        entity: &mut MqttTopicIngestor,
    ) -> error_stack::Result<(), crate::AlterIngestorError> {
        match self {
            Self::Topic(topic) => entity.topic = topic.clone(),
            Self::Session(session) => entity.session = *session,
            Self::Qos(qos) => entity.qos = *qos,
            Self::Mode(mode) => entity.mode = mode.clone(),
        }
        Ok(())
    }

    fn to_canonical_plexus(&self) -> error_stack::Result<String, crate::CanonicalPlexusError> {
        let text = match self {
            Self::Topic(topic) => format!("SET TOPIC {}", crate::string_literal(topic.as_str())),
            Self::Session(session) => format!("SET SESSION {}", session.keyword()),
            Self::Qos(qos) => format!("SET QOS {}", qos.spelling()),
            Self::Mode(mode) => {
                format!("SET MODE {}", mode.acknowledgement().to_canonical_plexus())
            }
        };
        Ok(text)
    }
}

connector_ingestors! {
    connector Mqtt = "MQTT";
    /// What an MQTT ingestor reads.
    pub enum MqttIngestor;
    /// The alterations of the ingestors that read an MQTT entity.
    pub enum MqttTopicIngestorAlteration;
    /// The entities an MQTT ingestor reads.
    pub enum MqttIngestorEntity {
        Topic(MqttTopicIngestor => MqttTopicIngestorChange) = "TOPIC", "MQTT";
    }
}

/// One topic an MQTT client publishes to, at the quality of service its statement writes beside its
/// publishing mode.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct MqttTopicEmitter {
    pub mode: MqttTopicPublishingMode,
    pub client: ClientName,
    pub topic: MqttTopicName,
    pub qos: MqttQos,
}

impl EmitterDeclaration for MqttTopicEmitter {
    const CAPABILITIES: EmitterEntityCapabilities = EmitterEntityCapabilities {
        events: crate::DeclaredEvents::NONE,
        // An MQTT broker keeps one session per client identifier, and every instance would connect
        // with the emitter's one identifier.
        instancing: crate::EmitterInstancingCapability::Single {
            reason: crate::SingleEmitterReason::OneClientIdentifier,
        },
        headers: Some(HeaderModel::exact(HeaderLayout::OrderedRepeats)),
        reference: EmitterReferenceKind::Client(ConnectorKind::Mqtt),
        body: EmitterBodyForm::Codec,
        payload: super::EmitterPayloadFormat::Codec,
        // Each broker declares its Maximum Packet Size when the client connects, and the emitter
        // rejects a larger publish before handing it to the client.
        batch: EmitterBatchLegality::Optional { maximum: None },
        requires_batch_transformation: false,
        publishing_modes: MqttTopicPublishingMode::KINDS,
        lost_in_flight: crate::LostInFlightDeclaration::Refused,
        locator: Some(LocatorDeclaration {
            keywords: "TOPIC",
            name: LocatorName::External(MqttTopicName::DECLARATION),
        }),
        options: &[MQTT_QOS],
        envelope: &[EnvelopeClauseKind::Retain],
        properties: &[
            PropertyDeclaration {
                name: "content_type",
                ty: PropertyType::String,
            },
            PropertyDeclaration {
                name: "message_expiry",
                ty: PropertyType::U32,
            },
            PropertyDeclaration {
                name: "response_topic",
                ty: PropertyType::String,
            },
            PropertyDeclaration {
                name: "correlation_data",
                ty: PropertyType::Bytes,
            },
        ],
        external_code: Some(MQTT_EMITTER_REASON_CODES),
        bounds: MQTT_EMITTER_BOUNDS,
    };
}

impl MqttTopicEmitter {
    /// The choice a statement that publishes at `qos` makes for the declared option opened by
    /// `option`: the one option a requirement of this entity names.
    pub fn publication_choice(qos: MqttQos, option: &str) -> Option<&'static str> {
        match option {
            QOS_OPTION => Some(qos.spelling()),
            _ => None,
        }
    }
}

impl EmitterEntityBody for MqttTopicEmitter {
    fn reference(&self) -> EmitterReference<'_> {
        EmitterReference::Client(EmitterClientReference {
            client: &self.client,
            connector: ConnectorKind::Mqtt,
        })
    }

    fn client_mut(&mut self) -> Option<&mut ClientName> {
        Some(&mut self.client)
    }

    /// The quality of service this emitter publishes at, which its publishing mode requires.
    fn chosen(&self, option: &str) -> Option<&'static str> {
        Self::publication_choice(self.qos, option)
    }
}

/// One change an `ALTER MQTT TOPIC EMITTER` writes to the body of the emitter it changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum MqttTopicEmitterChange {
    /// `SET TOPIC '<name>'`.
    Topic(MqttTopicName),
    /// `SET QOS 0|1|2`.
    Qos(MqttQos),
    /// `SET MODE <mode>`.
    Mode(MqttTopicPublishingMode),
}

impl crate::EmitterEntityChange for MqttTopicEmitterChange {
    type Entity = MqttTopicEmitter;

    fn apply_to(
        &self,
        entity: &mut MqttTopicEmitter,
    ) -> error_stack::Result<(), crate::AlterEmitterError> {
        match self {
            Self::Topic(name) => entity.topic = name.clone(),
            Self::Qos(qos) => entity.qos = *qos,
            Self::Mode(mode) => entity.mode = mode.clone(),
        }
        Ok(())
    }

    fn to_canonical_plexus(&self) -> error_stack::Result<String, crate::CanonicalPlexusError> {
        let text = match self {
            Self::Topic(name) => format!("SET TOPIC {}", crate::string_literal(name.as_str())),
            Self::Qos(qos) => format!("SET QOS {}", qos.spelling()),
            Self::Mode(mode) => format!("SET MODE {}", mode.publishing().to_canonical_plexus()),
        };
        Ok(text)
    }
}

connector_emitters! {
    connector Mqtt = "MQTT";
    /// What an MQTT emitter writes.
    pub enum MqttEmitter;
    /// A publishing-policy change for one of this connector's emitter entities.
    pub enum MqttTopicEmitterMode;
    /// One change to the body of one of this connector's emitter entities.
    pub enum MqttEmitterChange;
    /// The entities an MQTT emitter writes.
    pub enum MqttEmitterEntity {
        Topic(MqttTopicEmitter, MqttTopicPublishingMode, MqttTopicEmitterChange) = "TOPIC";
    }
}

super::publishing::emitter_modes! {
    pub enum MqttTopicPublishingMode {
        NoAck { retry_policy: crate::EmitterRetryPolicy } => NoAck requires UNANSWERED_PUBLISH,
        Ack { window: crate::AckWindow, ack_timeout: String, retry_policy: crate::EmitterRetryPolicy } => BrokerAck requires ANSWERED_PUBLISH,
    }
}

super::external_name::external_names! {
    /// An MQTT publication topic: 1 to 65,535 bytes without NUL or the `+` and `#` subscription
    /// wildcards, since a publish names one literal topic. It is published to exactly as written,
    /// letter case included.
    pub struct MqttTopicName => mqtt_publication_topic, label "mqtt_topic", example "devices/Orders";
}

fn mqtt_publication_topic(text: &str) -> Result<(), ExternalNameError> {
    require_length(text, MQTT_TOPIC_FILTER_MAX)?;
    if let Some(ch) = text.chars().find(|ch| matches!(ch, '\0' | '+' | '#')) {
        return Err(ExternalNameError::InvalidChar { ch });
    }
    Ok(())
}

/// Move a validated publication topic into an external wire field without copying its text.
impl From<MqttTopicName> for String {
    fn from(topic: MqttTopicName) -> Self {
        topic.0
    }
}

#[cfg(test)]
#[path = "mqtt_tests.rs"]
mod tests;
