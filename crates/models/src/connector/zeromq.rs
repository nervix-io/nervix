//! The ZeroMQ connector's vocabulary.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The ZeroMQ client Model, the pull ingestor and push emitter Models with their delivery
//!   mode, and what each entity declares.
//!   Client declarations also own public configuration keys, types and confidentiality.
//! - **Depends on.** The shared ingestor and emitter declarations and the names a body references.
//! - **Must not know.** The ZeroMQ driver, or how a socket is bound,
//!   connected, read or written.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use super::{
    bounds::{
        BufferBound, BufferCapacity, BufferOverflow, DEFAULT_CONNECT_TIMEOUT, DeadlineKey,
        DeclaredBounds, DeclaredBuffer, DeclaredWait, OmittedDeadline, WaitBound,
    },
    configured_client::configured_client,
    entity_union::{connector_emitters, connector_ingestors},
};
use crate::{
    AcknowledgementConfirmation, ClientName, ConnectorKind, DeclaredDelivery, DeclaredQuiesce,
    EmitterBatchLegality, EmitterBodyForm, EmitterClientReference, EmitterDeclaration,
    EmitterEntityBody, EmitterEntityCapabilities, EmitterReference, EmitterReferenceKind,
    ExternalAnswers, IngestAcknowledgement, IngestQuiesceMode, IngestorDeclaration, IngestorDrive,
    IngestorEntityBody, IngestorEntityCapabilities, IngestorExecution, IngestorHostPolicy,
    IngestorMetadataDeclaration, IngestorReference, IngestorReferenceKind, IntakeFlush,
    NodeResolverUse, PositionClass,
};

configured_client!(ZeroMq: unpooled, config CLIENT_CONFIG, CreateClientZeroMq => ZeroMqConfigEntry);

/// The current keys this connector reads, shared by validation, completion and inspection.
///
/// `max_message_size` holds every message a peer sends to one of the client's sockets, and each
/// frame of its opening handshake: a PULL ingestor's peers send messages, and a PUSH emitter's
/// peers send only their handshake. It has no default, so every client states the largest message
/// it admits.
///
/// `max_connections` is the most connections a listening client's socket holds from the peers
/// that connect to it, one beyond them closed at once. `handshake_timeout_ms` is the time each of
/// those peers has, from its accept, to complete its ZMTP handshake, after which its connection is
/// closed and its place freed. A listening client requires both, with no default, and a connecting
/// client, which opens its one connection itself and accepts none, refuses both.
const CLIENT_CONFIG: crate::ClientConfigSchema = {
    use crate::{ClientConfigKey as K, ClientConfigSchema, ClientConfigValue as V};
    ClientConfigSchema::new(
        &[
            K::required("addr", V::String),
            K::optional("bind", V::Boolean),
            K::CONNECT_TIMEOUT,
            K::required("handshake_timeout_ms", V::Milliseconds).only_for_choice("bind", LISTENING),
            K::required("max_connections", V::PositiveInteger).only_for_choice("bind", LISTENING),
            K::required("max_message_size", V::PositiveInteger),
            K::TIMEOUT,
        ],
        &[],
        &[],
    )
};

/// The `bind` value of a client whose sockets listen for their peers.
const LISTENING: &[&str] = &["true"];

/// What a listening socket waits for after an accept failed. A failure that concerns only the
/// arriving connection is retried at once.
const ACCEPTING_AGAIN: &str = "accepting again after an accept failed for a reason of the \
                               listening socket's own, such as running out of file descriptors";

/// The node setting that pauses a listener after an accept failed for a reason of its own, as its
/// definition names it.
const LISTENER_ACCEPT_RETRY_DELAY: &str = "listener-accept-retry-delay";

/// The pull socket of a ZeroMQ client, which the client's configuration addresses.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct ZeroMqPullIngestor {
    pub client: ClientName,
    pub mode: ZeroMqIngestMode,
    /// The `RATE LIMIT` clauses the body writes after its delivery mode, in order.
    pub rate_limits: crate::RateLimits,
    pub quiesce: IngestQuiesceMode,
}

/// What the connector of a ZEROMQ PULL holds and how long it waits.
const ZEROMQ_INGESTOR_BOUNDS: DeclaredBounds = DeclaredBounds {
    buffers: &[
        DeclaredBuffer {
            holds: "connections a listening socket holds from the peers that connect to it, each \
                    counted from its accept, handshake included, until it closes; one beyond the \
                    ceiling is accepted and closed at once, and one that has not completed its \
                    handshake within handshake_timeout_ms is closed then",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Setting("max_connections"),
                overflow: BufferOverflow::RefuseRequest,
            },
        },
        DeclaredBuffer {
            holds: "the message a peer is sending, every frame of it with the driver's handle for \
                    each frame, per connection, across at most max_connections connections of a \
                    listening socket or the one connection of a connecting socket",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Setting("max_message_size"),
                overflow: BufferOverflow::CloseSession,
            },
        },
    ],
    waits: &[
        DeclaredWait {
            wait: "connecting, retried without limit",
            bound: WaitBound::Unbounded,
        },
        DeclaredWait {
            wait: "the ZMTP handshake of a connecting socket",
            bound: WaitBound::Unbounded,
        },
        DeclaredWait {
            wait: "the ZMTP handshake of a peer a listening socket accepted",
            bound: WaitBound::Key {
                key: DeadlineKey::HandshakeTimeout,
                omitted: OmittedDeadline::Required,
            },
        },
        DeclaredWait {
            wait: ACCEPTING_AGAIN,
            bound: WaitBound::NodeSetting {
                setting: LISTENER_ACCEPT_RETRY_DELAY,
                expiry: "accepts again",
            },
        },
        DeclaredWait {
            wait: "receiving the next message",
            bound: WaitBound::Unbounded,
        },
    ],
    driver_limits: &[
        "The driver has no heartbeat.",
        "The driver retries a refused connection by itself, without limit and with no setting to \
         turn it off: about 1.4 s after the first refusal, then at most about 5.4 s apart. Any \
         other failure to connect ends the attempt.",
        "A listening socket notices that a peer closed its connection while the ingestor reads, \
         and only then frees the connection's place.",
    ],
};

/// The most bytes of a PING command the driver of a ZEROMQ PUSH holds per connection while it
/// skips a peer's heartbeats: one frame header and one PING body, each the longest its protocol
/// allows.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "ZMTP 3.0 (RFC 23) gives a frame header at most 9 bytes, and ZMTP 3.1 (RFC 37) \
                  gives a PING command's body at most 23: the name's length, PING, a 2-byte TTL \
                  and at most 16 bytes of context"
    )
)]
const ZEROMQ_PING_FRAME_BYTES: u64 = 9 + 23;

/// What the connector of a ZEROMQ PUSH holds and how long it waits.
const ZEROMQ_EMITTER_BOUNDS: DeclaredBounds = DeclaredBounds {
    buffers: &[
        DeclaredBuffer {
            holds: "the message being sent to a peer: the record's own payload, which the driver \
                    writes without copying, and its frame headers; each send waits until the \
                    driver has written it",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Items {
                    count: 1,
                    unit: "message",
                },
                overflow: BufferOverflow::Backpressure,
            },
        },
        DeclaredBuffer {
            holds: "connections a listening socket holds from the peers that connect to it, each \
                    counted from its accept, handshake included, until it closes; one beyond the \
                    ceiling is accepted and closed at once, and one that has not completed its \
                    handshake within handshake_timeout_ms is closed then",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Setting("max_connections"),
                overflow: BufferOverflow::RefuseRequest,
            },
        },
        DeclaredBuffer {
            holds: "the READY command a peer sends in its handshake, per connection, across at \
                    most max_connections connections of a listening socket or the one connection \
                    of a connecting socket",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Setting("max_message_size"),
                overflow: BufferOverflow::CloseSession,
            },
        },
        DeclaredBuffer {
            holds: "a PING command a peer sends for its heartbeats once its handshake is done, \
                    per connection, which the driver skips without answering; a frame that cannot \
                    be a PING closes that peer's connection from its first bytes",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Bytes(ZEROMQ_PING_FRAME_BYTES),
                overflow: BufferOverflow::CloseSession,
            },
        },
    ],
    waits: &[
        DeclaredWait {
            wait: "connecting and the ZMTP handshake of a connecting socket",
            bound: WaitBound::Key {
                key: DeadlineKey::ConnectTimeout,
                omitted: OmittedDeadline::Default(DEFAULT_CONNECT_TIMEOUT),
            },
        },
        DeclaredWait {
            wait: "the ZMTP handshake of a peer a listening socket accepted",
            bound: WaitBound::Key {
                key: DeadlineKey::HandshakeTimeout,
                omitted: OmittedDeadline::Required,
            },
        },
        DeclaredWait {
            wait: ACCEPTING_AGAIN,
            bound: WaitBound::NodeSetting {
                setting: LISTENER_ACCEPT_RETRY_DELAY,
                expiry: "accepts again",
            },
        },
        DeclaredWait {
            wait: "a send",
            bound: WaitBound::Key {
                key: DeadlineKey::Timeout,
                omitted: OmittedDeadline::Unbounded,
            },
        },
    ],
    driver_limits: &[
        "The driver sends no heartbeat and answers none: it skips the PING commands a peer sends, \
         so a peer with heartbeats on closes its connection when no record reaches it within its \
         heartbeat timeout after a PING.",
        "Within `connect_timeout_ms` the driver retries a refused connection by itself, with no \
         setting to turn it off: about 1.4 s after the first refusal, then at most about 5.4 s \
         apart. Any other failure to connect ends the attempt.",
    ],
};

impl IngestorDeclaration for ZeroMqPullIngestor {
    const CAPABILITIES: IngestorEntityCapabilities = IngestorEntityCapabilities {
        external_partitions: crate::IngestorExternalPartitions::None,
        events: crate::DeclaredEvents::NONE,
        instancing: crate::IngestorInstancingCapability::Single,
        headers: None,
        metadata: IngestorMetadataDeclaration::NONE,
        payload: crate::IngestorPayloadDeclaration::BYTES,
        host: IngestorHostPolicy {
            execution: IngestorExecution::ScheduledNode,
            drive: IngestorDrive::Reads {
                flush: IntakeFlush::WithIngestGroup,
            },
            // The driver resolves the endpoint it connects to.
            resolver: NodeResolverUse::Unused,
        },
        reference: IngestorReferenceKind::Client(ConnectorKind::ZeroMq),
        position_class: PositionClass::None,
        acknowledgement_confirmation: AcknowledgementConfirmation::None,
        delivery: &[DeclaredDelivery::NO_ACK],
        quiesce: &[
            DeclaredQuiesce::SUSPEND,
            DeclaredQuiesce::BUFFER,
            DeclaredQuiesce::DROP,
        ],
        // A PULL socket that stops taking messages leaves its pushers waiting at their high-water
        // mark.
        rate_limit: crate::RateLimitDeclaration::SkipOnly {
            pause_refusal: crate::RateLimitPauseRefusal::ReadCannotReturn,
        },
        locator: None,
        options: &[],
        bounds: ZEROMQ_INGESTOR_BOUNDS,
    };

    // Pushing peers send frames and never answer one, so no failed bind, connect or receive
    // carries an answer to classify, and a socket address names no entity to look up.
    const EXTERNAL_ANSWERS: ExternalAnswers = ExternalAnswers::None;
}

impl IngestorEntityBody for ZeroMqPullIngestor {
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
pub enum ZeroMqIngestMode {
    NoAck,
}

impl ZeroMqIngestMode {
    pub const fn acknowledgement(&self) -> IngestAcknowledgement<'_> {
        match self {
            Self::NoAck => IngestAcknowledgement::Unacknowledged,
        }
    }
}

/// One change an `ALTER ZEROMQ PULL INGESTOR` writes to the body of the ingestor it changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum ZeroMqPullIngestorChange {
    /// `SET MODE <mode>`.
    Mode(ZeroMqIngestMode),
}

impl crate::IngestorEntityChange for ZeroMqPullIngestorChange {
    type Entity = ZeroMqPullIngestor;

    fn apply_to(
        &self,
        entity: &mut ZeroMqPullIngestor,
    ) -> error_stack::Result<(), crate::AlterIngestorError> {
        match self {
            Self::Mode(mode) => entity.mode = mode.clone(),
        }
        Ok(())
    }

    fn to_canonical_plexus(&self) -> error_stack::Result<String, crate::CanonicalPlexusError> {
        let text = match self {
            Self::Mode(mode) => {
                format!("SET MODE {}", mode.acknowledgement().to_canonical_plexus())
            }
        };
        Ok(text)
    }
}

connector_ingestors! {
    connector ZeroMq = "ZEROMQ";
    /// What a ZeroMQ ingestor reads.
    pub enum ZeroMqIngestor;
    /// The alterations of the ingestors that read a ZeroMQ entity.
    pub enum ZeroMqPullIngestorAlteration;
    /// The entities a ZeroMQ ingestor reads.
    pub enum ZeroMqIngestorEntity {
        Pull(ZeroMqPullIngestor => ZeroMqPullIngestorChange) = "PULL", "ZeroMQ";
    }
}

/// The push socket of a ZeroMQ client, which the client's configuration addresses.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct ZeroMqPushEmitter {
    pub mode: ZeroMqPushPublishingMode,
    pub client: ClientName,
}

impl EmitterDeclaration for ZeroMqPushEmitter {
    const CAPABILITIES: EmitterEntityCapabilities = EmitterEntityCapabilities {
        events: crate::DeclaredEvents::NONE,
        instancing: crate::EmitterInstancingCapability::Instances,
        headers: None,
        reference: EmitterReferenceKind::Client(ConnectorKind::ZeroMq),
        body: EmitterBodyForm::Codec,
        payload: super::EmitterPayloadFormat::Codec,
        batch: EmitterBatchLegality::Optional { maximum: None },
        requires_batch_transformation: false,
        publishing_modes: ZeroMqPushPublishingMode::KINDS,
        lost_in_flight: crate::LostInFlightDeclaration::Refused,
        locator: None,
        options: &[],
        envelope: &[],
        properties: &[],
        external_code: None,
        bounds: ZEROMQ_EMITTER_BOUNDS,
    };

    // A pulling peer takes frames and never answers one, so no failed connect or send carries an
    // answer to classify, no record is refused, and a socket address names no entity to look up.
    const EXTERNAL_ANSWERS: ExternalAnswers = ExternalAnswers::None;
}

impl EmitterEntityBody for ZeroMqPushEmitter {
    fn reference(&self) -> EmitterReference<'_> {
        EmitterReference::Client(EmitterClientReference {
            client: &self.client,
            connector: ConnectorKind::ZeroMq,
        })
    }

    fn client_mut(&mut self) -> Option<&mut ClientName> {
        Some(&mut self.client)
    }
}

/// One change an `ALTER ZEROMQ PUSH EMITTER` writes to the body of the emitter it changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum ZeroMqPushEmitterChange {
    /// `SET MODE <mode>`.
    Mode(ZeroMqPushPublishingMode),
}

impl crate::EmitterEntityChange for ZeroMqPushEmitterChange {
    type Entity = ZeroMqPushEmitter;

    fn apply_to(
        &self,
        entity: &mut ZeroMqPushEmitter,
    ) -> error_stack::Result<(), crate::AlterEmitterError> {
        match self {
            Self::Mode(mode) => entity.mode = mode.clone(),
        }
        Ok(())
    }

    fn to_canonical_plexus(&self) -> error_stack::Result<String, crate::CanonicalPlexusError> {
        let text = match self {
            Self::Mode(mode) => format!("SET MODE {}", mode.publishing().to_canonical_plexus()),
        };
        Ok(text)
    }
}

connector_emitters! {
    connector ZeroMq = "ZEROMQ";
    /// What a ZeroMQ emitter writes.
    pub enum ZeroMqEmitter;
    /// A publishing-policy change for one of this connector's emitter entities.
    pub enum ZeroMqPushEmitterMode;
    /// One change to the body of one of this connector's emitter entities.
    pub enum ZeroMqEmitterChange;
    /// The entities a ZeroMQ emitter writes.
    pub enum ZeroMqEmitterEntity {
        Push(ZeroMqPushEmitter, ZeroMqPushPublishingMode, ZeroMqPushEmitterChange) = "PUSH";
    }
}

super::publishing::emitter_modes! {
    pub enum ZeroMqPushPublishingMode {
        NoAck { retry_policy: crate::EmitterRetryPolicy } => NoAck,
    }
}

#[cfg(test)]
#[path = "zeromq_tests.rs"]
mod tests;
