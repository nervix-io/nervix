//! The WebSockets connector's vocabulary.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The client's closed configuration schema and signaling reference, the connection's
//!   literal upgrade fields and frame kind, the endpoint ingestor Model, and their declarations, which
//!   include the outcomes of the answers a connection's server gives it.
//!   Client declarations also own public configuration keys, types and confidentiality.
//! - **Depends on.** Shared ingestor/client declarations, HTTP field rules and referenced names.
//! - **Must not know.** Drivers, sockets, TLS file contents, signaling execution, or how endpoints
//!   are published, routed to or served.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::time::Duration;

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

mod config;
#[cfg(test)]
mod config_tests;
mod frame;
mod outcomes;
#[cfg(test)]
mod outcomes_tests;
mod upgrade_headers;
#[cfg(test)]
mod upgrade_headers_tests;

pub use config::{WebsocketsClientConfig, WebsocketsClientConfigError};
pub use frame::WebsocketsFrameType;
pub use outcomes::WEBSOCKETS_TLS_FAILURE;
pub use upgrade_headers::{
    WebsocketsUpgradeHeader, WebsocketsUpgradeHeaders, WebsocketsUpgradeHeadersError,
};

/// The existing transport budget shared by ping writes and the close handshake.
#[cfg_attr(
    nervix_lint,
    expect(
        nervix::hidden_tunable,
        reason = "how long a ping or close write may take depends on the peer's link; it stays \
                  fixed until its repair task bounds those writes by the client's timeout_ms \
                  https://app.clickup.com/t/86bd5vvdj"
    )
)]
pub const WEBSOCKETS_CONTROL_FRAME_BUDGET: Duration = Duration::from_secs(1);

use super::{
    bounds::{
        BufferBound, BufferCapacity, BufferCounting, BufferName, BufferOverflow, DeclaredBounds,
        DeclaredBuffer, DeclaredWait, OmittedDeadline, WaitBound,
    },
    entity_union::connector_ingestors,
};
use crate::{
    AcknowledgementConfirmation, ClientConfigEntry, ClientConfigKey, ClientDeclaration, ClientName,
    ClientPooling, ClientResourceMount, ConnectorKind, DEFAULT_CONNECT_TIMEOUT, DeclaredDelivery,
    DeclaredQuiesce, EndpointIngestMode, EndpointName, EndpointType, ExternalOutcomeDeclaration,
    HeaderLayout, HeaderModel, IngestAcknowledgement, IngestQuiesceMode, IngestorDeclaration,
    IngestorDrive, IngestorEntityBody, IngestorEntityCapabilities, IngestorExecution,
    IngestorHostPolicy, IngestorMetadataDeclaration, IngestorMetadataField, IngestorMetadataType,
    IngestorReference, IngestorReferenceKind, IntakeFlush, NodeResolverUse, OptionDeclaration,
    OptionForm, OptionPresence, OptionValue, PositionClass, SignalingProtocolName,
};

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct CreateClientWebsockets<Version = u64> {
    pub labels: crate::EntityLabels,
    pub name: ClientName,
    pub mount: Option<ClientResourceMount<Version>>,
    pub signaling_protocol: Option<SignalingProtocolName>,
    pub config: crate::ClientConfig,
}

pub type WebsocketsConfigEntry = ClientConfigEntry;

impl<Version> CreateClientWebsockets<Version> {
    /// The connector this client configures.
    pub const CONNECTOR: ConnectorKind = ConnectorKind::Websockets;

    /// What every WebSockets client declares: the signaling protocol its connection may speak.
    pub const DECLARATION: ClientDeclaration = ClientDeclaration {
        pooling: ClientPooling::Unpooled,
        config: match crate::defined_names(ConnectorKind::Websockets)
            .client_schema(ConnectorKind::Websockets)
        {
            Some(schema) => schema,
            None => panic!("WEBSOCKETS client connector must declare a client schema"),
        },
        options: &[OptionDeclaration {
            keywords: "WITH SIGNALING PROTOCOL",
            presence: OptionPresence::Optional { default: None },
            form: OptionForm::Value {
                value: OptionValue::Clause,
                example: "WITH SIGNALING PROTOCOL signaling",
            },
        }],
    };
}

/// The connection a WebSockets client opens to the server its configuration addresses.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct WebsocketsConnectionIngestor {
    pub client: ClientName,
    pub headers: Vec<WebsocketsUpgradeHeader>,
    pub mode: WebsocketsIngestMode,
    pub rate_limits: crate::RateLimits,
    pub quiesce: IngestQuiesceMode,
}

/// What the connector of a WEBSOCKETS CONNECTION holds and how long it waits.
const WEBSOCKETS_CONNECTION_BOUNDS: DeclaredBounds = DeclaredBounds {
    buffers: &[
        DeclaredBuffer {
            name: BufferName::new("signaling_frames"),
            owner: crate::BufferOwner::Connection,
            counting: BufferCounting::Unknown,
            holds: "accepted signaling frames retained for ingestor reads",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Within {
                    capacity: &BufferCapacity::client(
                        &nervix_connector_websockets_declarations::MAX_MESSAGE_SIZE,
                        crate::BufferLimitUnit::Bytes,
                        crate::BufferLimitScope::PerMessage,
                    ),
                    enclosing: &BufferCapacity::client(
                        &nervix_connector_websockets_declarations::HANDSHAKE_BUFFER_CAPACITY,
                        crate::BufferLimitUnit::Messages,
                        crate::BufferLimitScope::PerOwner,
                    ),
                },
                overflow: BufferOverflow::Backpressure,
            },
        },
        DeclaredBuffer {
            name: BufferName::new("handoff_frame"),
            owner: crate::BufferOwner::Connection,
            counting: BufferCounting::Unknown,
            holds: "one accepted frame waiting for handoff room",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::client(
                    &nervix_connector_websockets_declarations::MAX_MESSAGE_SIZE,
                    crate::BufferLimitUnit::Bytes,
                    crate::BufferLimitScope::PerMessage,
                ),
                overflow: BufferOverflow::Backpressure,
            },
        },
        DeclaredBuffer {
            name: BufferName::new("read_ahead"),
            owner: crate::BufferOwner::Connection,
            counting: BufferCounting::Unknown,
            holds: "one data frame read while the host holds the ingestor's loop, which keeps the \
                    connection answering pings",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::client(
                    &nervix_connector_websockets_declarations::MAX_MESSAGE_SIZE,
                    crate::BufferLimitUnit::Bytes,
                    crate::BufferLimitScope::PerMessage,
                ),
                overflow: BufferOverflow::Backpressure,
            },
        },
        DeclaredBuffer {
            name: BufferName::new("message_assembly"),
            owner: crate::BufferOwner::Connection,
            counting: BufferCounting::Unknown,
            holds: "the incoming message assembled by the transport, beside the frame being read, \
                    which is copied once out of the read buffer",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Within {
                    capacity: &BufferCapacity::client(
                        &nervix_connector_websockets_declarations::MAX_FRAME_SIZE,
                        crate::BufferLimitUnit::Bytes,
                        crate::BufferLimitScope::PerFrame,
                    ),
                    enclosing: &BufferCapacity::client(
                        &nervix_connector_websockets_declarations::MAX_MESSAGE_SIZE,
                        crate::BufferLimitUnit::Bytes,
                        crate::BufferLimitScope::PerMessage,
                    ),
                },
                overflow: BufferOverflow::FailRead,
            },
        },
        DeclaredBuffer {
            name: BufferName::new("write_buffer"),
            owner: crate::BufferOwner::Connection,
            counting: BufferCounting::Unknown,
            holds: "outgoing frames the transport has not written yet: signaling messages, pings, \
                    pong replies and the Close",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Setting(
                    "write_buffer_size bytes (default 131072), plus max_message_size bytes \
                     (default 67108864) or 125, whichever is larger, plus 14 bytes of frame header",
                ),
                overflow: BufferOverflow::Backpressure,
            },
        },
    ],
    waits: &[
        DeclaredWait {
            wait: "connection: name resolution, address attempts, TLS and the opening upgrade",
            bound: WaitBound::Key {
                key: ClientConfigKey::CONNECT_TIMEOUT,
                omitted: OmittedDeadline::Default(DEFAULT_CONNECT_TIMEOUT),
            },
        },
        DeclaredWait {
            wait: "the signaling handshake",
            bound: WaitBound::Clause("the signaling protocol's TIMEOUT"),
        },
        DeclaredWait {
            wait: "reading the next frame, including one catch-up response window after a missed \
                   client ping",
            bound: WaitBound::Key {
                key: ClientConfigKey::IDLE_TIMEOUT,
                omitted: OmittedDeadline::Derived(
                    "three ping_interval_ms intervals, or 30 s without configured pings",
                ),
            },
        },
        DeclaredWait {
            wait: "writing a configured ping",
            bound: WaitBound::Fixed(WEBSOCKETS_CONTROL_FRAME_BUDGET),
        },
        DeclaredWait {
            wait: "close",
            bound: WaitBound::Fixed(WEBSOCKETS_CONTROL_FRAME_BUDGET),
        },
    ],
    // The transport's handshake parser fixes these bounds of the opening response; no client key
    // reaches them.
    driver_limits: &[
        "The opening upgrade response carries at most 124 header fields, and at most 64 KiB \
         arrives before its head ends; a larger response fails that connection attempt.",
        "The response head arrives within 512 reads that, after the 64th, average at least 128 \
         bytes; a peer that trickles it fails that connection attempt.",
    ],
};

/// What the connector of a WEBSOCKETS ENDPOINT holds and how long it waits.
const WEBSOCKETS_ENDPOINT_BOUNDS: DeclaredBounds = DeclaredBounds {
    buffers: &[
        DeclaredBuffer {
            name: BufferName::new("request_head"),
            owner: crate::BufferOwner::Listener,
            counting: BufferCounting::SharedListener,
            holds: "the upgrade request head",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::NodeSetting("public-listener-http1-max-header-bytes"),
                overflow: BufferOverflow::RefuseOversized,
            },
        },
        DeclaredBuffer {
            name: BufferName::new("header_lines"),
            owner: crate::BufferOwner::Listener,
            counting: BufferCounting::SharedListener,
            holds: "the header lines of the upgrade request head",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::NodeSetting("public-listener-http1-max-headers"),
                overflow: BufferOverflow::RefuseOversized,
            },
        },
        DeclaredBuffer {
            name: BufferName::new("frame_payload"),
            owner: crate::BufferOwner::Connection,
            counting: BufferCounting::WithHolder,
            holds: "an incoming frame payload, per session",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::ClusterParameter(
                    crate::ClusterParameterKey::EndpointWebsocketMaxFrameBytes,
                ),
                overflow: BufferOverflow::CloseSession,
            },
        },
        DeclaredBuffer {
            name: BufferName::new("message_assembly"),
            owner: crate::BufferOwner::Connection,
            counting: BufferCounting::WithHolder,
            holds: "an incoming message assembled from frames, per session",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::ClusterParameter(
                    crate::ClusterParameterKey::EndpointWebsocketMaxMessageBytes,
                ),
                overflow: BufferOverflow::CloseSession,
            },
        },
        DeclaredBuffer {
            name: BufferName::new("received_data"),
            owner: crate::BufferOwner::Listener,
            counting: BufferCounting::WithHolder,
            holds: "incoming endpoint WebSocket data, including frame and assembly buffers, \
                    across all connections on the node",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::NodeSetting("execution-data-memory-bytes"),
                overflow: BufferOverflow::Backpressure,
            },
        },
        DeclaredBuffer {
            name: BufferName::new("write_buffer"),
            owner: crate::BufferOwner::Connection,
            counting: BufferCounting::Unknown,
            holds: "outgoing frames collected before a write, per session",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::NodeSetting(
                    "public-listener-websocket-write-buffer-bytes",
                ),
                overflow: BufferOverflow::Backpressure,
            },
        },
        DeclaredBuffer {
            name: BufferName::new("unresolved_frames"),
            owner: crate::BufferOwner::Instance,
            counting: BufferCounting::NoData,
            holds: "unresolved data frames under MODE ACK, per node and ingestor",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Acknowledgements {
                    description: "MODE ACK MAX",
                    unit: crate::BufferLimitUnit::Frames,
                    scope: crate::BufferLimitScope::PerOwner,
                    additional: 0,
                },
                overflow: BufferOverflow::RefuseRequest,
            },
        },
        DeclaredBuffer {
            name: BufferName::new("pause_buffer"),
            owner: crate::BufferOwner::Instance,
            counting: BufferCounting::WithHolder,
            holds: "data frames and their metadata retained during a pause, per node and ingestor",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::QuiesceBytes,
                overflow: BufferOverflow::CloseSession,
            },
        },
        DeclaredBuffer {
            name: BufferName::new("waiting_frame"),
            owner: crate::BufferOwner::Connection,
            counting: BufferCounting::WithHolder,
            holds: "a data frame under MODE ACK waiting for its paused or restarting ingestor",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Items {
                    count: 1,
                    unit: crate::BufferLimitUnit::Frames,
                    detail: "frame per connection",
                },
                overflow: BufferOverflow::CloseSession,
            },
        },
        DeclaredBuffer {
            name: BufferName::new("waiting_frame"),
            owner: crate::BufferOwner::Connection,
            counting: BufferCounting::WithHolder,
            holds: "a data frame under MODE NO ACK waiting for its restarting ingestor",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Items {
                    count: 1,
                    unit: crate::BufferLimitUnit::Frames,
                    detail: "frame per connection",
                },
                overflow: BufferOverflow::Backpressure,
            },
        },
        DeclaredBuffer {
            name: BufferName::new("next_message"),
            owner: crate::BufferOwner::Connection,
            counting: BufferCounting::WithHolder,
            holds: "a message read as the previous frame enters the graph",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Items {
                    count: 1,
                    unit: crate::BufferLimitUnit::Messages,
                    detail: "message per connection",
                },
                overflow: BufferOverflow::Backpressure,
            },
        },
    ],
    waits: &[
        DeclaredWait {
            wait: "the upgrade request head",
            bound: WaitBound::NodeSetting {
                setting: "public-listener-http1-request-head-timeout",
                expiry: "closes the connection without an answer",
            },
        },
        DeclaredWait {
            wait: "the signaling handshake",
            bound: WaitBound::Clause("the signaling protocol's TIMEOUT"),
        },
        DeclaredWait {
            wait: "reading the next frame",
            bound: WaitBound::NodeSetting {
                setting: "public-listener-io-idle-timeout",
                expiry: "closes that session after no read or write byte progress",
            },
        },
        DeclaredWait {
            wait: "graph acknowledgement under MODE ACK",
            bound: WaitBound::Clause(
                "ACK TIMEOUT from complete frame arrival, client disconnect, or intake ending",
            ),
        },
        DeclaredWait {
            wait: "a data frame under MODE NO ACK for its restarting ingestor",
            bound: WaitBound::Clause("the ingestor's next run, or intake ending"),
        },
    ],
    driver_limits: &[],
};

/// The text or binary kind of one data frame of a WebSockets connection.
const WEBSOCKETS_CONNECTION_METADATA: IngestorMetadataDeclaration =
    IngestorMetadataDeclaration::new(&[IngestorMetadataField::new(
        "frame_type",
        IngestorMetadataType::String,
    )]);

impl IngestorDeclaration for WebsocketsConnectionIngestor {
    const CAPABILITIES: IngestorEntityCapabilities = IngestorEntityCapabilities {
        external_partitions: crate::IngestorExternalPartitions::None,
        events: crate::DeclaredEvents::NONE,
        instancing: crate::IngestorInstancingCapability::Single,
        headers: Some(HeaderModel::lowercase(HeaderLayout::RepeatsByName)),
        metadata: WEBSOCKETS_CONNECTION_METADATA,
        payload: crate::IngestorPayloadDeclaration::BYTES,
        host: IngestorHostPolicy {
            execution: IngestorExecution::ScheduledNode,
            drive: IngestorDrive::Reads {
                flush: IntakeFlush::EachIntake,
            },
            resolver: NodeResolverUse::Required,
        },
        reference: IngestorReferenceKind::Client(ConnectorKind::Websockets),
        position_class: PositionClass::None,
        acknowledgement_confirmation: AcknowledgementConfirmation::None,
        delivery: &[DeclaredDelivery::NO_ACK],
        // Both keep reading: stopping reads would starve ping/pong and disconnect the peer.
        quiesce: &[DeclaredQuiesce::BUFFER, DeclaredQuiesce::DROP],
        // The server sends frames over a connection it owns, whenever it chooses.
        rate_limit: crate::RateLimitDeclaration::SkipOnly {
            pause_refusal: crate::RateLimitPauseRefusal::ServerPushesWithoutKeeping,
        },
        locator: None,
        options: &[OptionDeclaration {
            keywords: "HEADERS",
            presence: OptionPresence::Optional { default: None },
            form: OptionForm::Value {
                value: OptionValue::Clause,
                example: "HEADERS { 'authorization' = 'Bearer token' }",
            },
        }],
        bounds: WEBSOCKETS_CONNECTION_BOUNDS,
    };

    /// What the server's answers to a connection mean: its refusal of the upgrade, a failure of TLS
    /// with it, and its close of the connection.
    const EXTERNAL_OUTCOMES: &'static [ExternalOutcomeDeclaration] = outcomes::CONNECTION_OUTCOMES;
}

impl IngestorEntityBody for WebsocketsConnectionIngestor {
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
pub enum WebsocketsIngestMode {
    NoAck,
}

impl WebsocketsIngestMode {
    pub const fn acknowledgement(&self) -> IngestAcknowledgement<'_> {
        match self {
            Self::NoAck => IngestAcknowledgement::Unacknowledged,
        }
    }
}

/// One `WEBSOCKETS ENDPOINT` this cluster serves, whose messages are the payloads. Every
/// node of the cluster serves it.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct WebsocketsEndpointIngestor {
    pub endpoint: EndpointName,
    pub mode: EndpointIngestMode,
    pub quiesce: IngestQuiesceMode,
}

/// The text or binary kind of one data frame, the address of the peer that opened its connection and
/// the path the connection's upgrade request named.
const WEBSOCKETS_ENDPOINT_METADATA: IngestorMetadataDeclaration =
    IngestorMetadataDeclaration::new(&[
        IngestorMetadataField::new("frame_type", IngestorMetadataType::String),
        IngestorMetadataField::new("remote_addr", IngestorMetadataType::String),
        IngestorMetadataField::new("path", IngestorMetadataType::String),
        IngestorMetadataField::new("remote_ip", IngestorMetadataType::String),
    ]);

impl IngestorDeclaration for WebsocketsEndpointIngestor {
    const CAPABILITIES: IngestorEntityCapabilities = IngestorEntityCapabilities {
        external_partitions: crate::IngestorExternalPartitions::None,
        events: crate::DeclaredEvents::NONE,
        instancing: crate::IngestorInstancingCapability::Single,
        // The opening HTTP upgrade request's fields, as the server's header map keeps them: names in
        // lowercase, every value of a repeated field together under its name.
        headers: Some(HeaderModel::lowercase(HeaderLayout::RepeatsByName)),
        metadata: WEBSOCKETS_ENDPOINT_METADATA,
        payload: crate::IngestorPayloadDeclaration::BYTES,
        host: IngestorHostPolicy {
            execution: IngestorExecution::EveryNode,
            drive: IngestorDrive::Requests,
            resolver: NodeResolverUse::Unused,
        },
        reference: IngestorReferenceKind::Endpoint(EndpointType::Websockets),
        position_class: PositionClass::None,
        acknowledgement_confirmation: AcknowledgementConfirmation::None,
        delivery: &[DeclaredDelivery::NO_ACK, DeclaredDelivery::ACK_REQUEST],
        quiesce: &[
            DeclaredQuiesce::REJECT,
            DeclaredQuiesce::ENDPOINT_BUFFER_IMMEDIATE,
            DeclaredQuiesce::ACKNOWLEDGED_ENDPOINT_BUFFER_AFTER_RESUME,
        ],
        // Clients send frames over their connections whenever they choose.
        rate_limit: crate::RateLimitDeclaration::Unheld,
        locator: None,
        options: &[],
        bounds: WEBSOCKETS_ENDPOINT_BOUNDS,
    };
}

impl IngestorEntityBody for WebsocketsEndpointIngestor {
    fn reference(&self) -> IngestorReference<'_> {
        IngestorReference::Endpoint(&self.endpoint)
    }

    fn quiesce(&self) -> &IngestQuiesceMode {
        &self.quiesce
    }

    fn quiesce_mut(&mut self) -> &mut IngestQuiesceMode {
        &mut self.quiesce
    }

    fn acknowledgement(&self) -> IngestAcknowledgement<'_> {
        self.mode.acknowledgement()
    }
}

/// One change an `ALTER WEBSOCKETS CONNECTION INGESTOR` writes to the body of the ingestor it
/// changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum WebsocketsConnectionIngestorChange {
    /// `SET HEADERS { … }`.
    Headers(Vec<WebsocketsUpgradeHeader>),
    /// `DROP HEADERS`: the upgrade request sends no header of its own.
    DropHeaders,
    /// `SET MODE <mode>`.
    Mode(WebsocketsIngestMode),
}

impl crate::IngestorEntityChange for WebsocketsConnectionIngestorChange {
    type Entity = WebsocketsConnectionIngestor;

    fn apply_to(
        &self,
        entity: &mut WebsocketsConnectionIngestor,
    ) -> error_stack::Result<(), crate::AlterIngestorError> {
        match self {
            Self::Headers(headers) => entity.headers = headers.clone(),
            Self::DropHeaders => {
                if entity.headers.is_empty() {
                    return Err(error_stack::Report::new(
                        crate::AlterIngestorError::OptionNotWritten {
                            kind:
                                <WebsocketsConnectionIngestor as crate::IngestorEntityModel>::KIND,
                            option: "HEADERS",
                        },
                    ));
                }
                entity.headers.clear();
            }
            Self::Mode(mode) => entity.mode = mode.clone(),
        }
        Ok(())
    }

    fn to_canonical_plexus(&self) -> error_stack::Result<String, crate::CanonicalPlexusError> {
        let text = match self {
            Self::Headers(headers) => format!(
                "SET HEADERS {}",
                crate::canonical::upgrade_headers_to_plexus(headers)
            ),
            Self::DropHeaders => "DROP HEADERS".to_owned(),
            Self::Mode(mode) => {
                format!("SET MODE {}", mode.acknowledgement().to_canonical_plexus())
            }
        };
        Ok(text)
    }
}

/// One change an `ALTER WEBSOCKETS ENDPOINT INGESTOR` writes to the body of the ingestor it
/// changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum WebsocketsEndpointIngestorChange {
    /// `SET MODE <mode>`.
    Mode(EndpointIngestMode),
}

impl crate::IngestorEntityChange for WebsocketsEndpointIngestorChange {
    type Entity = WebsocketsEndpointIngestor;

    fn apply_to(
        &self,
        entity: &mut WebsocketsEndpointIngestor,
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
    connector Websockets = "WEBSOCKETS";
    /// What a WebSockets ingestor reads.
    pub enum WebsocketsIngestor;
    /// The alterations of the ingestors that read a WebSockets entity.
    pub enum WebsocketsIngestorAlteration;
    /// The entities a WebSockets ingestor reads.
    pub enum WebsocketsIngestorEntity {
        Connection(WebsocketsConnectionIngestor => WebsocketsConnectionIngestorChange) = "CONNECTION", "WebSocket client";
        Endpoint(WebsocketsEndpointIngestor => WebsocketsEndpointIngestorChange) = "ENDPOINT", "WebSocket endpoint";
    }
}
