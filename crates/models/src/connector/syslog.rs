//! The syslog connector's vocabulary.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The syslog client Model, the listener ingestor Model with its delivery mode, the
//!   collector emitter Model, and what each entity declares.
//!   Client declarations also own public configuration keys, types, confidentiality and the side
//!   that reads each key, what each side reads from them, and the frame limits both sides of the
//!   wire share.
//! - **Depends on.** The shared ingestor and emitter declarations and the names a body references.
//! - **Must not know.** How Syslog frames are decoded or encoded, how a listener is bound or how
//!   a collector is written to.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use error_stack::Report;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use self::client::{
    PROTOCOL_KEY, STREAM_PROTOCOLS, SYSLOG_FRAMINGS, SYSLOG_PROTOCOLS, TLS_PROTOCOL,
    validate_listener_client_config,
};
pub use self::client::{
    SyslogCollectorClient, SyslogCollectorTransport, SyslogFraming, SyslogListenerClient,
    SyslogListenerTls, SyslogListenerTransport, validate_syslog_client_config,
};
use super::{
    bounds::{
        BufferBound, BufferCapacity, BufferOverflow, DEFAULT_CONNECT_TIMEOUT, DeadlineKey,
        DeclaredBounds, DeclaredBuffer, DeclaredWait, OmittedDeadline, WaitBound,
    },
    configured_client::configured_client,
    entity_union::{connector_emitters, connector_ingestors},
};
use crate::{
    AcknowledgementConfirmation, ClientConfigEntry, ClientConfigSchemaError, ClientName,
    ConnectorKind, DeclaredDelivery, DeclaredQuiesce, EmitterBatchLegality, EmitterBodyForm,
    EmitterClientReference, EmitterDeclaration, EmitterEntityBody, EmitterEntityCapabilities,
    EmitterReference, EmitterReferenceKind, ExternalAnswers, IngestAcknowledgement,
    IngestQuiesceMode, IngestorDeclaration, IngestorDrive, IngestorEntityBody,
    IngestorEntityCapabilities, IngestorExecution, IngestorHostPolicy, IngestorMetadataDeclaration,
    IngestorMetadataField, IngestorMetadataType, IngestorReference, IngestorReferenceKind,
    IntakeFlush, NodeResolverUse, PositionClass,
};

mod client;

configured_client!(Syslog: unpooled, config CLIENT_CONFIG, CreateClientSyslog => SyslogConfigEntry);

/// The current keys this connector reads, shared by validation, completion and inspection.
///
/// A listener binds `addr` and a collector sends to it. Only a listener bounds what it admits with
/// `max_message_size`, the TCP and TLS connections it holds with the `max_connections` its stream
/// protocols require, and its idle connections with `idle_timeout_ms`, and verifies client
/// certificates against `tls_client_ca_file`; only a collector bounds its writes with `timeout_ms`
/// and trusts a server through `tls_ca_file`. Both sides hold a stream to the `framing` it names and
/// present the TLS identity in `tls_cert_file` and `tls_key_file`. A key the protocol has no use for
/// is refused with the client; the `client` module holds what one side demands of the rest.
const CLIENT_CONFIG: crate::ClientConfigSchema = {
    use crate::{
        ClientConfigBlock::{Emitter, Ingestor},
        ClientConfigFile as F, ClientConfigKey as K, ClientConfigReaders, ClientConfigSchema,
        ClientConfigValue as V,
    };
    const LISTENER: ClientConfigReaders = ClientConfigReaders::Only(&[LISTENER_CONFIG_ENTITY]);
    const COLLECTOR: ClientConfigReaders = ClientConfigReaders::Only(&[COLLECTOR_CONFIG_ENTITY]);
    ClientConfigSchema::new(
        &[
            K::required("addr", V::HostPort),
            K::CONNECT_TIMEOUT,
            K::optional("framing", V::Choice(SYSLOG_FRAMINGS))
                .only_for_choice("protocol", STREAM_PROTOCOLS),
            K::IDLE_TIMEOUT
                .only_for_choice("protocol", STREAM_PROTOCOLS)
                .in_block(Ingestor, LISTENER),
            K::required("max_connections", V::PositiveInteger)
                .only_for_choice("protocol", STREAM_PROTOCOLS)
                .in_block(Ingestor, LISTENER),
            K::defaulted("max_message_size", V::PositiveInteger, "131072")
                .in_block(Ingestor, LISTENER),
            K::required("protocol", V::Choice(SYSLOG_PROTOCOLS)),
            K::TIMEOUT.in_block(Emitter, COLLECTOR),
            K::TLS_CA
                .only_for_choice("protocol", TLS_PROTOCOL)
                .in_block(Emitter, COLLECTOR),
            K::TLS_CERT.only_for_choice("protocol", TLS_PROTOCOL),
            K::optional("tls_client_ca_file", V::File(F::CertificateAuthority))
                .only_for_choice("protocol", TLS_PROTOCOL)
                .in_block(Ingestor, LISTENER),
            K::TLS_KEY.only_for_choice("protocol", TLS_PROTOCOL),
        ],
        &[],
        &[],
    )
};

const LISTENER_CONFIG_ENTITY: crate::ClientConfigEntity = crate::ClientConfigEntity::Ingestor(
    crate::IngestorEntityKind::Syslog(SyslogIngestorEntity::Listener),
);
const COLLECTOR_CONFIG_ENTITY: crate::ClientConfigEntity = crate::ClientConfigEntity::Emitter(
    crate::EmitterEntityKind::Syslog(SyslogEmitterEntity::Collector),
);

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "RFC 791 bounds an IPv4 datagram's total length at 65,535 bytes"
    )
)]
const IPV4_DATAGRAM_BYTES: u64 = 65_535;

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "RFC 791 fixes an IPv4 header without options at 20 bytes"
    )
)]
const IPV4_HEADER_BYTES: u64 = 20;

#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "RFC 768 fixes the UDP header at 8 bytes")
)]
const UDP_HEADER_BYTES: u64 = 8;

/// The most decimal digits in an RFC 6587 octet count that either side reads or writes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the syslog chapter limits an octet count to ten decimal digits, which a \
                  collector writes and a listener reads"
    )
)]
const OCTET_COUNT_DIGITS: usize = 10;

/// The frames both sides of a syslog transport carry: a collector writes only a payload that fits
/// one, and a listener decodes no frame larger than its octet count admits.
pub const SYSLOG_FRAME_LIMITS: SyslogFrameLimits = SyslogFrameLimits::new(
    IPV4_DATAGRAM_BYTES - IPV4_HEADER_BYTES - UDP_HEADER_BYTES,
    OCTET_COUNT_DIGITS,
    b'\n',
);

/// The largest syslog frames, declared once for both sides of the wire.
///
/// A UDP datagram carries one message (RFC 5426). A TCP or TLS frame begins with its payload's
/// octet count (RFC 6587, RFC 5425), or under non-transparent framing ends at a trailer byte its
/// payload therefore cannot carry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SyslogFrameLimits {
    datagram_payload: u64,
    octet_count_digits: usize,
    octet_count_prefix: usize,
    largest_octet_count: u64,
    non_transparent_trailer: u8,
}

impl SyslogFrameLimits {
    /// Fails constant evaluation when `octet_count_digits` decimal digits outgrow a 64-bit count.
    const fn new(
        datagram_payload: u64,
        octet_count_digits: usize,
        non_transparent_trailer: u8,
    ) -> Self {
        let mut largest_octet_count: u64 = 0;
        let mut digits = 0;
        while digits < octet_count_digits {
            largest_octet_count = match largest_octet_count.checked_mul(10) {
                Some(shifted) => match shifted.checked_add(9) {
                    Some(count) => count,
                    None => panic!("an octet count's digits must fit a 64-bit count"),
                },
                None => panic!("an octet count's digits must fit a 64-bit count"),
            };
            digits += 1;
        }
        // The space that ends an octet count follows its digits.
        let octet_count_prefix = match octet_count_digits.checked_add(1) {
            Some(prefix) => prefix,
            None => panic!("an octet count and its space must fit a usize"),
        };
        Self {
            datagram_payload,
            octet_count_digits,
            octet_count_prefix,
            largest_octet_count,
            non_transparent_trailer,
        }
    }

    /// The most payload bytes one UDP datagram carries: an IPv4 datagram less its IPv4 and UDP
    /// headers, which a collector applies whichever address family its target resolves to.
    pub const fn datagram_payload(self) -> u64 {
        self.datagram_payload
    }

    /// The most decimal digits an octet count has.
    pub const fn octet_count_digits(self) -> usize {
        self.octet_count_digits
    }

    /// The most bytes an octet count and the space after it occupy before a frame's payload.
    pub const fn octet_count_prefix(self) -> usize {
        self.octet_count_prefix
    }

    /// The largest octet count those digits write, which is the most payload bytes one
    /// octet-counted frame carries.
    pub const fn largest_octet_count(self) -> u64 {
        self.largest_octet_count
    }

    /// The byte that ends a non-transparent frame.
    pub const fn non_transparent_trailer(self) -> u8 {
        self.non_transparent_trailer
    }
}

/// The listener a syslog client's configuration binds, which every node of the cluster serves.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct SyslogListenerIngestor {
    pub client: ClientName,
    pub mode: SyslogIngestMode,
    /// The `RATE LIMIT` clauses the body writes after its delivery mode, in order.
    pub rate_limits: crate::RateLimits,
    pub quiesce: IngestQuiesceMode,
}

/// What the connector of a SYSLOG LISTENER holds and how long it waits.
const SYSLOG_LISTENER_BOUNDS: DeclaredBounds = DeclaredBounds {
    buffers: &[
        DeclaredBuffer {
            holds: "UDP datagrams admitted after a fixed 65,535-byte receive scratch buffer",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Setting("max_message_size"),
                overflow: BufferOverflow::DropAndCount,
            },
        },
        DeclaredBuffer {
            holds: "TCP and TLS connections the listener holds; one beyond the ceiling is \
                    accepted and closed at once",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Setting("max_connections"),
                overflow: BufferOverflow::RefuseRequest,
            },
        },
        DeclaredBuffer {
            holds: "TCP and TLS frame assembly (max_message_size + 11 bytes per connection, \
                    across at most max_connections connections)",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Setting("max_message_size"),
                overflow: BufferOverflow::CloseSession,
            },
        },
        DeclaredBuffer {
            holds: "completed TCP and TLS frames waiting for the intake queue (one frame per \
                    connection, at most max_message_size bytes, across at most max_connections \
                    connections)",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Setting("max_message_size"),
                overflow: BufferOverflow::Backpressure,
            },
        },
        DeclaredBuffer {
            holds: "frames read from TCP and TLS connections",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::NodeSetting("syslog-intake-queue-capacity"),
                overflow: BufferOverflow::Backpressure,
            },
        },
    ],
    waits: &[
        DeclaredWait {
            wait: "the TLS handshake of an accepted connection",
            bound: WaitBound::Key {
                key: DeadlineKey::ConnectTimeout,
                omitted: OmittedDeadline::Default(DEFAULT_CONNECT_TIMEOUT),
            },
        },
        DeclaredWait {
            wait: "reading a connection",
            bound: WaitBound::Key {
                key: DeadlineKey::IdleTimeout,
                omitted: OmittedDeadline::Unbounded,
            },
        },
    ],
    driver_limits: &[
        "Datagrams wait in the kernel's UDP receive buffer, which drops what does not fit.",
    ],
};

/// What the connector of a SYSLOG COLLECTOR holds and how long it waits.
const SYSLOG_COLLECTOR_BOUNDS: DeclaredBounds = DeclaredBounds {
    buffers: &[],
    waits: &[
        DeclaredWait {
            wait: "connection: name resolution, address attempts and TLS",
            bound: WaitBound::Key {
                key: DeadlineKey::ConnectTimeout,
                omitted: OmittedDeadline::Default(DEFAULT_CONNECT_TIMEOUT),
            },
        },
        DeclaredWait {
            wait: "writing and flushing a frame",
            bound: WaitBound::Key {
                key: DeadlineKey::Timeout,
                omitted: OmittedDeadline::Unbounded,
            },
        },
    ],
    driver_limits: &[],
};

/// Where a SYSLOG COLLECTOR's write can break partway. Over TCP and TLS it streams the frames of a
/// batch one after another on one connection, and its server answers none of them, so a connection
/// that breaks after part of a batch was written leaves the fate of the frames it wrote unknown.
/// Over UDP each frame is a datagram the socket sends whole or not at all, so no write breaks
/// partway.
const SYSLOG_COLLECTOR_LOST_IN_FLIGHT: crate::LostInFlightDeclaration =
    crate::LostInFlightDeclaration::Partial(crate::PartialTransfers {
        unit: crate::TransferUnit::StreamedFrames,
        modes: &[crate::EmitterPublishingModeKind::NoAck],
        transports: crate::LostInFlightTransports::Choice {
            key: PROTOCOL_KEY,
            choices: STREAM_PROTOCOLS,
        },
    });

/// The peer, transport and verified TLS client subject of a received Syslog frame.
const SYSLOG_LISTENER_METADATA: IngestorMetadataDeclaration = IngestorMetadataDeclaration::new(&[
    IngestorMetadataField::new("peer_addr", IngestorMetadataType::String),
    IngestorMetadataField::new("transport", IngestorMetadataType::String),
    IngestorMetadataField::new("tls_peer", IngestorMetadataType::String),
    IngestorMetadataField::new("remote_ip", IngestorMetadataType::String),
]);

impl IngestorDeclaration for SyslogListenerIngestor {
    const EXTERNAL_ANSWERS: ExternalAnswers = ExternalAnswers::None;

    const CAPABILITIES: IngestorEntityCapabilities = IngestorEntityCapabilities {
        external_partitions: crate::IngestorExternalPartitions::None,
        events: crate::DeclaredEvents::NONE,
        instancing: crate::IngestorInstancingCapability::Single,
        headers: None,
        metadata: SYSLOG_LISTENER_METADATA,
        payload: crate::IngestorPayloadDeclaration::BYTES,
        host: IngestorHostPolicy {
            execution: IngestorExecution::EveryNode,
            drive: IngestorDrive::Reads {
                flush: IntakeFlush::WithIngestGroup,
            },
            // It binds a listener and dials nothing.
            resolver: NodeResolverUse::Unused,
        },
        reference: IngestorReferenceKind::Client(ConnectorKind::Syslog),
        position_class: PositionClass::None,
        acknowledgement_confirmation: AcknowledgementConfirmation::None,
        delivery: &[DeclaredDelivery::NO_ACK],
        quiesce: &[
            DeclaredQuiesce::SUSPEND,
            DeclaredQuiesce::BUFFER,
            DeclaredQuiesce::DROP,
        ],
        // The listener's loop waits as it does for a full intake: TCP and TLS senders wait once its
        // bounded frame queue is full, and UDP datagrams wait in the kernel's receive buffer, which
        // drops what exceeds it.
        rate_limit: crate::RateLimitDeclaration::SkipOnly {
            pause_refusal: crate::RateLimitPauseRefusal::ReadCannotReturn,
        },
        locator: None,
        options: &[],
        bounds: SYSLOG_LISTENER_BOUNDS,
    };
}

impl IngestorEntityBody for SyslogListenerIngestor {
    fn reference(&self) -> IngestorReference<'_> {
        IngestorReference::Client(&self.client)
    }

    fn validate_client_config(
        &self,
        config: &[ClientConfigEntry],
    ) -> Result<(), Report<ClientConfigSchemaError>> {
        validate_listener_client_config(config)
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

/// How a listener's messages are delivered. Syslog senders expect no acknowledgement, so none
/// waits on one.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum SyslogIngestMode {
    NoAck,
}

impl SyslogIngestMode {
    pub const fn acknowledgement(&self) -> IngestAcknowledgement<'_> {
        match self {
            Self::NoAck => IngestAcknowledgement::Unacknowledged,
        }
    }
}

/// One change an `ALTER SYSLOG LISTENER INGESTOR` writes to the body of the ingestor it changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum SyslogListenerIngestorChange {
    /// `SET MODE <mode>`.
    Mode(SyslogIngestMode),
}

impl crate::IngestorEntityChange for SyslogListenerIngestorChange {
    type Entity = SyslogListenerIngestor;

    fn apply_to(
        &self,
        entity: &mut SyslogListenerIngestor,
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
    connector Syslog = "SYSLOG";
    /// What a syslog ingestor reads.
    pub enum SyslogIngestor;
    /// The alterations of the ingestors that read a syslog entity.
    pub enum SyslogListenerIngestorAlteration;
    /// The entities a syslog ingestor reads.
    pub enum SyslogIngestorEntity {
        Listener(SyslogListenerIngestor => SyslogListenerIngestorChange) = "LISTENER", "Syslog";
    }
}

/// The collector a syslog client's configuration addresses.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct SyslogCollectorEmitter {
    pub mode: SyslogCollectorPublishingMode,
    pub client: ClientName,
}

impl EmitterDeclaration for SyslogCollectorEmitter {
    const EXTERNAL_ANSWERS: ExternalAnswers = ExternalAnswers::None;

    const CAPABILITIES: EmitterEntityCapabilities = EmitterEntityCapabilities {
        events: crate::DeclaredEvents::NONE,
        instancing: crate::EmitterInstancingCapability::Instances,
        headers: None,
        reference: EmitterReferenceKind::Client(ConnectorKind::Syslog),
        body: EmitterBodyForm::Codec,
        payload: super::EmitterPayloadFormat::Codec,
        batch: EmitterBatchLegality::Optional { maximum: None },
        requires_batch_transformation: false,
        publishing_modes: SyslogCollectorPublishingMode::KINDS,
        lost_in_flight: SYSLOG_COLLECTOR_LOST_IN_FLIGHT,
        locator: None,
        options: &[],
        envelope: &[],
        properties: &[],
        external_code: None,
        bounds: SYSLOG_COLLECTOR_BOUNDS,
    };
}

impl EmitterEntityBody for SyslogCollectorEmitter {
    fn reference(&self) -> EmitterReference<'_> {
        EmitterReference::Client(EmitterClientReference {
            client: &self.client,
            connector: ConnectorKind::Syslog,
        })
    }

    fn client_mut(&mut self) -> Option<&mut ClientName> {
        Some(&mut self.client)
    }
}

/// One change an `ALTER SYSLOG COLLECTOR EMITTER` writes to the body of the emitter it changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum SyslogCollectorEmitterChange {
    /// `SET MODE <mode>`.
    Mode(SyslogCollectorPublishingMode),
}

impl crate::EmitterEntityChange for SyslogCollectorEmitterChange {
    type Entity = SyslogCollectorEmitter;

    fn apply_to(
        &self,
        entity: &mut SyslogCollectorEmitter,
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
    connector Syslog = "SYSLOG";
    /// What a syslog emitter writes.
    pub enum SyslogEmitter;
    /// A publishing-policy change for one of this connector's emitter entities.
    pub enum SyslogCollectorEmitterMode;
    /// One change to the body of one of this connector's emitter entities.
    pub enum SyslogEmitterChange;
    /// The entities a syslog emitter writes.
    pub enum SyslogEmitterEntity {
        Collector(SyslogCollectorEmitter, SyslogCollectorPublishingMode, SyslogCollectorEmitterChange) = "COLLECTOR";
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "qualifies the Syslog declarations' external answers, transport bounds, key \
                  readers and frame limits"
    )
)]
mod tests {
    //! Layer: test harness.
    //! - **Owns.** What each entity declares about its peer's answers, the listener's admission,
    //!   retention and overflow contract, the side that reads each client key and the frame limits.
    //! - **Depends on.** The Syslog vocabulary and shared buffer declarations.
    //! - **Must not know.** Socket I/O, frame decoding or host execution.

    use meticulous::OptionExt as _;
    use rstest::rstest;

    use super::*;
    use crate::{ClientConfigBlock, CreateClientSyslog};

    #[test]
    fn listener_declares_that_its_peers_send_no_record_answers() {
        assert_eq!(
            SyslogListenerIngestor::EXTERNAL_ANSWERS,
            ExternalAnswers::None
        );
        assert!(SyslogListenerIngestor::EXTERNAL_OUTCOMES.is_empty());
    }

    #[test]
    fn collector_declares_that_its_peer_sends_no_record_answers() {
        assert_eq!(
            SyslogCollectorEmitter::EXTERNAL_ANSWERS,
            ExternalAnswers::None
        );
        assert!(SyslogCollectorEmitter::EXTERNAL_OUTCOMES.is_empty());
        assert_eq!(SyslogCollectorEmitter::CAPABILITIES.external_code, None);
    }

    #[test]
    fn client_declares_which_side_reads_each_key() {
        let readers: Vec<(&str, ClientConfigBlock)> = CreateClientSyslog::<u64>::DECLARATION
            .config
            .keys()
            .iter()
            .map(|key| (key.name, key.block))
            .collect();
        assert_eq!(
            readers,
            vec![
                ("addr", ClientConfigBlock::Global),
                ("connect_timeout_ms", ClientConfigBlock::Global),
                ("framing", ClientConfigBlock::Global),
                ("idle_timeout_ms", ClientConfigBlock::Ingestor),
                ("max_connections", ClientConfigBlock::Ingestor),
                ("max_message_size", ClientConfigBlock::Ingestor),
                ("protocol", ClientConfigBlock::Global),
                ("timeout_ms", ClientConfigBlock::Emitter),
                ("tls_ca_file", ClientConfigBlock::Emitter),
                ("tls_cert_file", ClientConfigBlock::Global),
                ("tls_client_ca_file", ClientConfigBlock::Ingestor),
                ("tls_key_file", ClientConfigBlock::Global),
            ]
        );
    }

    #[test]
    fn frame_limits_bound_datagrams_octet_counts_and_non_transparent_payloads() {
        assert_eq!(SYSLOG_FRAME_LIMITS.datagram_payload(), 65_507);
        assert_eq!(SYSLOG_FRAME_LIMITS.octet_count_digits(), 10);
        assert_eq!(SYSLOG_FRAME_LIMITS.octet_count_prefix(), 11);
        assert_eq!(SYSLOG_FRAME_LIMITS.largest_octet_count(), 9_999_999_999);
        assert_eq!(SYSLOG_FRAME_LIMITS.non_transparent_trailer(), b'\n');

        // The largest count is the largest the declared digits write: one more needs a digit more.
        let largest = SYSLOG_FRAME_LIMITS.largest_octet_count();
        let beyond = largest
            .checked_add(1)
            .assured("ten digits are far below a 64-bit count");
        assert_eq!(
            largest.to_string().len(),
            SYSLOG_FRAME_LIMITS.octet_count_digits()
        );
        assert_eq!(
            beyond.to_string().len(),
            SYSLOG_FRAME_LIMITS
                .octet_count_digits()
                .checked_add(1)
                .assured("ten digits and one more fit a usize")
        );
    }

    #[rstest]
    #[case(1, 9)]
    #[case(3, 999)]
    #[case(10, 9_999_999_999)]
    #[case(19, 9_999_999_999_999_999_999)]
    fn frame_limits_derive_the_largest_count_and_its_prefix_from_the_digits(
        #[case] digits: usize,
        #[case] largest: u64,
    ) {
        let limits = SyslogFrameLimits::new(65_507, digits, b'\n');
        assert_eq!(limits.largest_octet_count(), largest);
        assert_eq!(
            limits.octet_count_prefix(),
            digits
                .checked_add(1)
                .assured("a case's digits are far below usize::MAX")
        );
    }

    #[test]
    #[should_panic(expected = "an octet count's digits must fit a 64-bit count")]
    fn frame_limits_refuse_more_digits_than_a_64_bit_count_holds() {
        SyslogFrameLimits::new(65_507, 20, b'\n');
    }

    #[test]
    fn listener_declares_datagram_admission_and_all_stream_buffers_in_transport_order() {
        let buffers = SyslogListenerIngestor::CAPABILITIES.bounds.buffers;
        let bounds: Vec<BufferBound> = buffers.iter().map(|buffer| buffer.bound).collect();
        assert_eq!(
            bounds,
            vec![
                BufferBound::Bounded {
                    capacity: BufferCapacity::Setting("max_message_size"),
                    overflow: BufferOverflow::DropAndCount,
                },
                BufferBound::Bounded {
                    capacity: BufferCapacity::Setting("max_connections"),
                    overflow: BufferOverflow::RefuseRequest,
                },
                BufferBound::Bounded {
                    capacity: BufferCapacity::Setting("max_message_size"),
                    overflow: BufferOverflow::CloseSession,
                },
                BufferBound::Bounded {
                    capacity: BufferCapacity::Setting("max_message_size"),
                    overflow: BufferOverflow::Backpressure,
                },
                BufferBound::Bounded {
                    capacity: BufferCapacity::NodeSetting("syslog-intake-queue-capacity"),
                    overflow: BufferOverflow::Backpressure,
                },
            ]
        );
        assert!(
            buffers[2]
                .holds
                .contains("max_message_size + 11 bytes per connection")
        );
        assert!(buffers[3].holds.contains("one frame per connection"));
        for stream in &buffers[2..4] {
            assert!(stream.holds.contains("at most max_connections connections"));
        }
    }
}

super::publishing::emitter_modes! {
    pub enum SyslogCollectorPublishingMode {
        NoAck { retry_policy: crate::EmitterRetryPolicy } => NoAck,
    }
}
