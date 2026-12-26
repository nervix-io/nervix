//! Driver-free declaration of the names the Syslog connector defines.
//!
//! Layer: connector declarations.
//! - **Owns.** The Syslog client `CONFIG` keys, transport and framing choices, readers and
//!   defaults exposed through [`ConnectorDeclarations`].
//! - **Depends on.** [`nervix_connector_declarations`] and `strum` derives.
//! - **Must not know.** Sockets, TLS file reading, Models, registry decisions or runtime listeners
//!   and collectors.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "owns the driver-free Syslog connector declarations"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::connector(
        declaration,
        reason = "declares the names the Syslog connector defines without sockets or TLS"
    )
)]

use std::str::FromStr as _;

use nervix_connector_declarations::{
    ClientConfigBlock, ClientConfigEntity, ClientConfigFile, ClientConfigKey, ClientConfigReaders,
    ClientConfigSchema, ClientConfigValue, ConnectorClientDeclaration, ConnectorDeclarations,
    ConnectorDefinedNames, ConnectorKind, EmitterEntityKind, IngestorEntityKind,
    SyslogEmitterEntity, SyslogIngestorEntity,
};
use strum::VariantNames as _;

/// The transport a client's `protocol` key selects.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::EnumString, strum::VariantNames)]
#[strum(serialize_all = "lowercase")]
pub enum SyslogProtocol {
    Udp,
    Tcp,
    Tls,
}

impl SyslogProtocol {
    #[cfg_attr(
        nervix_lint,
        nervix::error_boundary(
            outcome,
            reason = "a protocol outside the declared choices is the declaration's refusal, which \
                      validation reports with the key"
        )
    )]
    pub fn of_choice(value: &str) -> Result<Self, strum::ParseError> {
        Self::from_str(value)
    }
}

/// How a stream carries its frames, which `framing` selects: RFC 6587 octet counting, or
/// non-transparent framing, in which a trailer byte ends each frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::EnumString, strum::VariantNames)]
#[strum(serialize_all = "kebab-case")]
pub enum SyslogFraming {
    OctetCounting,
    NonTransparent,
}

impl SyslogFraming {
    #[cfg_attr(
        nervix_lint,
        nervix::error_boundary(
            outcome,
            reason = "a framing outside the declared choices is the declaration's refusal, which \
                      validation reports with the key"
        )
    )]
    pub fn of_choice(value: &str) -> Result<Self, strum::ParseError> {
        Self::from_str(value)
    }
}

/// The choices `protocol` declares.
pub const SYSLOG_PROTOCOLS: &[&str] = SyslogProtocol::VARIANTS;
/// The choices `framing` declares.
pub const SYSLOG_FRAMINGS: &[&str] = SyslogFraming::VARIANTS;
/// The protocols a TLS file or a TLS listener's handshake deadline means something over.
pub const TLS_PROTOCOL: &[&str] = &["tls"];
/// The protocols that carry a byte stream, which alone have framing and idle connections.
pub const STREAM_PROTOCOLS: &[&str] = &["tcp", "tls"];

pub const LISTENER_CONFIG_ENTITY: ClientConfigEntity =
    ClientConfigEntity::Ingestor(IngestorEntityKind::Syslog(SyslogIngestorEntity::Listener));
pub const COLLECTOR_CONFIG_ENTITY: ClientConfigEntity =
    ClientConfigEntity::Emitter(EmitterEntityKind::Syslog(SyslogEmitterEntity::Collector));

const LISTENER: ClientConfigReaders = ClientConfigReaders::Only(&[LISTENER_CONFIG_ENTITY]);
const COLLECTOR: ClientConfigReaders = ClientConfigReaders::Only(&[COLLECTOR_CONFIG_ENTITY]);

pub const ADDR: ClientConfigKey = ClientConfigKey::required("addr", ClientConfigValue::HostPort);
pub const CONNECT_TIMEOUT: ClientConfigKey = ClientConfigKey::CONNECT_TIMEOUT;
pub const FRAMING: ClientConfigKey =
    ClientConfigKey::optional("framing", ClientConfigValue::Choice(SYSLOG_FRAMINGS))
        .only_for_choice(PROTOCOL.name, STREAM_PROTOCOLS);
pub const IDLE_TIMEOUT: ClientConfigKey = ClientConfigKey::IDLE_TIMEOUT
    .only_for_choice(PROTOCOL.name, STREAM_PROTOCOLS)
    .in_block(ClientConfigBlock::Ingestor, LISTENER);
pub const MAX_CONNECTIONS: ClientConfigKey =
    ClientConfigKey::required("max_connections", ClientConfigValue::PositiveInteger)
        .only_for_choice(PROTOCOL.name, STREAM_PROTOCOLS)
        .in_block(ClientConfigBlock::Ingestor, LISTENER);
pub const MAX_MESSAGE_SIZE: ClientConfigKey = ClientConfigKey::defaulted(
    "max_message_size",
    ClientConfigValue::PositiveInteger,
    "131072",
)
.in_block(ClientConfigBlock::Ingestor, LISTENER);
pub const PROTOCOL: ClientConfigKey =
    ClientConfigKey::required("protocol", ClientConfigValue::Choice(SYSLOG_PROTOCOLS));
pub const TIMEOUT: ClientConfigKey =
    ClientConfigKey::TIMEOUT.in_block(ClientConfigBlock::Emitter, COLLECTOR);
pub const TLS_CA: ClientConfigKey = ClientConfigKey::TLS_CA
    .only_for_choice(PROTOCOL.name, TLS_PROTOCOL)
    .in_block(ClientConfigBlock::Emitter, COLLECTOR);
pub const TLS_CERT: ClientConfigKey =
    ClientConfigKey::TLS_CERT.only_for_choice(PROTOCOL.name, TLS_PROTOCOL);
pub const TLS_CLIENT_CA: ClientConfigKey = ClientConfigKey::optional(
    "tls_client_ca_file",
    ClientConfigValue::File(ClientConfigFile::CertificateAuthority),
)
.only_for_choice(PROTOCOL.name, TLS_PROTOCOL)
.in_block(ClientConfigBlock::Ingestor, LISTENER);
pub const TLS_KEY: ClientConfigKey =
    ClientConfigKey::TLS_KEY.only_for_choice(PROTOCOL.name, TLS_PROTOCOL);

/// The Syslog client configuration schema, shared by validation, completion, inspection and the
/// Syslog connector itself.
pub const CLIENT_CONFIG: ClientConfigSchema = ClientConfigSchema::new(
    &[
        ADDR,
        CONNECT_TIMEOUT,
        FRAMING,
        IDLE_TIMEOUT,
        MAX_CONNECTIONS,
        MAX_MESSAGE_SIZE,
        PROTOCOL,
        TIMEOUT,
        TLS_CA,
        TLS_CERT,
        TLS_CLIENT_CA,
        TLS_KEY,
    ],
    &[],
    &[],
);

/// The unified name declaration of the Syslog connector.
pub struct SyslogDeclarations;

impl ConnectorDeclarations for SyslogDeclarations {
    const DEFINED_NAMES: ConnectorDefinedNames = ConnectorDefinedNames {
        connector: ConnectorKind::Syslog,
        clients: &[ConnectorClientDeclaration {
            connector: ConnectorKind::Syslog,
            schema: CLIENT_CONFIG,
            constraints: &[],
        }],
        properties: &[],
        values: &[],
    };
}
