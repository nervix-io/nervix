//! What each side of a SYSLOG client reads from its configuration.
//!
//! Layer: vocabulary.
//! - **Owns.** The transport and framing a client selects, the address each side uses, the largest
//!   message a listener admits and the TLS files each side names, read once from rendered entries,
//!   and the rules that join a key to its side and its transport beyond what the key declarations
//!   state.
//! - **Depends on.** The client key declaration and the client address.
//! - **Must not know.** Name resolution, sockets, how TLS files are loaded or how frames are written.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::{
    net::SocketAddr,
    num::{NonZeroU32, NonZeroUsize},
    path::PathBuf,
};

use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector_syslog_declarations::{
    ADDR, CLIENT_CONFIG, COLLECTOR_CONFIG_ENTITY, CONNECT_TIMEOUT, FRAMING, LISTENER_CONFIG_ENTITY,
    MAX_CONNECTIONS, MAX_MESSAGE_SIZE, PROTOCOL, SyslogFraming, SyslogProtocol, TLS_CERT,
    TLS_CLIENT_CA, TLS_KEY, TLS_PROTOCOL,
};

use crate::{
    ClientConfigBlock, ClientConfigEntry, ClientConfigKey, ClientConfigReader,
    ClientConfigSchemaError, HostPort,
};

/// What a listener's `addr` must be, so that binding it asks no resolver.
const LITERAL_ADDRESS: &str = "literal IP address and port";
/// The framing RFC 5425 fixes for TLS.
const TLS_FRAMING: &str = "octet-counting over tls";

/// The TLS files a listener's client names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyslogListenerTls {
    pub cert_file: PathBuf,
    pub key_file: PathBuf,
    /// The authority a client certificate must chain to. Without it the listener requests none.
    pub client_ca_file: Option<PathBuf>,
}

/// The transport a listener serves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SyslogListenerTransport {
    Udp,
    /// `framing` holds every connection to the framing it names. Without it, each frame's first
    /// byte states its own framing.
    Tcp {
        framing: Option<SyslogFraming>,
        max_connections: NonZeroU32,
    },
    /// RFC 5425 fixes octet counting.
    Tls {
        files: SyslogListenerTls,
        max_connections: NonZeroU32,
    },
}

impl SyslogListenerTransport {
    /// The framing every frame of a stream keeps to. Without one, each frame's first byte states
    /// its own framing. A datagram has no framing to keep.
    pub const fn stream_framing(&self) -> Option<SyslogFraming> {
        match self {
            Self::Udp => None,
            Self::Tcp { framing, .. } => *framing,
            Self::Tls { .. } => Some(SyslogFraming::OctetCounting),
        }
    }

    /// The most connections a stream listener holds at once: its client's `max_connections`. A
    /// datagram listener holds no connection.
    pub const fn max_connections(&self) -> Option<NonZeroU32> {
        match self {
            Self::Udp => None,
            Self::Tcp {
                max_connections, ..
            }
            | Self::Tls {
                max_connections, ..
            } => Some(*max_connections),
        }
    }
}

/// What a SYSLOG listener reads from its client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyslogListenerClient {
    /// The socket address every node binds.
    pub bind: SocketAddr,
    pub max_message_size: NonZeroUsize,
    pub transport: SyslogListenerTransport,
}

/// The transport a collector writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyslogCollectorTransport {
    Udp,
    Tcp {
        framing: SyslogFraming,
    },
    /// RFC 5425 fixes octet counting.
    Tls,
}

/// What a SYSLOG collector reads from its client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyslogCollectorClient {
    /// Where the collector sends, which the node's resolver resolves when it is a name.
    pub target: HostPort,
    pub transport: SyslogCollectorTransport,
}

/// A client's entries read through its declared schema.
struct SyslogEntries<'a> {
    reader: ClientConfigReader<'a>,
}

impl<'a> SyslogEntries<'a> {
    fn of(config: &'a [ClientConfigEntry]) -> Self {
        Self {
            reader: ClientConfigReader::new(crate::ConnectorKind::Syslog, CLIENT_CONFIG, config),
        }
    }

    fn has(&self, key: &ClientConfigKey) -> bool {
        self.reader.has(key)
    }

    /// The value of `key`, unless it still holds a template. A value that holds one is judged once
    /// it is rendered.
    fn rendered(&self, key: &ClientConfigKey) -> Option<&'a str> {
        let value = self.reader.optional(key)?;
        if value.contains("{{") {
            return None;
        }
        Some(value)
    }

    /// The transport the client selects, when `protocol` is rendered and one of its choices. The
    /// declaration owns the refusal of any other value.
    fn protocol(&self) -> Option<SyslogProtocol> {
        let protocol = self.rendered(&PROTOCOL)?;
        SyslogProtocol::of_choice(protocol).ok()
    }

    /// The framing the client selects, when `framing` is rendered and one of its choices.
    fn framing(&self) -> Option<SyslogFraming> {
        let framing = self.rendered(&FRAMING)?;
        SyslogFraming::of_choice(framing).ok()
    }

    /// RFC 5425 leaves TLS one framing, whichever side reads the client.
    fn validate_framing(&self) -> Result<(), Report<ClientConfigSchemaError>> {
        let refused = self.protocol() == Some(SyslogProtocol::Tls)
            && self.framing() == Some(SyslogFraming::NonTransparent);
        if refused {
            return Err(Report::new(ClientConfigSchemaError::InvalidValue {
                key: FRAMING.name.to_string(),
                expected: TLS_FRAMING,
            }));
        }
        Ok(())
    }

    /// What a listener demands beyond the keys its side reads: an address it binds without a
    /// resolver, the identity a TLS listener presents, and a handshake for `connect_timeout_ms`
    /// to bound, since a listener opens no connection of its own.
    fn validate_listener(&self) -> Result<(), Report<ClientConfigSchemaError>> {
        self.validate_framing()?;
        if let Some(address) = self.rendered(&ADDR) {
            Self::literal_address(address)?;
        }
        match self.protocol() {
            Some(SyslogProtocol::Tls) => {
                for key in [&TLS_CERT, &TLS_KEY] {
                    if !self.has(key) {
                        return Err(Report::new(ClientConfigSchemaError::MissingRequired {
                            key: key.name,
                        }));
                    }
                }
            }
            Some(SyslogProtocol::Udp | SyslogProtocol::Tcp) if self.has(&CONNECT_TIMEOUT) => {
                return Err(Report::new(ClientConfigSchemaError::EntityChoice {
                    key: CONNECT_TIMEOUT.name,
                    block: ClientConfigBlock::Global,
                    selector: PROTOCOL.name,
                    choices: TLS_PROTOCOL,
                }));
            }
            Some(SyslogProtocol::Udp | SyslogProtocol::Tcp) | None => {}
        }
        Ok(())
    }

    fn literal_address(address: &str) -> Result<SocketAddr, Report<ClientConfigSchemaError>> {
        let refusal = || ClientConfigSchemaError::InvalidValue {
            key: ADDR.name.to_string(),
            expected: LITERAL_ADDRESS,
        };
        let address = HostPort::parse(address).change_context_lazy(refusal)?;
        match address.socket_addr() {
            Some(address) => Ok(address),
            None => Err(Report::new(refusal())),
        }
    }

    /// The value of a required key that rendered entries always hold.
    fn required(&self, key: &ClientConfigKey) -> &'a str {
        self.reader
            .required(key)
            .verified("validate_rendered refused entries without a required key")
    }

    fn file(&self, key: &ClientConfigKey) -> Option<PathBuf> {
        let value = self.reader.optional(key)?;
        Some(PathBuf::from(value))
    }

    /// The connection ceiling the declaration requires for a listener using a stream protocol.
    fn max_connections(&self) -> Result<NonZeroU32, Report<ClientConfigSchemaError>> {
        let connections = self
            .reader
            .optional(&MAX_CONNECTIONS)
            .verified("the binding requires max_connections of a stream listener's client");
        connections.parse::<NonZeroU32>().change_context_lazy(|| {
            ClientConfigSchemaError::InvalidValue {
                key: MAX_CONNECTIONS.name.to_string(),
                expected: "positive integer of at most 4294967295",
            }
        })
    }

    /// The largest message a listener admits: the key, or the default its declaration states.
    fn max_message_size(&self) -> Result<NonZeroUsize, Report<ClientConfigSchemaError>> {
        let size = self.reader.defaulted(&MAX_MESSAGE_SIZE);
        size.parse::<NonZeroUsize>()
            .change_context_lazy(|| ClientConfigSchemaError::InvalidValue {
                key: MAX_MESSAGE_SIZE.name.to_string(),
                expected: "positive integer that fits this node's address space",
            })
    }
}

impl SyslogListenerClient {
    /// Reads a rendered client for a listener, refusing whatever a listener cannot use.
    pub fn read(config: &[ClientConfigEntry]) -> Result<Self, Report<ClientConfigSchemaError>> {
        CLIENT_CONFIG.validate_rendered(config)?;
        CLIENT_CONFIG.validate_entity_readers(config, LISTENER_CONFIG_ENTITY)?;
        let entries = SyslogEntries::of(config);
        entries.validate_listener()?;
        CLIENT_CONFIG.validate_entity_requirements(config, LISTENER_CONFIG_ENTITY)?;
        let protocol = entries
            .protocol()
            .verified("validate_rendered held the required protocol to its declared choices");
        let transport = match protocol {
            SyslogProtocol::Udp => SyslogListenerTransport::Udp,
            SyslogProtocol::Tcp => SyslogListenerTransport::Tcp {
                framing: entries.framing(),
                max_connections: entries.max_connections()?,
            },
            SyslogProtocol::Tls => SyslogListenerTransport::Tls {
                files: SyslogListenerTls {
                    cert_file: entries
                        .file(&TLS_CERT)
                        .verified("validate_listener requires a TLS listener's certificate"),
                    key_file: entries
                        .file(&TLS_KEY)
                        .verified("validate_listener requires a TLS listener's key"),
                    client_ca_file: entries.file(&TLS_CLIENT_CA),
                },
                max_connections: entries.max_connections()?,
            },
        };
        Ok(Self {
            bind: SyslogEntries::literal_address(entries.required(&ADDR))?,
            max_message_size: entries.max_message_size()?,
            transport,
        })
    }
}

impl SyslogCollectorClient {
    /// Reads a rendered client for a collector, refusing whatever a collector cannot use.
    pub fn read(config: &[ClientConfigEntry]) -> Result<Self, Report<ClientConfigSchemaError>> {
        CLIENT_CONFIG.validate_rendered(config)?;
        CLIENT_CONFIG.validate_entity_readers(config, COLLECTOR_CONFIG_ENTITY)?;
        let entries = SyslogEntries::of(config);
        entries.validate_framing()?;
        let protocol = entries
            .protocol()
            .verified("validate_rendered held the required protocol to its declared choices");
        let transport = match protocol {
            SyslogProtocol::Udp => SyslogCollectorTransport::Udp,
            SyslogProtocol::Tcp => {
                let framing = entries.framing();
                SyslogCollectorTransport::Tcp {
                    framing: framing.unwrap_or(SyslogFraming::OctetCounting),
                }
            }
            SyslogProtocol::Tls => SyslogCollectorTransport::Tls,
        };
        let target = HostPort::parse(entries.required(&ADDR))
            .verified("validate_rendered held addr to its declared host:port value");
        Ok(Self { target, transport })
    }
}

/// Refuses what no side of a SYSLOG client can use, whichever entity binds it.
pub fn validate_syslog_client_config(
    config: &[ClientConfigEntry],
) -> Result<(), Report<ClientConfigSchemaError>> {
    SyslogEntries::of(config).validate_framing()
}

/// Refuses what a listener cannot use beyond the keys its side reads. A value that holds a template
/// is judged when the listener starts.
pub(super) fn validate_listener_client_config(
    config: &[ClientConfigEntry],
) -> Result<(), Report<ClientConfigSchemaError>> {
    SyslogEntries::of(config).validate_listener()
}

#[cfg(test)]
#[path = "client_tests.rs"]
mod tests;
