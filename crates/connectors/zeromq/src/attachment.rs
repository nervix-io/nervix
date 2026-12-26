//! How a ZeroMQ client's socket meets its peers, and the driver's options it opens with.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Reading the client's `bind`, `max_connections` and `handshake_timeout_ms` into a
//!   listening or a connecting socket, and the driver's options for one socket: its connection
//!   limit and the deadline of each accepted peer's handshake, the node's accept retry delay, the
//!   client's `max_message_size` and the fixed send mark of one message.
//! - **Depends on.** The connector contract's configuration lookup and deadline reader, the
//!   client's message size and the ZeroMQ driver's socket options.
//! - **Must not know.** Socket addresses, hosts, Models or graph execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "the host supplies a validated connector plan")
)]

use std::{num::NonZeroUsize, time::Duration};

use error_stack::{Report, ResultExt as _};
use nervix_connector::{
    ClientConfigKey, ClientConfigReader, ClientConfigReaderExt as _, ConfiguredDeadline,
};
use nervix_connector_zeromq_declarations::{BIND, MAX_CONNECTIONS};
use thiserror::Error;
use zeromq::SocketOptions;

use crate::message_size::ZeroMqMessageSize;

/// The driver's send high-water mark of every socket, in bytes. Every send on a client's socket
/// waits until the driver has written it: the greeting and `READY` of a handshake, and each record
/// the emitter publishes. A connection therefore holds one message at a time, and a mark of one
/// byte says so: the driver queues a message only for a connection that holds none.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "every send on a ZeroMQ client's socket waits until the driver has written it, \
                  so a connection holds one message at a time, and a mark of one byte queues a \
                  message only for a connection that holds none"
    )
)]
const ONE_MESSAGE_AT_A_TIME: usize = 1;

/// Why a client's `bind`, `max_connections` or `handshake_timeout_ms` cannot set up its sockets.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ZeroMqAttachmentError {
    /// `bind` is no Boolean; the parser's cause stays beneath.
    #[error("'{key}' must be true or false", key = BIND.name)]
    Bind,
    /// A listening client names no `max_connections`; the cause beneath names the connector and
    /// key.
    #[error("a listening client sets no '{key}'", key = MAX_CONNECTIONS.name)]
    MissingMaxConnections,
    /// The value is no positive whole number of connections this machine can count.
    #[error("'{key}' must be a positive whole number of at most {maximum}", key = MAX_CONNECTIONS.name)]
    MaxConnections { maximum: usize },
    /// A listening client names no `handshake_timeout_ms`.
    #[error("a listening client sets no '{key}'", key = ClientConfigKey::HANDSHAKE_TIMEOUT.name)]
    MissingHandshakeTimeout,
    /// The value breaks the deadline rule every client deadline follows; the cause beneath names
    /// the key.
    #[error(
        "'{key}' must be a positive whole number of milliseconds",
        key = ClientConfigKey::HANDSHAKE_TIMEOUT.name
    )]
    HandshakeTimeout,
}

impl ZeroMqAttachmentError {
    /// The client key whose value the refusal is about.
    pub(crate) fn key(&self) -> &'static str {
        match self {
            Self::Bind => BIND.name,
            Self::MissingMaxConnections | Self::MaxConnections { .. } => MAX_CONNECTIONS.name,
            Self::MissingHandshakeTimeout | Self::HandshakeTimeout => {
                ClientConfigKey::HANDSHAKE_TIMEOUT.name
            }
        }
    }
}

/// How a ZeroMQ client's socket meets its peers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ZeroMqAttachment {
    /// The socket binds the client's address and holds at most `max_connections` connections from
    /// the peers that connect to it. One beyond them is accepted and closed at once, before any
    /// byte is exchanged, and its peer connects again by its own rules. A peer has
    /// `handshake_timeout` from its accept to complete its ZMTP handshake: one that has not is
    /// closed then, which gives its place back.
    Listen {
        max_connections: NonZeroUsize,
        handshake_timeout: ConfiguredDeadline,
    },
    /// The socket connects to the one peer at the client's address.
    Connect,
}

impl ZeroMqAttachment {
    /// Reads the client's `bind`, and the `max_connections` and `handshake_timeout_ms` a listening
    /// client requires.
    pub(crate) fn from_config(
        reader: ClientConfigReader<'_>,
    ) -> error_stack::Result<Self, ZeroMqAttachmentError> {
        let bind = reader
            .optional_bool_config(&BIND)
            .change_context(ZeroMqAttachmentError::Bind)?;
        match bind {
            Some(true) => {}
            Some(false) | None => return Ok(Self::Connect),
        }
        let value = reader
            .required_config(&MAX_CONNECTIONS)
            .change_context(ZeroMqAttachmentError::MissingMaxConnections)?;
        let max_connections = value.parse::<NonZeroUsize>().change_context(
            ZeroMqAttachmentError::MaxConnections {
                maximum: usize::MAX,
            },
        )?;
        let handshake_timeout = ConfiguredDeadline::handshake(reader)
            .change_context(ZeroMqAttachmentError::HandshakeTimeout)?;
        let Some(handshake_timeout) = handshake_timeout else {
            return Err(Report::new(ZeroMqAttachmentError::MissingHandshakeTimeout));
        };
        Ok(Self::Listen {
            max_connections,
            handshake_timeout,
        })
    }

    /// The driver's options for one socket that meets its peers this way and admits messages of
    /// at most `message_size` from them. After an accept fails for a reason of its own, a
    /// listening socket waits `accept_retry_delay`, the node's, before it accepts again.
    pub(crate) fn socket_options(
        self,
        message_size: ZeroMqMessageSize,
        accept_retry_delay: Duration,
    ) -> SocketOptions {
        let mut options = message_size.socket_options();
        options.send_high_water_mark(ONE_MESSAGE_AT_A_TIME);
        options.accept_retry_delay(accept_retry_delay);
        match self {
            Self::Listen {
                max_connections,
                handshake_timeout,
            } => {
                options.max_connections(max_connections.get());
                options.handshake_timeout(handshake_timeout.bound());
            }
            // The driver bounds only the handshake of a peer the socket accepted, and a connecting
            // socket accepts none: what bounds its own connection is its owner's.
            Self::Connect => {
                options.no_handshake_timeout();
            }
        }
        options
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use meticulous::ResultExt as _;
    use nervix_connector_zeromq_declarations::ZeroMqDeclarations;
    use nervix_models::ClientConfigEntry;

    use super::*;

    fn config(values: &[(&str, &str)]) -> Vec<ClientConfigEntry> {
        values
            .iter()
            .map(|(key, value)| ClientConfigEntry {
                key: (*key).to_string(),
                value: (*value).to_string(),
            })
            .collect()
    }

    fn reader(entries: &[ClientConfigEntry]) -> ClientConfigReader<'_> {
        ClientConfigReader::for_connector::<ZeroMqDeclarations>(entries)
    }

    #[test]
    fn a_client_that_binds_listens_for_at_most_its_max_connections() {
        for bind in ["true", "TRUE", "True"] {
            let entries = config(&[
                (BIND.name, bind),
                (MAX_CONNECTIONS.name, "16"),
                (ClientConfigKey::HANDSHAKE_TIMEOUT.name, "2500"),
            ]);
            let attachment = ZeroMqAttachment::from_config(reader(&entries))
                .assured("a listening client states its connection limit and handshake deadline");
            let ZeroMqAttachment::Listen {
                max_connections,
                handshake_timeout,
            } = attachment
            else {
                panic!("a client that binds listens: {attachment:?}");
            };
            assert_eq!(max_connections.get(), 16);
            assert_eq!(handshake_timeout.key(), &ClientConfigKey::HANDSHAKE_TIMEOUT);
            assert_eq!(handshake_timeout.bound(), Duration::from_millis(2500));
        }
    }

    #[test]
    fn a_listening_client_without_handshake_timeout_ms_names_the_key() {
        let entries = config(&[(BIND.name, "true"), (MAX_CONNECTIONS.name, "16")]);
        let refusal = ZeroMqAttachment::from_config(reader(&entries))
            .expect_err("a listening client states how long its peers have to greet it");
        assert_eq!(
            refusal.current_context(),
            &ZeroMqAttachmentError::MissingHandshakeTimeout
        );
        assert_eq!(
            refusal.current_context().key(),
            ClientConfigKey::HANDSHAKE_TIMEOUT.name
        );
        assert_eq!(
            refusal.current_context().to_string(),
            "a listening client sets no 'handshake_timeout_ms'"
        );
    }

    #[test]
    fn a_handshake_timeout_that_is_no_client_deadline_names_its_key() {
        for value in ["0", "-1", "1.5", "5s", ""] {
            let entries = config(&[
                (BIND.name, "true"),
                (MAX_CONNECTIONS.name, "16"),
                (ClientConfigKey::HANDSHAKE_TIMEOUT.name, value),
            ]);
            let refusal = ZeroMqAttachment::from_config(reader(&entries))
                .expect_err("the handshake deadline follows the client deadline rule");
            assert_eq!(
                refusal.current_context(),
                &ZeroMqAttachmentError::HandshakeTimeout
            );
            assert_eq!(
                refusal.current_context().key(),
                ClientConfigKey::HANDSHAKE_TIMEOUT.name
            );
            assert!(
                refusal.contains::<nervix_connector::ClientConfigError>(),
                "{value:?}: the deadline reader's cause stays beneath: {refusal:?}"
            );
        }
    }

    #[test]
    fn a_client_that_does_not_bind_connects() {
        for values in [
            vec![],
            vec![(BIND.name, "false")],
            vec![(BIND.name, "FALSE")],
        ] {
            let entries = config(&values);
            assert_eq!(
                ZeroMqAttachment::from_config(reader(&entries))
                    .assured("a connecting client needs no connection limit"),
                ZeroMqAttachment::Connect
            );
        }
    }

    #[test]
    fn a_listening_client_without_max_connections_names_the_key() {
        let entries = config(&[(BIND.name, "true")]);
        let refusal = ZeroMqAttachment::from_config(reader(&entries))
            .expect_err("a listening client states its connection limit");
        assert_eq!(
            refusal.current_context(),
            &ZeroMqAttachmentError::MissingMaxConnections
        );
        assert_eq!(refusal.current_context().key(), MAX_CONNECTIONS.name);
        assert!(
            format!("{refusal:?}").contains("missing ZEROMQ client config key 'max_connections'"),
            "the cause names the missing key: {refusal:?}"
        );
    }

    #[test]
    fn zero_and_non_numbers_are_no_connection_limit() {
        for value in ["0", "-1", "1.5", "many", ""] {
            let entries = config(&[
                (BIND.name, "true"),
                (MAX_CONNECTIONS.name, value),
                (ClientConfigKey::HANDSHAKE_TIMEOUT.name, "2500"),
            ]);
            let refusal = ZeroMqAttachment::from_config(reader(&entries))
                .expect_err("only a positive whole number limits connections");
            assert_eq!(
                refusal.current_context(),
                &ZeroMqAttachmentError::MaxConnections {
                    maximum: usize::MAX
                }
            );
            assert!(refusal.contains::<std::num::ParseIntError>());
        }
    }

    #[test]
    fn a_bind_that_is_no_boolean_names_its_key() {
        let entries = config(&[(BIND.name, "yes")]);
        let refusal =
            ZeroMqAttachment::from_config(reader(&entries)).expect_err("bind is true or false");
        assert_eq!(refusal.current_context(), &ZeroMqAttachmentError::Bind);
        assert_eq!(refusal.current_context().key(), BIND.name);
    }
}
