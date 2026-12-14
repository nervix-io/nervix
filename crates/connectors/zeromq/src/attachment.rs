//! How a ZeroMQ client's socket meets its peers, and the driver's options it opens with.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Reading the client's `bind` and `max_connections` into a listening or a connecting
//!   socket, and the driver's options for one socket: its connection limit, the client's
//!   `max_message_size` and the fixed send mark of one message.
//! - **Depends on.** The connector contract's configuration lookup, the client's message size and
//!   the ZeroMQ driver's socket options.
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

use std::num::NonZeroUsize;

use error_stack::ResultExt as _;
use nervix_connector::{client_config_value, optional_bool_client_config_value};
use nervix_models::{ClientConfigEntry, ConnectorKind};
use thiserror::Error;
use zeromq::SocketOptions;

use crate::message_size::ZeroMqMessageSize;

/// The client key whose `true` makes the client's sockets listen for their peers.
pub(crate) const BIND: &str = "bind";

/// The client key that limits how many connections a listening socket holds.
pub(crate) const MAX_CONNECTIONS: &str = "max_connections";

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

/// Why a client's `bind` or `max_connections` cannot set up its sockets.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ZeroMqAttachmentError {
    /// `bind` is no Boolean; the parser's cause stays beneath.
    #[error("'bind' must be true or false")]
    Bind,
    /// A listening client names no `max_connections`; the cause beneath names the connector and
    /// key.
    #[error("a listening client sets no 'max_connections'")]
    MissingMaxConnections,
    /// The value is no positive whole number of connections this machine can count.
    #[error("'max_connections' must be a positive whole number of at most {maximum}")]
    MaxConnections { maximum: usize },
}

impl ZeroMqAttachmentError {
    /// The client key whose value the refusal is about.
    pub(crate) fn key(&self) -> &'static str {
        match self {
            Self::Bind => BIND,
            Self::MissingMaxConnections | Self::MaxConnections { .. } => MAX_CONNECTIONS,
        }
    }
}

/// How a ZeroMQ client's socket meets its peers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ZeroMqAttachment {
    /// The socket binds the client's address and holds at most `max_connections` connections from
    /// the peers that connect to it. One beyond them is accepted and closed at once, before any
    /// byte is exchanged, and its peer connects again by its own rules.
    Listen { max_connections: NonZeroUsize },
    /// The socket connects to the one peer at the client's address.
    Connect,
}

impl ZeroMqAttachment {
    /// Reads the client's `bind`, and the `max_connections` a listening client requires.
    pub(crate) fn from_config(
        config: &[ClientConfigEntry],
    ) -> error_stack::Result<Self, ZeroMqAttachmentError> {
        let bind = optional_bool_client_config_value(config, BIND)
            .change_context(ZeroMqAttachmentError::Bind)?;
        match bind {
            Some(true) => {}
            Some(false) | None => return Ok(Self::Connect),
        }
        let value = client_config_value(config, MAX_CONNECTIONS, ConnectorKind::ZeroMq)
            .change_context(ZeroMqAttachmentError::MissingMaxConnections)?;
        let max_connections = value.parse::<NonZeroUsize>().change_context(
            ZeroMqAttachmentError::MaxConnections {
                maximum: usize::MAX,
            },
        )?;
        Ok(Self::Listen { max_connections })
    }

    /// The driver's options for one socket that meets its peers this way and admits messages of
    /// at most `message_size` from them.
    pub(crate) fn socket_options(self, message_size: ZeroMqMessageSize) -> SocketOptions {
        let mut options = message_size.socket_options();
        options.send_high_water_mark(ONE_MESSAGE_AT_A_TIME);
        match self {
            Self::Listen { max_connections } => {
                options.max_connections(max_connections.get());
            }
            Self::Connect => {}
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
    use meticulous::{OptionExt as _, ResultExt as _};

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

    #[test]
    fn a_client_that_binds_listens_for_at_most_its_max_connections() {
        for bind in ["true", "TRUE", "True"] {
            let attachment =
                ZeroMqAttachment::from_config(&config(&[(BIND, bind), (MAX_CONNECTIONS, "16")]))
                    .assured("a listening client states its connection limit");
            assert_eq!(
                attachment,
                ZeroMqAttachment::Listen {
                    max_connections: NonZeroUsize::new(16).assured("16 is positive"),
                }
            );
        }
    }

    #[test]
    fn a_client_that_does_not_bind_connects() {
        for values in [vec![], vec![(BIND, "false")], vec![(BIND, "FALSE")]] {
            assert_eq!(
                ZeroMqAttachment::from_config(&config(&values))
                    .assured("a connecting client needs no connection limit"),
                ZeroMqAttachment::Connect
            );
        }
    }

    #[test]
    fn a_listening_client_without_max_connections_names_the_key() {
        let refusal = ZeroMqAttachment::from_config(&config(&[(BIND, "true")]))
            .expect_err("a listening client states its connection limit");
        assert_eq!(
            refusal.current_context(),
            &ZeroMqAttachmentError::MissingMaxConnections
        );
        assert_eq!(refusal.current_context().key(), MAX_CONNECTIONS);
        assert!(
            format!("{refusal:?}").contains("missing ZEROMQ client config key 'max_connections'"),
            "the cause names the missing key: {refusal:?}"
        );
    }

    #[test]
    fn zero_and_non_numbers_are_no_connection_limit() {
        for value in ["0", "-1", "1.5", "many", ""] {
            let refusal =
                ZeroMqAttachment::from_config(&config(&[(BIND, "true"), (MAX_CONNECTIONS, value)]))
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
        let refusal = ZeroMqAttachment::from_config(&config(&[(BIND, "yes")]))
            .expect_err("bind is true or false");
        assert_eq!(refusal.current_context(), &ZeroMqAttachmentError::Bind);
        assert_eq!(refusal.current_context().key(), BIND);
    }
}
