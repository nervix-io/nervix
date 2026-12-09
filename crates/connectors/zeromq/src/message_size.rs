//! The largest message every socket of a ZeroMQ client admits from a peer.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Reading the client's `max_message_size` into the driver's socket options, and
//!   refusing a size that no socket could honor.
//! - **Depends on.** The connector contract's configuration lookup and the ZeroMQ driver's socket
//!   options.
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

use error_stack::{Report, ResultExt as _};
use nervix_connector::client_config_value;
use nervix_models::{ClientConfigEntry, ConnectorKind};
use thiserror::Error;
use zeromq::SocketOptions;

/// The client key that limits every message a peer sends to one of the client's sockets.
pub(crate) const MAX_MESSAGE_SIZE: &str = "max_message_size";

/// Why a client's `max_message_size` cannot limit its sockets.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ZeroMqMessageSizeError {
    /// The client names no `max_message_size`; the cause beneath names the connector and key.
    #[error("the client sets no 'max_message_size'")]
    Missing,
    /// The value is no positive whole number of bytes; the parser's cause stays beneath.
    #[error("'max_message_size' must be a positive whole number of bytes")]
    NotPositive,
    /// The value exceeds what one allocation can hold, so no socket could honor it.
    #[error("'max_message_size' must be at most {maximum} bytes, the most one allocation holds")]
    AboveAllocationLimit { maximum: usize },
}

/// The largest message, in bytes, that every socket of a client admits from a peer. The driver
/// counts the bytes of all of a message's frames and a fixed overhead for each frame, and refuses
/// a frame that would take its message past this size before it reserves anything for the frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ZeroMqMessageSize(NonZeroUsize);

impl ZeroMqMessageSize {
    /// Reads the client's `max_message_size`, which a ZeroMQ client requires.
    pub(crate) fn from_config(
        config: &[ClientConfigEntry],
    ) -> error_stack::Result<Self, ZeroMqMessageSizeError> {
        let value = client_config_value(config, MAX_MESSAGE_SIZE, ConnectorKind::ZeroMq)
            .change_context(ZeroMqMessageSizeError::Missing)?;
        let size = value
            .parse::<NonZeroUsize>()
            .change_context(ZeroMqMessageSizeError::NotPositive)?;
        // Rust allocates at most isize::MAX bytes at once, so a larger limit admits frames whose
        // reservation fails.
        let maximum = isize::MAX.cast_unsigned();
        if size.get() > maximum {
            return Err(Report::new(ZeroMqMessageSizeError::AboveAllocationLimit {
                maximum,
            }));
        }
        Ok(Self(size))
    }

    /// The driver's options for one socket, which hold every frame its peers send, from the
    /// opening handshake on, to this size.
    pub(crate) fn socket_options(self) -> SocketOptions {
        let mut options = SocketOptions::default();
        options.max_message_size(self.0.get());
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

    fn config(value: Option<&str>) -> Vec<ClientConfigEntry> {
        let mut config = vec![ClientConfigEntry {
            key: "addr".to_string(),
            value: "tcp://127.0.0.1:5555".to_string(),
        }];
        if let Some(value) = value {
            config.push(ClientConfigEntry {
                key: MAX_MESSAGE_SIZE.to_string(),
                value: value.to_string(),
            });
        }
        config
    }

    #[test]
    fn a_positive_size_within_one_allocation_limits_the_sockets() {
        let largest = isize::MAX.cast_unsigned().to_string();
        for value in ["1", "1024", "16777216", largest.as_str()] {
            let size = ZeroMqMessageSize::from_config(&config(Some(value)))
                .assured("a positive size within one allocation is a valid limit");
            assert_eq!(size.0.get().to_string(), value);
        }
    }

    #[test]
    fn a_missing_size_names_the_required_key() {
        let refusal = ZeroMqMessageSize::from_config(&config(None))
            .expect_err("a ZeroMQ client requires max_message_size");
        assert_eq!(refusal.current_context(), &ZeroMqMessageSizeError::Missing);
        assert!(
            format!("{refusal:?}").contains("missing ZEROMQ client config key 'max_message_size'"),
            "the cause names the missing key: {refusal:?}"
        );
    }

    #[test]
    fn zero_and_non_numbers_are_no_size() {
        for value in ["0", "-1", "1.5", "16MiB", ""] {
            let refusal = ZeroMqMessageSize::from_config(&config(Some(value)))
                .expect_err("only a positive whole number of bytes limits a message");
            assert_eq!(
                refusal.current_context(),
                &ZeroMqMessageSizeError::NotPositive
            );
            assert!(refusal.contains::<std::num::ParseIntError>());
        }
    }

    #[test]
    fn a_size_beyond_one_allocation_is_refused() {
        let beyond = isize::MAX
            .cast_unsigned()
            .checked_add(1)
            .assured("isize::MAX is below usize::MAX");
        let refusal = ZeroMqMessageSize::from_config(&config(Some(&beyond.to_string())))
            .expect_err("no frame of more than isize::MAX bytes can be reserved");
        assert_eq!(
            refusal.current_context(),
            &ZeroMqMessageSizeError::AboveAllocationLimit {
                maximum: isize::MAX.cast_unsigned()
            }
        );
    }
}
