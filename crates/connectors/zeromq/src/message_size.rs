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
use nervix_connector::{ClientConfigReader, ClientConfigReaderExt as _};
use nervix_connector_zeromq_declarations::MAX_MESSAGE_SIZE;
use thiserror::Error;
use zeromq::SocketOptions;

/// Why a client's `max_message_size` cannot limit its sockets.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ZeroMqMessageSizeError {
    /// The client names no `max_message_size`; the cause beneath names the connector and key.
    #[error("the client sets no '{key}'", key = MAX_MESSAGE_SIZE.name)]
    Missing,
    /// The value is no positive whole number of bytes; the parser's cause stays beneath.
    #[error("'{key}' must be a positive whole number of bytes", key = MAX_MESSAGE_SIZE.name)]
    NotPositive,
    /// The value exceeds what one allocation can hold, so no socket could honor it.
    #[error(
        "'{key}' must be at most {maximum} bytes, the most one allocation holds",
        key = MAX_MESSAGE_SIZE.name
    )]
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
        reader: ClientConfigReader<'_>,
    ) -> error_stack::Result<Self, ZeroMqMessageSizeError> {
        let value = reader
            .required_config(&MAX_MESSAGE_SIZE)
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
    use nervix_connector_zeromq_declarations::ZeroMqDeclarations;
    use nervix_models::ClientConfigEntry;

    use super::*;

    fn config(value: Option<&str>) -> Vec<ClientConfigEntry> {
        let mut config = vec![ClientConfigEntry {
            key: "addr".to_string(),
            value: "tcp://127.0.0.1:5555".to_string(),
        }];
        if let Some(value) = value {
            config.push(ClientConfigEntry {
                key: MAX_MESSAGE_SIZE.name.to_string(),
                value: value.to_string(),
            });
        }
        config
    }

    fn reader(entries: &[ClientConfigEntry]) -> ClientConfigReader<'_> {
        ClientConfigReader::for_connector::<ZeroMqDeclarations>(entries)
    }

    #[test]
    fn a_positive_size_within_one_allocation_limits_the_sockets() {
        let largest = isize::MAX.cast_unsigned().to_string();
        for value in ["1", "1024", "16777216", largest.as_str()] {
            let entries = config(Some(value));
            let size = ZeroMqMessageSize::from_config(reader(&entries))
                .assured("a positive size within one allocation is a valid limit");
            assert_eq!(size.0.get().to_string(), value);
        }
    }

    #[test]
    fn a_missing_size_names_the_required_key() {
        let entries = config(None);
        let refusal = ZeroMqMessageSize::from_config(reader(&entries))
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
            let entries = config(Some(value));
            let refusal = ZeroMqMessageSize::from_config(reader(&entries))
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
        let entries = config(Some(&beyond.to_string()));
        let refusal = ZeroMqMessageSize::from_config(reader(&entries))
            .expect_err("no frame of more than isize::MAX bytes can be reserved");
        assert_eq!(
            refusal.current_context(),
            &ZeroMqMessageSizeError::AboveAllocationLimit {
                maximum: isize::MAX.cast_unsigned()
            }
        );
    }
}
