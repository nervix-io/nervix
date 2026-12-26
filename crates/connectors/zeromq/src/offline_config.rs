//! Network-free validation of a ZeroMQ client's socket configuration.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Endpoint, Boolean, connection-limit, handshake-deadline and message-size refusals
//!   with their complete typed causes.
//! - **Depends on.** The connector contract, configuration entries and the ZeroMQ driver.
//! - **Must not know.** Models, transaction admission, resource resolution or graph execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns ZeroMQ offline client configuration validation")
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "the host supplies the client's resolved entries")
)]

use error_stack::ResultExt as _;
use nervix_connector::{ClientConfigReader, ClientConfigReaderExt as _, OfflineClientConfigError};
use nervix_connector_zeromq_declarations::{ADDR, MAX_MESSAGE_SIZE, ZeroMqDeclarations};
use nervix_models::ClientConfigEntry;

use crate::{attachment::ZeroMqAttachment, message_size::ZeroMqMessageSize};

/// Check the endpoint with the same parser a socket uses, and whether the socket listens, its
/// connection limit, its peers' handshake deadline and the message size with the same readers its
/// sockets take them from, without opening or resolving anything.
pub fn validate_client_configuration(
    config: &[ClientConfigEntry],
) -> error_stack::Result<(), OfflineClientConfigError> {
    let reader = ClientConfigReader::for_connector::<ZeroMqDeclarations>(config);
    let address = reader
        .required_config(&ADDR)
        .change_context(OfflineClientConfigError::key(ADDR.name))?;
    address
        .parse::<zeromq::Endpoint>()
        .change_context(OfflineClientConfigError::key(ADDR.name))?;
    if let Err(refusal) = ZeroMqAttachment::from_config(reader) {
        let key = refusal.current_context().key();
        return Err(refusal.change_context(OfflineClientConfigError::key(key)));
    }
    ZeroMqMessageSize::from_config(reader)
        .map(|_| ())
        .change_context(OfflineClientConfigError::key(MAX_MESSAGE_SIZE.name))
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns offline ZeroMQ configuration evidence")
)]
mod tests {
    //! Layer: test harness.
    //! - **Owns.** Supported endpoints, strict Boolean values and cause-preserving refusals.
    //! - **Depends on.** The production configuration validator and its public error contract.
    //! - **Must not know.** Running sockets, hosts or graph execution.

    use meticulous::{OptionExt as _, ResultExt as _};

    use super::*;

    fn entries(address: &str, bind: Option<&str>) -> Vec<ClientConfigEntry> {
        let mut config = vec![
            ClientConfigEntry {
                key: "addr".to_string(),
                value: address.to_string(),
            },
            ClientConfigEntry {
                key: MAX_MESSAGE_SIZE.name.to_string(),
                value: "1024".to_string(),
            },
        ];
        if let Some(bind) = bind {
            config.push(ClientConfigEntry {
                key: "bind".to_string(),
                value: bind.to_string(),
            });
            // A listening client states how many connections its socket holds, and how long
            // each of its peers has for its handshake.
            if bind.eq_ignore_ascii_case("true") {
                config.push(ClientConfigEntry {
                    key: "max_connections".to_string(),
                    value: "16".to_string(),
                });
                config.push(ClientConfigEntry {
                    key: "handshake_timeout_ms".to_string(),
                    value: "5000".to_string(),
                });
            }
        }
        config
    }

    #[test]
    fn tcp_and_ipc_endpoints_need_no_running_peer() {
        for address in [
            "tcp://127.0.0.1:5555",
            "tcp://[::1]:5555",
            "tcp://broker.example.invalid:65535",
            "ipc:///tmp/nervix.sock",
            "ipc://relative.sock",
        ] {
            for bind in [
                None,
                Some("true"),
                Some("false"),
                Some("TRUE"),
                Some("False"),
            ] {
                validate_client_configuration(&entries(address, bind))
                    .assured("a supported endpoint and Boolean need no peer or name lookup");
            }
        }
    }

    #[test]
    fn endpoint_refusals_keep_the_driver_cause_and_name_the_key() {
        for address in [
            "127.0.0.1:5555",
            "http://127.0.0.1:5555",
            "tcp://127.0.0.1",
            "tcp://127.0.0.1:65536",
            "tcp://127.0.0.1:not-a-port",
            "ipc://",
        ] {
            let refusal = validate_client_configuration(&entries(address, None))
                .expect_err("the socket driver refuses this endpoint");
            assert!(matches!(
                refusal.current_context(),
                OfflineClientConfigError::InvalidKey { key } if key == "addr"
            ));
            assert!(refusal.contains::<<zeromq::Endpoint as std::str::FromStr>::Err>());
            assert_eq!(refusal.to_string(), "invalid client config key 'addr'");
        }
    }

    #[test]
    fn a_boolean_refusal_keeps_the_shared_parser_cause() {
        let refusal = validate_client_configuration(&entries("tcp://127.0.0.1:5555", Some("yes")))
            .expect_err("a Boolean accepts only true or false");
        assert!(matches!(
            refusal.current_context(),
            OfflineClientConfigError::InvalidKey { key } if key == "bind"
        ));
        assert!(refusal.contains::<nervix_connector::ClientConfigError>());
        assert_eq!(refusal.to_string(), "invalid client config key 'bind'");
    }

    #[test]
    fn a_connection_limit_no_listening_socket_can_take_is_refused_with_its_cause() {
        let mut missing = entries("tcp://127.0.0.1:5555", Some("true"));
        missing.retain(|entry| entry.key != "max_connections");
        let mut zero = entries("tcp://127.0.0.1:5555", Some("true"));
        for entry in &mut zero {
            if entry.key == "max_connections" {
                entry.value = "0".to_string();
            }
        }
        for (config, cause) in [
            (missing, crate::ZeroMqAttachmentError::MissingMaxConnections),
            (
                zero,
                crate::ZeroMqAttachmentError::MaxConnections {
                    maximum: usize::MAX,
                },
            ),
        ] {
            let refusal = validate_client_configuration(&config)
                .expect_err("a listening socket needs a connection limit it can hold");
            assert!(matches!(
                refusal.current_context(),
                OfflineClientConfigError::InvalidKey { key } if key == "max_connections"
            ));
            assert_eq!(
                refusal.downcast_ref::<crate::ZeroMqAttachmentError>(),
                Some(&cause)
            );
        }
    }

    #[test]
    fn a_handshake_deadline_a_listening_socket_cannot_take_is_refused_with_its_cause() {
        let mut missing = entries("tcp://127.0.0.1:5555", Some("true"));
        missing.retain(|entry| entry.key != "handshake_timeout_ms");
        let mut zero = entries("tcp://127.0.0.1:5555", Some("true"));
        for entry in &mut zero {
            if entry.key == "handshake_timeout_ms" {
                entry.value = "0".to_string();
            }
        }
        for (config, cause) in [
            (
                missing,
                crate::ZeroMqAttachmentError::MissingHandshakeTimeout,
            ),
            (zero, crate::ZeroMqAttachmentError::HandshakeTimeout),
        ] {
            let refusal = validate_client_configuration(&config)
                .expect_err("a listening socket needs a handshake deadline for its peers");
            assert!(matches!(
                refusal.current_context(),
                OfflineClientConfigError::InvalidKey { key } if key == "handshake_timeout_ms"
            ));
            assert_eq!(
                refusal.downcast_ref::<crate::ZeroMqAttachmentError>(),
                Some(&cause)
            );
            assert_eq!(
                refusal.to_string(),
                "invalid client config key 'handshake_timeout_ms'"
            );
        }
    }

    #[test]
    fn a_message_size_no_socket_can_take_is_refused_with_its_cause() {
        let mut missing = entries("tcp://127.0.0.1:5555", None);
        missing.retain(|entry| entry.key != MAX_MESSAGE_SIZE.name);
        let beyond_one_allocation = isize::MAX
            .cast_unsigned()
            .checked_add(1)
            .assured("isize::MAX is below usize::MAX")
            .to_string();
        let mut too_large = entries("tcp://127.0.0.1:5555", None);
        for entry in &mut too_large {
            if entry.key == MAX_MESSAGE_SIZE.name {
                entry.value.clone_from(&beyond_one_allocation);
            }
        }
        for (config, cause) in [
            (missing, crate::ZeroMqMessageSizeError::Missing),
            (
                too_large,
                crate::ZeroMqMessageSizeError::AboveAllocationLimit {
                    maximum: isize::MAX.cast_unsigned(),
                },
            ),
        ] {
            let refusal = validate_client_configuration(&config)
                .expect_err("a socket needs a message size it can honor");
            assert!(matches!(
                refusal.current_context(),
                OfflineClientConfigError::InvalidKey { key } if key == MAX_MESSAGE_SIZE.name
            ));
            assert_eq!(
                refusal.downcast_ref::<crate::ZeroMqMessageSizeError>(),
                Some(&cause)
            );
            assert_eq!(
                refusal.to_string(),
                "invalid client config key 'max_message_size'"
            );
        }
    }
}
