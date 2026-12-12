//! Network-free validation of the configuration the host is preparing to commit.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Parsing a client's `addr` with the driver's own parser, without resolving or
//!   connecting, and the refusal of an address it cannot parse, with its complete typed cause.
//! - **Depends on.** The connector contract's reader of client entries and its offline refusal,
//!   vocabulary values, `error-stack`, and the driver's server address.
//! - **Must not know.** Models, transaction admission, resource resolution or runtime execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the connector driver validation boundary")
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "the host supplies the client's resolved entries")
)]

use error_stack::ResultExt as _;
use nervix_connector::{OfflineClientConfigError, client_config_value};
use nervix_models::{ClientConfigEntry, ConnectorKind, NATS_MAX_MESSAGE_SIZE_KEY};

/// Parse the current address without opening a connection or resolving its host.
pub fn validate_client_configuration(
    config: &[ClientConfigEntry],
) -> error_stack::Result<(), OfflineClientConfigError> {
    let address = client_config_value(config, "addr", ConnectorKind::Nats)
        .change_context(OfflineClientConfigError::key("addr"))?;
    address
        .parse::<async_nats::ServerAddr>()
        .change_context(OfflineClientConfigError::key("addr"))?;
    crate::client::receive_size(config)
        .change_context(OfflineClientConfigError::key(NATS_MAX_MESSAGE_SIZE_KEY))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offline_address_check_uses_the_driver_without_a_server() {
        let config = |value: &str| {
            [
                ClientConfigEntry {
                    key: "addr".to_string(),
                    value: value.to_string(),
                },
                ClientConfigEntry {
                    key: "max_message_size".into(),
                    value: "1048576".into(),
                },
            ]
        };
        validate_client_configuration(&config("nats://user:password@127.0.0.1:4222"))
            .expect("a driver-valid URL needs no running server");
        let refusal = validate_client_configuration(&config("http://127.0.0.1:4222"))
            .expect_err("the driver refuses this scheme");
        assert!(
            matches!(refusal.current_context(), OfflineClientConfigError::InvalidKey { key } if key == "addr")
        );
        assert_eq!(refusal.to_string(), "invalid client config key 'addr'");
    }
}
