//! Network-free validation of the configuration the host is preparing to commit.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The offline refusal of a Redis client, with its complete typed cause: an address the
//!   driver cannot read, or a subscription capacity outside the range an ingestor accepts.
//! - **Depends on.** The connector contract, configuration entries, the vocabulary's connector
//!   kind, the driver's address parser, and the ingestor's rule for its subscription capacity.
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
use nervix_connector::{ClientConfigReader, ClientConfigReaderExt as _, OfflineClientConfigError};
use nervix_connector_redis_declarations::{ADDR, MAX_MESSAGE_SIZE, RedisDeclarations};
use nervix_models::ClientConfigEntry;

/// Parse the current address without opening a connection or resolving its host.
pub fn validate_client_configuration(
    config: &[ClientConfigEntry],
) -> error_stack::Result<(), OfflineClientConfigError> {
    let reader = ClientConfigReader::for_connector::<RedisDeclarations>(config);
    let address = reader
        .required_config(&ADDR)
        .change_context(OfflineClientConfigError::key(ADDR.name))?;
    redis::Client::open(address).change_context(OfflineClientConfigError::key(ADDR.name))?;
    if reader.has(&MAX_MESSAGE_SIZE) {
        crate::RedisPubSubIngestorPlan::max_message_size(config)
            .change_context(OfflineClientConfigError::key(MAX_MESSAGE_SIZE.name))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offline_max_message_size_uses_the_ingestor_plan_range() {
        let address = ClientConfigEntry {
            key: "addr".to_string(),
            value: "redis://127.0.0.1:6379/0".to_string(),
        };
        validate_client_configuration(std::slice::from_ref(&address))
            .expect("a client used only by emitters needs no max_message_size");
        for value in ["1", "1048576"] {
            validate_client_configuration(&[
                address.clone(),
                ClientConfigEntry {
                    key: "max_message_size".to_string(),
                    value: value.to_string(),
                },
            ])
            .expect("a positive message size is valid offline");
        }
        for value in ["0", "-1", u64::MAX.to_string().as_str()] {
            let refusal = validate_client_configuration(&[
                address.clone(),
                ClientConfigEntry {
                    key: "max_message_size".to_string(),
                    value: value.to_string(),
                },
            ])
            .expect_err("no subscription can read replies of this size");
            assert!(matches!(
                refusal.current_context(),
                OfflineClientConfigError::InvalidKey { key } if key == "max_message_size"
            ));
            assert_eq!(
                refusal.to_string(),
                "invalid client config key 'max_message_size'"
            );
        }
    }

    #[test]
    fn offline_address_check_uses_the_driver_without_a_server() {
        let config = |value: &str| {
            [ClientConfigEntry {
                key: "addr".to_string(),
                value: value.to_string(),
            }]
        };
        validate_client_configuration(&config("redis://user:password@127.0.0.1:6379/0"))
            .expect("a driver-valid URL needs no running server");
        let refusal = validate_client_configuration(&config("http://127.0.0.1:6379/0"))
            .expect_err("the driver refuses this scheme");
        assert!(
            matches!(refusal.current_context(), OfflineClientConfigError::InvalidKey { key } if key == "addr")
        );
        assert_eq!(refusal.to_string(), "invalid client config key 'addr'");
    }
}
