//! Network-free validation of the configuration the host is preparing to commit.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The driver's offline configuration refusal, with its complete typed cause.
//! - **Depends on.** The connector contract, configuration entries and this connector's driver.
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
use nervix_connector::{
    ClientConfigError, ClientConfigReader, ClientConfigReaderExt as _, OfflineClientConfigError,
};
use nervix_connector_postgres_declarations::{ADDR, PostgresDeclarations};
use nervix_models::ClientConfigEntry;

/// Parse the current address without opening a connection or resolving its host.
pub fn validate_client_configuration(
    config: &[ClientConfigEntry],
) -> error_stack::Result<(), OfflineClientConfigError> {
    let reader = ClientConfigReader::for_connector::<PostgresDeclarations>(config);
    let address = reader
        .required_config(&ADDR)
        .change_context(OfflineClientConfigError::key(ADDR.name))?;
    match crate::table::connect_options(address, reader) {
        Ok(_) => Ok(()),
        Err(report) => {
            let key = match report.downcast_ref::<ClientConfigError>() {
                Some(ClientConfigError::InvalidDeadline { key }) => *key,
                _ => ADDR.name,
            };
            Err(report.change_context(OfflineClientConfigError::key(key)))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offline_address_check_uses_the_driver_without_a_server() {
        let config = |value: &str| {
            [ClientConfigEntry {
                key: "addr".to_string(),
                value: value.to_string(),
            }]
        };
        validate_client_configuration(&config(
            "postgres://user:password@127.0.0.1:5432/database?sslmode=disable",
        ))
        .expect("a driver-valid URL needs no running server");
        let refusal = validate_client_configuration(&config("http://127.0.0.1:5432/database"))
            .expect_err("the driver refuses this scheme");
        assert!(
            matches!(refusal.current_context(), OfflineClientConfigError::InvalidKey { key } if key == "addr")
        );
        assert_eq!(refusal.to_string(), "invalid client config key 'addr'");
    }

    #[test]
    fn offline_driver_refusal_keeps_the_configuration_error_beneath_the_key() {
        let config = [ClientConfigEntry {
            key: ADDR.name.to_string(),
            value: "postgresql://user:fixture-secret@localhost/events?sslmode=disable&port=invalid"
                .to_string(),
        }];
        let refusal = validate_client_configuration(&config)
            .expect_err("the driver refuses a nonnumeric port");
        assert_eq!(
            refusal.current_context().to_string(),
            "invalid client config key 'addr'"
        );
        assert!(matches!(
            refusal.downcast_ref::<sqlx::Error>(),
            Some(sqlx::Error::Configuration(cause)) if cause.is::<std::num::ParseIntError>()
        ));
        assert!(!format!("{refusal:#}").contains("fixture-secret"));
    }

    #[test]
    fn offline_statement_deadline_refusal_names_its_key_and_keeps_its_cause() {
        let config = [
            ClientConfigEntry {
                key: "addr".to_string(),
                value: "postgres://127.0.0.1/nervix?sslmode=disable".to_string(),
            },
            ClientConfigEntry {
                key: "timeout_ms".to_string(),
                value: "2147483648".to_string(),
            },
        ];
        let report = validate_client_configuration(&config)
            .expect_err("the deadline exceeds PostgreSQL's statement_timeout range");
        assert!(
            matches!(report.current_context(), OfflineClientConfigError::InvalidKey { key } if key == "timeout_ms")
        );
        assert!(report.contains::<ClientConfigError>());
        assert!(report.contains::<std::num::TryFromIntError>());
    }
}
