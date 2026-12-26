//! The deadline keys a client sets, read with the one meaning every connector gives them.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Reading `timeout_ms`, `connect_timeout_ms`, `handshake_timeout_ms`,
//!   `idle_timeout_ms` and `pool_acquire_timeout_ms` from a client's
//!   entries, each held to the vocabulary's one deadline rule, the default a connection takes
//!   without its key, and the typed failure of a wait that ran out of its deadline.
//! - **Depends on.** The vocabulary's deadline keys, rule and default, and a client's
//!   configuration entries.
//! - **Must not know.** Which connector reads a key, or what its wait is for.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::time::Duration;

use error_stack::ResultExt as _;
use meticulous::OptionExt as _;
use nervix_connector_declarations::{ClientConfigKey, ClientConfigReader};
use nervix_models::{ClientDeadline, DEFAULT_CONNECT_TIMEOUT};
use thiserror::Error;

use crate::client_config::{ClientConfigError, ClientConfigResult};

/// One deadline a client's key sets on the waits it bounds, with the key it came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConfiguredDeadline {
    key: &'static ClientConfigKey,
    bound: Duration,
}

impl ConfiguredDeadline {
    /// The client's `timeout_ms`, where it sets one: the whole of one request or operation, name
    /// resolution, connection setup, TLS and the answer included.
    pub fn timeout(reader: ClientConfigReader<'_>) -> ClientConfigResult<Option<Self>> {
        Self::read(reader, &ClientConfigKey::TIMEOUT)
    }

    /// The client's `timeout_ms`, or `default` where it leaves the key out: the deadline a
    /// connector declares for a request or operation of a client that sets none.
    pub fn timeout_or(
        reader: ClientConfigReader<'_>,
        default: Duration,
    ) -> ClientConfigResult<Self> {
        let configured = Self::read(reader, &ClientConfigKey::TIMEOUT)?;
        Ok(configured.unwrap_or(Self {
            key: &ClientConfigKey::TIMEOUT,
            bound: default,
        }))
    }

    /// The client's `connect_timeout_ms`, or [`DEFAULT_CONNECT_TIMEOUT`] where it leaves the key
    /// out: establishing a connection, name resolution, the address attempts, TLS and the
    /// protocol's own handshake included.
    pub fn connect(reader: ClientConfigReader<'_>) -> ClientConfigResult<Self> {
        let configured = Self::read(reader, &ClientConfigKey::CONNECT_TIMEOUT)?;
        match configured {
            Some(deadline) => Ok(deadline),
            None => Ok(Self {
                key: &ClientConfigKey::CONNECT_TIMEOUT,
                bound: DEFAULT_CONNECT_TIMEOUT,
            }),
        }
    }

    /// The client's `handshake_timeout_ms`, where it sets one: everything between a listener
    /// accepting a connection and that connection being ready, TLS and the protocol's own opening
    /// handshake included, after which the listener closes that connection.
    pub fn handshake(reader: ClientConfigReader<'_>) -> ClientConfigResult<Option<Self>> {
        Self::read(reader, &ClientConfigKey::HANDSHAKE_TIMEOUT)
    }

    /// The client's `idle_timeout_ms`, where it sets one: how long a connection may carry nothing
    /// while its connector waits to read from it, after which the connector closes it.
    pub fn idle(reader: ClientConfigReader<'_>) -> ClientConfigResult<Option<Self>> {
        Self::read(reader, &ClientConfigKey::IDLE_TIMEOUT)
    }

    /// The client's `pool_acquire_timeout_ms`, where it sets one: one checkout from a connection
    /// pool, the wait for the pool and opening or testing the connection it hands over included.
    pub fn pool_acquire(reader: ClientConfigReader<'_>) -> ClientConfigResult<Option<Self>> {
        Self::read(reader, &ClientConfigKey::POOL_ACQUIRE_TIMEOUT)
    }

    fn read(
        reader: ClientConfigReader<'_>,
        canonical: &'static ClientConfigKey,
    ) -> ClientConfigResult<Option<Self>> {
        let declared = reader.declared_shared_key(canonical).verified(
            "a connector may read a deadline only when its client schema declares that deadline \
             key",
        );
        let Some(value) = reader.optional(declared) else {
            return Ok(None);
        };
        let deadline =
            ClientDeadline::parse(value).change_context(ClientConfigError::InvalidDeadline {
                key: canonical.name,
            })?;
        Ok(Some(Self {
            key: canonical,
            bound: deadline.duration(),
        }))
    }

    /// The key that set this deadline.
    pub fn key(self) -> &'static ClientConfigKey {
        self.key
    }

    /// How long the waits this deadline bounds may take.
    pub fn bound(self) -> Duration {
        self.bound
    }

    /// The failure of `operation`, which ran out of this deadline.
    pub fn elapsed(self, operation: &'static str) -> DeadlineElapsed {
        DeadlineElapsed {
            operation,
            key: self.key,
            bound: self.bound,
        }
    }
}

/// A wait that one of a client's deadline keys bounds ran out of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error(
    "{operation} did not finish within {key} {bound}",
    key = .key.name,
    bound = humantime::format_duration(*.bound)
)]
pub struct DeadlineElapsed {
    /// What did not finish, as a report names it: "the TLS handshake with 'broker.internal'".
    pub operation: &'static str,
    pub key: &'static ClientConfigKey,
    pub bound: Duration,
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use meticulous::ResultExt as _;
    use nervix_connector_declarations::{ClientConfigSchema, ClientConfigValue, ConnectorKind};
    use nervix_models::ClientConfigEntry;

    use super::*;

    const ALL_DEADLINES: ClientConfigSchema = ClientConfigSchema::new(
        &[
            ClientConfigKey::optional("addr", ClientConfigValue::String),
            ClientConfigKey::CONNECT_TIMEOUT,
            ClientConfigKey::HANDSHAKE_TIMEOUT,
            ClientConfigKey::IDLE_TIMEOUT,
            ClientConfigKey::POOL_ACQUIRE_TIMEOUT,
            ClientConfigKey::TIMEOUT,
        ],
        &[],
        &[],
    );

    fn entries(pairs: &[(&str, &str)]) -> Vec<ClientConfigEntry> {
        pairs
            .iter()
            .map(|(key, value)| ClientConfigEntry {
                key: (*key).to_string(),
                value: (*value).to_string(),
            })
            .collect()
    }

    fn reader(entries: &[ClientConfigEntry]) -> ClientConfigReader<'_> {
        ClientConfigReader::new(ConnectorKind::Http, ALL_DEADLINES, entries)
    }

    #[test]
    fn a_client_without_timeout_ms_sets_no_request_deadline() {
        let settings = entries(&[("addr", "http://127.0.0.1")]);
        let timeout = ConfiguredDeadline::timeout(reader(&settings))
            .assured("a client without the key is valid");
        assert_eq!(timeout, None);
    }

    #[test]
    fn each_key_is_read_with_its_own_meaning() {
        let settings = entries(&[
            ("timeout_ms", "1500"),
            ("connect_timeout_ms", "250"),
            ("handshake_timeout_ms", "4000"),
            ("idle_timeout_ms", "60000"),
            ("pool_acquire_timeout_ms", "750"),
        ]);
        let timeout = ConfiguredDeadline::timeout(reader(&settings))
            .assured("1500 ms is a valid deadline")
            .assured("the client sets timeout_ms");
        assert_eq!(timeout.key(), &ClientConfigKey::TIMEOUT);
        assert_eq!(timeout.bound(), Duration::from_millis(1500));
        let connect =
            ConfiguredDeadline::connect(reader(&settings)).assured("250 ms is a valid deadline");
        assert_eq!(connect.key(), &ClientConfigKey::CONNECT_TIMEOUT);
        assert_eq!(connect.bound(), Duration::from_millis(250));
        let handshake = ConfiguredDeadline::handshake(reader(&settings))
            .assured("4000 ms is a valid deadline")
            .assured("the client sets handshake_timeout_ms");
        assert_eq!(handshake.key(), &ClientConfigKey::HANDSHAKE_TIMEOUT);
        assert_eq!(handshake.bound(), Duration::from_millis(4000));
        let idle = ConfiguredDeadline::idle(reader(&settings))
            .assured("60000 ms is a valid deadline")
            .assured("the client sets idle_timeout_ms");
        assert_eq!(idle.key(), &ClientConfigKey::IDLE_TIMEOUT);
        assert_eq!(idle.bound(), Duration::from_secs(60));
        let checkout = ConfiguredDeadline::pool_acquire(reader(&settings))
            .assured("750 ms is a valid deadline")
            .assured("the client sets pool_acquire_timeout_ms");
        assert_eq!(checkout.key(), &ClientConfigKey::POOL_ACQUIRE_TIMEOUT);
        assert_eq!(checkout.bound(), Duration::from_millis(750));
    }

    #[test]
    fn a_client_without_idle_timeout_ms_never_closes_an_idle_connection() {
        let settings = entries(&[("connect_timeout_ms", "250")]);
        let idle = ConfiguredDeadline::idle(reader(&settings))
            .assured("a client without the key is valid");
        assert_eq!(idle, None);
    }

    #[test]
    fn a_connection_without_connect_timeout_ms_takes_the_default() {
        let settings = entries(&[("timeout_ms", "1500")]);
        let connect = ConfiguredDeadline::connect(reader(&settings))
            .assured("a client without the key takes the default");
        assert_eq!(connect.key(), &ClientConfigKey::CONNECT_TIMEOUT);
        assert_eq!(connect.bound(), DEFAULT_CONNECT_TIMEOUT);
    }

    #[test]
    fn a_declared_default_bounds_requests_only_where_the_client_leaves_timeout_ms_out() {
        let declared = Duration::from_millis(500);
        let omitted_entries = entries(&[("connect_timeout_ms", "250")]);
        let omitted = ConfiguredDeadline::timeout_or(reader(&omitted_entries), declared)
            .assured("a client without the key takes the declared default");
        assert_eq!(omitted.key(), &ClientConfigKey::TIMEOUT);
        assert_eq!(omitted.bound(), declared);
        let written_entries = entries(&[("timeout_ms", "60000")]);
        let written = ConfiguredDeadline::timeout_or(reader(&written_entries), declared)
            .assured("60000 ms is a valid deadline");
        assert_eq!(written.key(), &ClientConfigKey::TIMEOUT);
        assert_eq!(written.bound(), Duration::from_secs(60));
        let refused_entries = entries(&[("timeout_ms", "0")]);
        let refused = ConfiguredDeadline::timeout_or(reader(&refused_entries), declared)
            .expect_err("a written value still keeps the deadline rule");
        assert!(matches!(
            refused.current_context(),
            ClientConfigError::InvalidDeadline { key: "timeout_ms" }
        ));
    }

    #[test]
    fn a_value_that_breaks_the_rule_names_its_key() {
        for value in ["0", "-1", "1.5", "1s", " 10", "", "99999999999999999999999"] {
            let t = entries(&[("timeout_ms", value)]);
            let timeout = ConfiguredDeadline::timeout(reader(&t))
                .expect_err("the value breaks the deadline rule");
            assert!(
                matches!(
                    timeout.current_context(),
                    ClientConfigError::InvalidDeadline { key: "timeout_ms" }
                ),
                "{value:?}: {timeout:?}"
            );
            let c = entries(&[("connect_timeout_ms", value)]);
            let connect = ConfiguredDeadline::connect(reader(&c))
                .expect_err("the value breaks the deadline rule");
            assert!(
                matches!(
                    connect.current_context(),
                    ClientConfigError::InvalidDeadline {
                        key: "connect_timeout_ms"
                    }
                ),
                "{value:?}: {connect:?}"
            );
            let h = entries(&[("handshake_timeout_ms", value)]);
            let handshake = ConfiguredDeadline::handshake(reader(&h))
                .expect_err("the value breaks the deadline rule");
            assert!(
                matches!(
                    handshake.current_context(),
                    ClientConfigError::InvalidDeadline {
                        key: "handshake_timeout_ms"
                    }
                ),
                "{value:?}: {handshake:?}"
            );
            let i = entries(&[("idle_timeout_ms", value)]);
            let idle = ConfiguredDeadline::idle(reader(&i))
                .expect_err("the value breaks the deadline rule");
            assert!(
                matches!(
                    idle.current_context(),
                    ClientConfigError::InvalidDeadline {
                        key: "idle_timeout_ms"
                    }
                ),
                "{value:?}: {idle:?}"
            );
        }
    }

    #[test]
    fn a_client_without_handshake_timeout_ms_sets_no_handshake_deadline() {
        let settings = entries(&[("connect_timeout_ms", "250")]);
        let handshake = ConfiguredDeadline::handshake(reader(&settings))
            .assured("a client without the key is valid");
        assert_eq!(handshake, None);
    }

    #[test]
    fn an_elapsed_deadline_names_the_operation_the_key_and_the_bound() {
        let settings = entries(&[("connect_timeout_ms", "1000")]);
        let connect = ConfiguredDeadline::connect(reader(&settings))
            .assured("one second is a valid deadline");
        let elapsed = connect.elapsed("connecting to the broker");
        assert_eq!(elapsed.key, &ClientConfigKey::CONNECT_TIMEOUT);
        assert_eq!(elapsed.bound, Duration::from_secs(1));
        assert_eq!(
            elapsed.to_string(),
            "connecting to the broker did not finish within connect_timeout_ms 1s"
        );
    }
}
