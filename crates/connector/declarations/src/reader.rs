//! The one typed read path for client configuration settings.
//!
//! Layer: connector declarations.
//! - **Owns.** Reading declared client settings from resolved entries through a declared
//!   [`ClientConfigKey`], applying declared defaults in one place, reading keys of a declared
//!   secret-key family, exposing driver pass-through entries with driver defaults, and removing
//!   one declared key from an entry list without inspecting raw key names.
//! - **Depends on.** [`ClientConfigSchema`], [`ClientConfigKey`], [`ClientConfigEntry`], and
//!   [`ConnectorDeclarations`].
//! - **Must not know.** Any specific connector's keys, TLS files, network clients or runtime hosts.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "owns the typed client-setting read path in the declaration contract"
    )
)]

use error_stack::Report;
use meticulous::OptionExt as _;
use thiserror::Error;

use crate::{
    ClientConfigBlock, ClientConfigEntry, ClientConfigKey, ClientConfigOwner, ClientConfigPresence,
    ClientConfigSchema, ConnectorDeclarations, ConnectorKind,
};

/// A required declared client setting was absent and had no declared default.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("missing {connector} client config key '{key}'")]
pub struct MissingDeclaredKey {
    pub connector: ConnectorKind,
    pub key: &'static str,
}

/// A secret key from a declared secret-key family was absent.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("missing {connector} client config key '{key}'")]
pub struct MissingSecretKey {
    pub connector: ConnectorKind,
    pub key: String,
}

/// A declared boolean setting held a value other than `true` or `false`.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("invalid boolean client config key '{key}' value '{value}'")]
pub struct InvalidDeclaredBool {
    pub key: &'static str,
    pub value: String,
}

/// The one typed reader through which connector code reads client configuration settings.
///
/// Every lookup takes a declared [`ClientConfigKey`] belonging to the reader's schema — never a
/// `&str` — and applies any declared [`ClientConfigPresence::Defaulted`] value in this one place.
///
/// Reading through a declared key compiles and returns the configured value or declared default:
///
/// ```
/// use nervix_connector_declarations::{
///     ClientConfigEntry, ClientConfigKey, ClientConfigReader, ClientConfigSchema,
///     ClientConfigValue, ConnectorKind,
/// };
///
/// const TIMEOUT: ClientConfigKey =
///     ClientConfigKey::defaulted("timeout_ms", ClientConfigValue::Milliseconds, "5000");
/// const SCHEMA: ClientConfigSchema = ClientConfigSchema::new(&[TIMEOUT], &[], &[]);
///
/// let reader = ClientConfigReader::new(ConnectorKind::Http, SCHEMA, &[]);
/// assert_eq!(reader.optional(&TIMEOUT), Some("5000"));
///
/// let entries = [ClientConfigEntry {
///     key: "timeout_ms".to_string(),
///     value: "1200".to_string(),
/// }];
/// let reader = ClientConfigReader::new(ConnectorKind::Http, SCHEMA, &entries);
/// assert_eq!(reader.optional(&TIMEOUT), Some("1200"));
/// ```
///
/// Reading a setting by a string literal does not compile:
///
/// ```compile_fail
/// use nervix_connector_declarations::{
///     ClientConfigKey, ClientConfigReader, ClientConfigSchema, ClientConfigValue, ConnectorKind,
/// };
///
/// const TIMEOUT: ClientConfigKey =
///     ClientConfigKey::defaulted("timeout_ms", ClientConfigValue::Milliseconds, "5000");
/// const SCHEMA: ClientConfigSchema = ClientConfigSchema::new(&[TIMEOUT], &[], &[]);
///
/// let reader = ClientConfigReader::new(ConnectorKind::Http, SCHEMA, &[]);
/// let _ = reader.optional("timeout_ms");
/// ```
#[derive(Debug, Clone, Copy)]
pub struct ClientConfigReader<'a> {
    connector: ConnectorKind,
    schema: ClientConfigSchema,
    entries: &'a [ClientConfigEntry],
}

impl<'a> ClientConfigReader<'a> {
    /// Constructs a reader bound to `connector` and its declared `schema`.
    pub const fn new(
        connector: ConnectorKind,
        schema: ClientConfigSchema,
        entries: &'a [ClientConfigEntry],
    ) -> Self {
        Self {
            connector,
            schema,
            entries,
        }
    }

    /// Constructs a reader for a connector that serves exactly one client kind.
    pub const fn for_connector<C: ConnectorDeclarations>(entries: &'a [ClientConfigEntry]) -> Self {
        assert!(
            C::DEFINED_NAMES.clients.len() == 1,
            "for_connector requires a connector serving one client kind; use for_client"
        );
        let client = C::DEFINED_NAMES.clients[0];
        Self::new(client.connector, client.schema, entries)
    }

    /// Constructs a reader for one client kind served by a connector (for example, one of
    /// Iceberg's four client kinds).
    pub const fn for_client<C: ConnectorDeclarations>(
        connector: ConnectorKind,
        entries: &'a [ClientConfigEntry],
    ) -> Self {
        match C::DEFINED_NAMES.client(connector) {
            Some(client) => Self::new(client.connector, client.schema, entries),
            None => panic!("connector does not declare this client kind"),
        }
    }

    pub const fn connector(self) -> ConnectorKind {
        self.connector
    }

    pub const fn schema(self) -> ClientConfigSchema {
        self.schema
    }

    pub const fn raw_entries(self) -> &'a [ClientConfigEntry] {
        self.entries
    }

    /// Whether an entry for `key` was explicitly written in the client configuration.
    ///
    /// Asserts that `key` is declared by this reader's schema.
    pub fn has(self, key: &ClientConfigKey) -> bool {
        self.explicit(key).is_some()
    }

    /// Reads the value explicitly written for `key`, without substituting a default.
    ///
    /// Asserts that `key` is declared by this reader's schema.
    pub fn explicit(self, key: &ClientConfigKey) -> Option<&'a str> {
        self.assert_declared(key);
        self.entries
            .iter()
            .find(|entry| entry.key.eq_ignore_ascii_case(key.name))
            .map(|entry| entry.value.as_str())
    }

    /// Reads the effective value for `key`: the written entry if present, otherwise the key's
    /// declared default if it has one.
    ///
    /// Asserts that `key` is declared by this reader's schema.
    pub fn optional(self, key: &ClientConfigKey) -> Option<&'a str> {
        if let Some(value) = self.explicit(key) {
            return Some(value);
        }
        match key.presence {
            ClientConfigPresence::Defaulted(default) => Some(default),
            _ => None,
        }
    }

    /// Reads the effective value for a key declared with [`ClientConfigPresence::Defaulted`],
    /// returning the written value if present or its declared default otherwise.
    ///
    /// Asserts that `key` is declared by this reader's schema with a default.
    pub fn defaulted(self, key: &ClientConfigKey) -> &'a str {
        self.optional(key)
            .verified("defaulted requires a declared key with ClientConfigPresence::Defaulted")
    }

    /// Reads the effective value for `key`, or reports it missing for this connector.
    pub fn required(self, key: &ClientConfigKey) -> Result<&'a str, Report<MissingDeclaredKey>> {
        match self.optional(key) {
            Some(value) => Ok(value),
            None => Err(Report::new(MissingDeclaredKey {
                connector: self.connector,
                key: key.name,
            })),
        }
    }

    /// Reads the effective boolean value for `key` (applying its declared default if absent).
    pub fn optional_bool(
        self,
        key: &ClientConfigKey,
    ) -> Result<Option<bool>, Report<InvalidDeclaredBool>> {
        let Some(value) = self.optional(key) else {
            return Ok(None);
        };
        if value.eq_ignore_ascii_case("true") {
            Ok(Some(true))
        } else if value.eq_ignore_ascii_case("false") {
            Ok(Some(false))
        } else {
            Err(Report::new(InvalidDeclaredBool {
                key: key.name,
                value: value.to_string(),
            }))
        }
    }

    /// Reads a key from the schema's declared `with_secret_keys` family (such as HTTP's
    /// `secret.<name>` keys).
    pub fn secret_key(self, key: &str) -> Result<&'a str, Report<MissingSecretKey>> {
        assert!(
            self.schema.is_declared_secret_key(key),
            "connector {} attempted to read undeclared secret key '{key}'",
            self.connector
        );
        match self
            .entries
            .iter()
            .find(|entry| entry.key.eq_ignore_ascii_case(key))
        {
            Some(entry) => Ok(entry.value.as_str()),
            None => Err(Report::new(MissingSecretKey {
                connector: self.connector,
                key: key.to_string(),
            })),
        }
    }

    /// Reads the schema's own declared key with the shared contract key's name (such as
    /// `ClientConfigKey::TIMEOUT`, `TLS_CA`, `TLS_CERT`, `TLS_KEY`), if this connector declares it.
    pub fn declared_shared_key(self, shared: &ClientConfigKey) -> Option<&'static ClientConfigKey> {
        self.schema.key(shared.name)
    }

    /// Reads the effective value for a shared contract key (such as TLS paths or `timeout_ms`) if
    /// this connector's schema declares it, returning `None` if the schema does not declare it or
    /// the value is absent.
    pub fn optional_shared(self, shared: &ClientConfigKey) -> Option<&'a str> {
        let declared = self.declared_shared_key(shared)?;
        self.optional(declared)
    }

    /// Yields the raw `(key, value)` pairs for a connector that passes configuration through to
    /// its driver.
    pub fn driver_entries(self) -> impl Iterator<Item = (&'a str, &'a str)> {
        assert!(
            !self.schema.namespaces().is_empty()
                || self
                    .schema
                    .keys()
                    .iter()
                    .any(|key| key.owner == ClientConfigOwner::Driver),
            "connector {} declares no driver pass-through entries",
            self.connector
        );
        self.entries
            .iter()
            .map(|entry| (entry.key.as_str(), entry.value.as_str()))
    }

    /// Returns the driver entries for `block`: every written entry in order, followed by any
    /// omitted driver-owned defaulted keys belonging to `Global` or `block`.
    pub fn driver_entries_with_defaults(self, block: ClientConfigBlock) -> Vec<(&'a str, &'a str)> {
        let mut pairs: Vec<(&'a str, &'a str)> = self.driver_entries().collect();
        for key in self.schema.keys() {
            if key.owner == ClientConfigOwner::Driver
                && (key.block == ClientConfigBlock::Global || key.block == block)
                && let ClientConfigPresence::Defaulted(default) = key.presence
                && !pairs.iter().any(|(existing, _)| *existing == key.name)
            {
                pairs.push((key.name, default));
            }
        }
        pairs
    }

    /// Yields the entries belonging to a driver-delegated namespace of this reader's schema.
    pub fn delegated_entries(self) -> impl Iterator<Item = (&'a str, &'a str)> {
        let schema = self.schema;
        self.entries
            .iter()
            .filter(move |entry| schema.delegates(&entry.key))
            .map(|entry| (entry.key.as_str(), entry.value.as_str()))
    }

    /// Removes every entry matching a declared `key` (case-insensitively) from `entries`.
    pub fn strip_key(
        schema: ClientConfigSchema,
        entries: &mut Vec<ClientConfigEntry>,
        key: &ClientConfigKey,
    ) {
        let declared = schema
            .key(key.name)
            .verified("strip_key requires a key declared by this schema");
        assert!(
            declared.const_eq(key),
            "strip_key key '{}' does not match the schema's declaration",
            key.name
        );
        entries.retain(|entry| !entry.key.eq_ignore_ascii_case(key.name));
    }

    fn assert_declared(self, key: &ClientConfigKey) {
        let declared = self
            .schema
            .key(key.name)
            .verified("a connector may read only keys declared by its client schema");
        assert!(
            declared.const_eq(key),
            "connector {} read key '{}' with a declaration that differs from its client schema",
            self.connector,
            key.name
        );
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use meticulous::ResultExt as _;

    use super::*;
    use crate::{ClientConfigNamespace, ClientConfigValue};

    const ADDR: ClientConfigKey = ClientConfigKey::required("addr", ClientConfigValue::String);
    const ENABLED: ClientConfigKey =
        ClientConfigKey::defaulted("enabled", ClientConfigValue::Boolean, "true");
    const RETRIES: ClientConfigKey =
        ClientConfigKey::defaulted("retries", ClientConfigValue::UnsignedInteger, "3");
    const TOKEN: ClientConfigKey = ClientConfigKey::optional("token", ClientConfigValue::String);

    const SCHEMA: ClientConfigSchema =
        ClientConfigSchema::new(&[ADDR, ENABLED, RETRIES, TOKEN], &[], &[])
            .with_secret_keys("secret.");

    fn entry(key: &str, value: &str) -> ClientConfigEntry {
        ClientConfigEntry {
            key: key.to_string(),
            value: value.to_string(),
        }
    }

    #[test]
    fn optional_and_required_apply_declared_defaults_in_one_place() {
        let entries = [entry("addr", "tcp://127.0.0.1:5000")];
        let reader = ClientConfigReader::new(ConnectorKind::ZeroMq, SCHEMA, &entries);
        assert_eq!(
            reader.required(&ADDR).assured("addr is present"),
            "tcp://127.0.0.1:5000"
        );
        assert_eq!(reader.optional(&RETRIES), Some("3"));
        assert_eq!(reader.explicit(&RETRIES), None);
        assert_eq!(
            reader.optional_bool(&ENABLED).assured("default is bool"),
            Some(true)
        );
        assert_eq!(reader.optional(&TOKEN), None);

        let missing = ClientConfigReader::new(ConnectorKind::ZeroMq, SCHEMA, &[])
            .required(&ADDR)
            .expect_err("required key without default is missing");
        assert_eq!(
            missing.current_context(),
            &MissingDeclaredKey {
                connector: ConnectorKind::ZeroMq,
                key: "addr",
            }
        );
    }

    #[test]
    fn written_values_override_defaults_and_invalid_booleans_report_key() {
        let entries = [entry("ENABLED", "false"), entry("retries", "9")];
        let reader = ClientConfigReader::new(ConnectorKind::ZeroMq, SCHEMA, &entries);
        assert_eq!(
            reader.optional_bool(&ENABLED).assured("valid bool"),
            Some(false)
        );
        assert_eq!(reader.optional(&RETRIES), Some("9"));

        let bad = [entry("enabled", "yes")];
        let reader = ClientConfigReader::new(ConnectorKind::ZeroMq, SCHEMA, &bad);
        let err = reader
            .optional_bool(&ENABLED)
            .expect_err("non-boolean value must fail");
        assert_eq!(
            err.current_context(),
            &InvalidDeclaredBool {
                key: "enabled",
                value: "yes".to_string(),
            }
        );
    }

    #[test]
    fn secret_keys_and_strip_key_honor_schema_declarations() {
        let mut entries = vec![
            entry("addr", "https://example.test"),
            entry("secret.api_key", "top-secret"),
        ];
        let reader = ClientConfigReader::new(ConnectorKind::Http, SCHEMA, &entries);
        assert_eq!(
            reader
                .secret_key("secret.api_key")
                .assured("secret present"),
            "top-secret"
        );
        ClientConfigReader::strip_key(SCHEMA, &mut entries, &ADDR);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].key, "secret.api_key");
    }

    #[test]
    fn driver_entries_with_defaults_preserve_written_entries_and_fill_block_defaults() {
        const FETCH: ClientConfigKey =
            ClientConfigKey::defaulted("fetch.bytes", ClientConfigValue::PositiveInteger, "1024")
                .driver()
                .in_block(ClientConfigBlock::Ingestor, crate::ClientConfigReaders::All);
        const LINGER: ClientConfigKey =
            ClientConfigKey::defaulted("linger.ms", ClientConfigValue::UnsignedInteger, "5")
                .driver()
                .in_block(ClientConfigBlock::Emitter, crate::ClientConfigReaders::All);
        const DRIVER_SCHEMA: ClientConfigSchema =
            ClientConfigSchema::new(&[FETCH, LINGER], &[ClientConfigNamespace::All], &[]);

        let entries = [
            entry("bootstrap.servers", "kafka:9092"),
            entry("linger.ms", "10"),
        ];
        let reader = ClientConfigReader::new(ConnectorKind::Kafka, DRIVER_SCHEMA, &entries);
        assert_eq!(
            reader.driver_entries_with_defaults(ClientConfigBlock::Emitter),
            vec![("bootstrap.servers", "kafka:9092"), ("linger.ms", "10")]
        );
        assert_eq!(
            reader.driver_entries_with_defaults(ClientConfigBlock::Ingestor),
            vec![
                ("bootstrap.servers", "kafka:9092"),
                ("linger.ms", "10"),
                ("fetch.bytes", "1024"),
            ]
        );
    }
}
