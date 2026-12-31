//! Declared connector client configuration and its validation and inspection boundaries.
//!
//! Layer: connector declarations.
//! - **Owns.** Authored client configuration entries and blocks, key names, presence, types,
//!   confidentiality, file roles, the files a client takes only from its own mount, the entities
//!   that read each key, exclusion groups, the uses a client is written for one at a time, delegated
//!   namespaces, the clause that sets a reserved key a statement owns, the other names a driver
//!   reads for one property and the family of secret keys an operator names.
//! - **Depends on.** Connector and entity kinds, the shared deadline contract, `host:port`
//!   addresses, percent-encoded header pairs and URL values.
//! - **Must not know.** Driver implementations, resource installation or network operations.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "owns declared client configuration contracts in the declaration contract"
    )
)]

use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    fmt,
    time::Duration,
};

use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use url::Url;

use crate::{
    ClientDeadline, ConnectorKind, EmitterEntityKind, IngestorEntityKind, const_opt_str_eq,
    const_opt_str_slice_eq, const_str_eq, const_str_slice_eq,
};

/// One key-value entry in a configured client's configuration block.
#[cfg_attr(
    nervix_lint,
    nervix::value(
        client_config_entry,
        reason = "connector implementations read client settings through ClientConfigReader and \
                  declared keys"
    )
)]
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct ClientConfigEntry {
    pub key: String,
    pub value: String,
}

/// The clause in which an operator writes a client setting.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ClientConfigBlock {
    #[default]
    Global,
    Ingestor,
    Emitter,
    Query,
}

impl ClientConfigBlock {
    pub const ALL: [Self; 4] = [Self::Global, Self::Ingestor, Self::Emitter, Self::Query];

    pub const fn keyword(self) -> &'static str {
        match self {
            Self::Global => "CONFIG",
            Self::Ingestor => "INGESTOR",
            Self::Emitter => "EMITTER",
            Self::Query => "QUERY",
        }
    }

    pub const fn const_eq(self, other: Self) -> bool {
        matches!(
            (self, other),
            (Self::Global, Self::Global)
                | (Self::Ingestor, Self::Ingestor)
                | (Self::Emitter, Self::Emitter)
                | (Self::Query, Self::Query)
        )
    }
}

impl fmt::Display for ClientConfigBlock {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.keyword())
    }
}

/// A connector client's authored configuration, including which optional clauses were written.
#[derive(
    Debug,
    Default,
    Clone,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct ClientConfig {
    pub global: Vec<ClientConfigEntry>,
    pub ingestor: Option<Vec<ClientConfigEntry>>,
    pub emitter: Option<Vec<ClientConfigEntry>>,
    pub query: Option<Vec<ClientConfigEntry>>,
}

impl From<Vec<ClientConfigEntry>> for ClientConfig {
    fn from(global: Vec<ClientConfigEntry>) -> Self {
        Self {
            global,
            ..Self::default()
        }
    }
}

impl ClientConfig {
    /// The written entries of a clause, in their authored order.
    pub fn block(&self, block: ClientConfigBlock) -> Option<&[ClientConfigEntry]> {
        match block {
            ClientConfigBlock::Global => Some(&self.global),
            ClientConfigBlock::Ingestor => self.ingestor.as_deref(),
            ClientConfigBlock::Emitter => self.emitter.as_deref(),
            ClientConfigBlock::Query => self.query.as_deref(),
        }
    }

    pub fn block_mut(&mut self, block: ClientConfigBlock) -> &mut Vec<ClientConfigEntry> {
        match block {
            ClientConfigBlock::Global => &mut self.global,
            ClientConfigBlock::Ingestor => self.ingestor.get_or_insert_with(Vec::new),
            ClientConfigBlock::Emitter => self.emitter.get_or_insert_with(Vec::new),
            ClientConfigBlock::Query => self.query.get_or_insert_with(Vec::new),
        }
    }

    pub fn blocks(&self) -> impl Iterator<Item = (ClientConfigBlock, &[ClientConfigEntry])> {
        ClientConfigBlock::ALL.into_iter().filter_map(|block| {
            let entries = self.block(block)?;
            Some((block, entries))
        })
    }

    /// The explicit settings a use receives, shared entries first.
    pub fn entries_for(&self, block: ClientConfigBlock) -> Cow<'_, [ClientConfigEntry]> {
        if block == ClientConfigBlock::Global {
            return Cow::Borrowed(&self.global);
        }
        let Some(entries) = self.block(block).filter(|entries| !entries.is_empty()) else {
            return Cow::Borrowed(&self.global);
        };
        if self.global.is_empty() {
            return Cow::Borrowed(entries);
        }
        let combined = self.global.iter().chain(entries).cloned().collect();
        Cow::Owned(combined)
    }
}

/// The value public client inspection uses for a confidential configuration entry.
pub const CLIENT_CONFIG_REDACTION: &str = "********";

#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "Linux TCP_KEEPIDLE accepts at most 32767 seconds")
)]
const MAX_TCP_KEEPALIVE: Duration = Duration::from_secs(32_767);

/// The largest HTTP/2 flow-control window.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "RFC 9113 section 6.9.1 caps a flow-control window at 2^31 - 1 octets"
    )
)]
pub const HTTP2_MAX_WINDOW_BYTES: u32 = 2_147_483_647;

/// The reader that owns a declared key's interpretation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ClientConfigOwner {
    Nervix,
    Driver,
}

impl ClientConfigOwner {
    pub const fn const_eq(self, other: Self) -> bool {
        matches!(
            (self, other),
            (Self::Nervix, Self::Nervix) | (Self::Driver, Self::Driver)
        )
    }
}

/// How a Plexus client configuration block writes a setting's key.
///
/// The grammar, canonical renderer, web console, and generated reference all read this one answer
/// from each connector's [`ClientConfigSchema`] so no second list can drift.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ClientConfigKeyWrittenForm {
    /// Written without quotes in exact lower case (`endpoint = '…'`).
    Keyword,
    /// Written as a quoted string literal (`'s3.sse.type' = 'kms'`).
    Quoted,
}

impl ClientConfigKeyWrittenForm {
    pub const fn label(self) -> &'static str {
        match self {
            Self::Keyword => "without quotes",
            Self::Quoted => "quoted",
        }
    }
}

/// Whether `name` is a Plexus word: nonempty, starting with an ASCII letter or `_`, followed by
/// ASCII letters, digits, or `_`.
///
/// ```
/// use nervix_connector_declarations::is_plexus_word;
/// assert!(is_plexus_word("timeout_ms"));
/// assert!(!is_plexus_word("oauth2-server-uri"));
/// assert!(!is_plexus_word("bootstrap.servers"));
/// assert!(!is_plexus_word(""));
/// ```
pub const fn is_plexus_word(name: &str) -> bool {
    let bytes = name.as_bytes();
    if bytes.is_empty() {
        return false;
    }
    let first = bytes[0];
    if !(first.is_ascii_alphabetic() || first == b'_') {
        return false;
    }
    let mut index = 1;
    while index < bytes.len() {
        let byte = bytes[index];
        if !(byte.is_ascii_alphanumeric() || byte == b'_') {
            return false;
        }
        index += 1;
    }
    true
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ClientConfigPresence {
    Required,
    Optional,
    Defaulted(&'static str),
    RequiredForScheme {
        address: &'static str,
        scheme: &'static str,
    },
    OptionalForScheme {
        address: &'static str,
        scheme: &'static str,
    },
    /// The key is written exactly while the named address uses the declared scheme: required with
    /// it and refused without it.
    ExactlyForScheme {
        address: &'static str,
        scheme: &'static str,
    },
    /// The key may be written only while the named driver URL sets one of its Nervix-owned query
    /// options to the declared choice.
    OptionalForQuery {
        address: &'static str,
        option: &'static str,
        value: &'static str,
    },
}

impl ClientConfigPresence {
    pub const fn const_eq(self, other: Self) -> bool {
        match (self, other) {
            (Self::Required, Self::Required) | (Self::Optional, Self::Optional) => true,
            (Self::Defaulted(left), Self::Defaulted(right)) => const_str_eq(left, right),
            (
                Self::RequiredForScheme {
                    address: left_address,
                    scheme: left_scheme,
                },
                Self::RequiredForScheme {
                    address: right_address,
                    scheme: right_scheme,
                },
            )
            | (
                Self::OptionalForScheme {
                    address: left_address,
                    scheme: left_scheme,
                },
                Self::OptionalForScheme {
                    address: right_address,
                    scheme: right_scheme,
                },
            )
            | (
                Self::ExactlyForScheme {
                    address: left_address,
                    scheme: left_scheme,
                },
                Self::ExactlyForScheme {
                    address: right_address,
                    scheme: right_scheme,
                },
            ) => {
                const_str_eq(left_address, right_address) && const_str_eq(left_scheme, right_scheme)
            }
            (
                Self::OptionalForQuery {
                    address: left_address,
                    option: left_option,
                    value: left_value,
                },
                Self::OptionalForQuery {
                    address: right_address,
                    option: right_option,
                    value: right_value,
                },
            ) => {
                const_str_eq(left_address, right_address)
                    && const_str_eq(left_option, right_option)
                    && const_str_eq(left_value, right_value)
            }
            _ => false,
        }
    }
}

/// A setting is available only while another key selects one of these values. The selector is a
/// choice key, or a Boolean key whose `true` or `false` it selects in any case, as a Boolean is
/// written.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ClientConfigChoice {
    pub selector: &'static str,
    pub choices: &'static [&'static str],
}

impl ClientConfigChoice {
    pub const fn const_eq(self, other: Self) -> bool {
        const_str_eq(self.selector, other.selector)
            && const_str_slice_eq(self.choices, other.choices)
    }
}

/// A query option of a driver URL whose value Nervix owns rather than the driver.
///
/// An address sets it exactly once, under its name or one of the driver's aliases for it, to one
/// of its choices. The driver reads every other query option as written.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct OwnedQueryOption {
    pub name: &'static str,
    /// Other spellings the driver reads as this same option.
    pub aliases: &'static [&'static str],
    pub choices: &'static [&'static str],
}

impl OwnedQueryOption {
    pub const fn const_eq(self, other: Self) -> bool {
        const_str_eq(self.name, other.name)
            && const_str_slice_eq(self.aliases, other.aliases)
            && const_str_slice_eq(self.choices, other.choices)
    }

    /// The choice `address` sets this option to, which is how both validation and the connector
    /// read it.
    pub fn value_in(
        self,
        key: &str,
        address: &Url,
    ) -> Result<&'static str, Report<ClientConfigSchemaError>> {
        let refused = || {
            Report::new(ClientConfigSchemaError::QueryOption {
                key: key.to_string(),
                option: self.name,
                choices: self.choices,
            })
        };
        let mut written = None;
        // The query is bounded by the address the statement writes, and the declared spellings
        // are a fixed list of at most a few entries.
        for (name, value) in address.query_pairs() {
            let spells_this_option =
                name == self.name || self.aliases.iter().any(|alias| *alias == name);
            if !spells_this_option {
                continue;
            }
            if written.is_some() {
                return Err(refused());
            }
            written = Some(value);
        }
        let Some(written) = written else {
            return Err(refused());
        };
        // The declared choices are a fixed list of a few spellings.
        let choice = self
            .choices
            .iter()
            .copied()
            .find(|choice| *choice == written);
        match choice {
            Some(choice) => Ok(choice),
            None => Err(refused()),
        }
    }
}

/// A driver URL whose scheme and listed query options Nervix owns; the driver reads every other
/// part of it, including its other query options.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DriverUrl {
    pub schemes: &'static [&'static str],
    pub owned: &'static [OwnedQueryOption],
}

impl DriverUrl {
    pub const fn const_eq(self, other: Self) -> bool {
        if !const_str_slice_eq(self.schemes, other.schemes) || self.owned.len() != other.owned.len()
        {
            return false;
        }
        let mut index = 0;
        while index < self.owned.len() {
            if !self.owned[index].const_eq(other.owned[index]) {
                return false;
            }
            index += 1;
        }
        true
    }

    /// Holds a parsed `key` value to a declared scheme and each owned option to one of its
    /// choices.
    fn validate(self, key: &str, address: &Url) -> Result<(), Report<ClientConfigSchemaError>> {
        self.validate_scheme(key, address)?;
        for option in self.owned {
            option.value_in(key, address)?;
        }
        Ok(())
    }

    /// Checks the declared scheme when a connector reads its owned options as typed values.
    pub fn validate_scheme(
        self,
        key: &str,
        address: &Url,
    ) -> error_stack::Result<(), ClientConfigSchemaError> {
        if !self.schemes.contains(&address.scheme()) {
            return Err(Report::new(ClientConfigSchemaError::Scheme {
                key: key.to_string(),
                schemes: self.schemes,
            }));
        }
        Ok(())
    }

    /// The owned query option named `option`, if this URL declares one.
    fn owned_option(self, option: &str) -> Option<OwnedQueryOption> {
        // A driver URL owns a fixed declared list of at most a few options.
        self.owned
            .iter()
            .copied()
            .find(|candidate| candidate.name == option)
    }
}

/// The connector entities that read a setting in its declared clause.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ClientConfigReaders {
    All,
    Only(&'static [ClientConfigEntity]),
}

impl ClientConfigReaders {
    pub fn reads(self, entity: ClientConfigEntity) -> bool {
        match self {
            Self::All => true,
            Self::Only(entities) => entities.contains(&entity),
        }
    }

    pub const fn const_eq(self, other: Self) -> bool {
        match (self, other) {
            (Self::All, Self::All) => true,
            (Self::Only(left), Self::Only(right)) => {
                if left.len() != right.len() {
                    return false;
                }
                let mut index = 0;
                while index < left.len() {
                    if !left[index].const_eq(right[index]) {
                        return false;
                    }
                    index += 1;
                }
                true
            }
            _ => false,
        }
    }
}

/// The actual connector entity that binds to a client.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ClientConfigEntity {
    Ingestor(IngestorEntityKind),
    Emitter(EmitterEntityKind),
}

impl ClientConfigEntity {
    pub const fn block(self) -> ClientConfigBlock {
        match self {
            Self::Ingestor(_) => ClientConfigBlock::Ingestor,
            Self::Emitter(_) => ClientConfigBlock::Emitter,
        }
    }

    pub const fn const_eq(self, other: Self) -> bool {
        match (self, other) {
            (Self::Ingestor(left), Self::Ingestor(right)) => left.const_eq(right),
            (Self::Emitter(left), Self::Emitter(right)) => left.const_eq(right),
            _ => false,
        }
    }
}

impl fmt::Display for ClientConfigEntity {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Ingestor(kind) => write!(formatter, "{kind} ingestor"),
            Self::Emitter(kind) => write!(formatter, "{kind} emitter"),
        }
    }
}

/// A file's role, including the two halves of a TLS client identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ClientConfigFile {
    CertificateAuthority,
    Certificate,
    PrivateKey,
    MountedFile,
    /// One access token on one line, and nothing else, which the connector sends to sign in.
    AccessToken,
}

impl ClientConfigFile {
    pub const fn const_eq(self, other: Self) -> bool {
        matches!(
            (self, other),
            (Self::CertificateAuthority, Self::CertificateAuthority)
                | (Self::Certificate, Self::Certificate)
                | (Self::PrivateKey, Self::PrivateKey)
                | (Self::MountedFile, Self::MountedFile)
                | (Self::AccessToken, Self::AccessToken)
        )
    }
}

/// The interpretation a configuration value must support before it is committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ClientConfigValue {
    String,
    PercentEncodedHeaders,
    Boolean,
    UnsignedInteger,
    PositiveInteger,
    Milliseconds,
    NonnegativeMilliseconds,
    WholeSecondsMilliseconds,
    TcpKeepaliveMilliseconds,
    /// An HTTP/2 flow-control window in bytes: positive and at most 2^31 - 1, the largest window
    /// RFC 9113 section 6.9.1 admits.
    Http2WindowBytes,
    Url(&'static [&'static str]),
    /// A scheme, a host and an optional nonzero port, without credentials, path, query or fragment.
    Origin(&'static [&'static str]),
    /// A URL with one of these schemes that names a host and a nonzero port and nothing else: no
    /// credentials, path, query or fragment.
    HostPortUrl(&'static [&'static str]),
    DriverAddress,
    DriverUrl(DriverUrl),
    /// A `host:port` address, with nothing else beside them.
    HostPort,
    Choice(&'static [&'static str]),
    File(ClientConfigFile),
    /// Exactly the levels its template names, such as `tenant/namespace`: each nonempty, without
    /// whitespace or control characters, and separated by `/`. The template is also its label.
    Levels(&'static str),
}

impl ClientConfigValue {
    pub const fn const_eq(self, other: Self) -> bool {
        match (self, other) {
            (Self::String, Self::String)
            | (Self::PercentEncodedHeaders, Self::PercentEncodedHeaders)
            | (Self::Boolean, Self::Boolean)
            | (Self::UnsignedInteger, Self::UnsignedInteger)
            | (Self::PositiveInteger, Self::PositiveInteger)
            | (Self::Milliseconds, Self::Milliseconds)
            | (Self::NonnegativeMilliseconds, Self::NonnegativeMilliseconds)
            | (Self::WholeSecondsMilliseconds, Self::WholeSecondsMilliseconds)
            | (Self::TcpKeepaliveMilliseconds, Self::TcpKeepaliveMilliseconds)
            | (Self::Http2WindowBytes, Self::Http2WindowBytes)
            | (Self::DriverAddress, Self::DriverAddress)
            | (Self::HostPort, Self::HostPort) => true,
            (Self::Url(left), Self::Url(right))
            | (Self::Origin(left), Self::Origin(right))
            | (Self::HostPortUrl(left), Self::HostPortUrl(right))
            | (Self::Choice(left), Self::Choice(right)) => const_str_slice_eq(left, right),
            (Self::DriverUrl(left), Self::DriverUrl(right)) => left.const_eq(right),
            (Self::File(left), Self::File(right)) => left.const_eq(right),
            (Self::Levels(left), Self::Levels(right)) => const_str_eq(left, right),
            _ => false,
        }
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::String => "string",
            Self::PercentEncodedHeaders => "comma-separated name=percent-encoded-value pairs",
            Self::Boolean => "boolean",
            Self::UnsignedInteger => "unsigned integer",
            Self::PositiveInteger => "positive integer",
            Self::Milliseconds => "positive, schedulable whole milliseconds",
            Self::NonnegativeMilliseconds => "nonnegative, schedulable whole milliseconds",
            Self::WholeSecondsMilliseconds => {
                "positive, schedulable whole seconds written in milliseconds"
            }
            Self::Http2WindowBytes => "positive integer of at most 2147483647 bytes",
            Self::TcpKeepaliveMilliseconds => {
                "whole seconds from 1000 through 32767000 milliseconds"
            }
            Self::Url(_) => "URL",
            Self::Origin(_) => "origin URL with only a scheme, host and optional port",
            Self::HostPortUrl(_) => "URL naming only a host and a port",
            Self::DriverAddress => "driver address, including its delegated query options",
            Self::DriverUrl(_) => {
                "driver URL with Nervix-owned query options, including its delegated query options"
            }
            Self::HostPort => "host:port",
            Self::Choice(_) => "declared choice",
            Self::File(_) => "file path, with resource mount templates resolved before use",
            Self::Levels(template) => template,
        }
    }

    /// Whether `value` names exactly the levels `template` names, each nonempty and without
    /// whitespace or control characters.
    fn holds_levels(template: &str, value: &str) -> bool {
        let levels: Vec<&str> = value.split('/').collect();
        if levels.len() != template.split('/').count() {
            return false;
        }
        for level in levels {
            if level.is_empty() {
                return false;
            }
            if level
                .chars()
                .any(|ch| ch.is_whitespace() || ch.is_control())
            {
                return false;
            }
        }
        true
    }

    /// Whether `value`, which parses as `count`, is the count an integer kind admits: written as
    /// plain decimal digits, without the sign the integer parser also accepts, not zero for a
    /// positive integer, and within HTTP/2's flow-control limit for a window size.
    fn admits_count(self, value: &str, count: u64) -> bool {
        if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
            return false;
        }
        match self {
            Self::PositiveInteger => count != 0,
            Self::Http2WindowBytes => count != 0 && count <= u64::from(HTTP2_MAX_WINDOW_BYTES),
            _ => true,
        }
    }

    /// Zero has a duration meaning for the nonnegative millisecond kind, including decimal zero
    /// written with leading zeroes.
    fn is_zero_milliseconds(value: &str) -> bool {
        !value.is_empty() && value.bytes().all(|byte| byte == b'0')
    }

    /// Whether a parsed interval fits the whole-second kind, including the socket option's bound
    /// when that kind describes TCP keepalive.
    fn admits_whole_seconds(self, interval: Duration) -> bool {
        interval.subsec_nanos() == 0
            && (self != Self::TcpKeepaliveMilliseconds || interval <= MAX_TCP_KEEPALIVE)
    }

    fn validate(self, key: &str, value: &str) -> Result<(), Report<ClientConfigSchemaError>> {
        let invalid = || ClientConfigSchemaError::InvalidValue {
            key: key.to_string(),
            expected: self.label(),
        };
        match self {
            Self::String => {}
            Self::PercentEncodedHeaders => {
                crate::PercentEncodedHeaders::parse(value).change_context(invalid())?;
            }
            Self::Boolean => {
                if !value.eq_ignore_ascii_case("true") && !value.eq_ignore_ascii_case("false") {
                    return Err(Report::new(invalid()));
                }
            }
            Self::UnsignedInteger | Self::PositiveInteger | Self::Http2WindowBytes => {
                let count = value.parse::<u64>().change_context(invalid())?;
                if !self.admits_count(value, count) {
                    return Err(Report::new(invalid()));
                }
            }
            Self::NonnegativeMilliseconds if Self::is_zero_milliseconds(value) => {}
            Self::Milliseconds | Self::NonnegativeMilliseconds => {
                ClientDeadline::parse(value).change_context(invalid())?;
            }
            Self::WholeSecondsMilliseconds | Self::TcpKeepaliveMilliseconds => {
                let interval = ClientDeadline::parse(value)
                    .change_context(invalid())?
                    .duration();
                if !self.admits_whole_seconds(interval) {
                    return Err(Report::new(invalid()));
                }
            }
            Self::Url(_) | Self::Origin(_) | Self::HostPortUrl(_) => {
                let parsed = Url::parse(value).change_context(invalid())?;
                if !self.admits_url(value, &parsed) {
                    return Err(Report::new(invalid()));
                }
            }
            Self::DriverUrl(url) => {
                let parsed = Url::parse(value).change_context(invalid())?;
                url.validate(key, &parsed)?;
            }
            Self::HostPort => {
                crate::HostPort::parse(value).change_context(invalid())?;
            }
            Self::DriverAddress | Self::File(_) => {
                if value.is_empty() {
                    return Err(Report::new(invalid()));
                }
            }
            Self::Choice(choices) => {
                if !choices.contains(&value) {
                    return Err(Report::new(invalid()));
                }
            }
            Self::Levels(template) => {
                if !Self::holds_levels(template, value) {
                    return Err(Report::new(invalid()));
                }
            }
        }
        Ok(())
    }

    /// Whether the scheme and address fit this URL kind. An origin also checks the written value
    /// for extra parts the URL parser can normalize away.
    fn admits_url(self, written: &str, address: &Url) -> bool {
        match self {
            Self::Url(schemes) => {
                schemes.contains(&address.scheme()) && address.host_str().is_some()
            }
            Self::HostPortUrl(schemes) => {
                schemes.contains(&address.scheme())
                    && address.port().is_some()
                    && Self::names_only_origin(address)
            }
            Self::Origin(schemes) => {
                schemes.contains(&address.scheme())
                    && Self::names_only_origin(address)
                    && Self::writes_only_origin(written)
            }
            Self::String
            | Self::PercentEncodedHeaders
            | Self::Boolean
            | Self::UnsignedInteger
            | Self::PositiveInteger
            | Self::Milliseconds
            | Self::NonnegativeMilliseconds
            | Self::WholeSecondsMilliseconds
            | Self::TcpKeepaliveMilliseconds
            | Self::Http2WindowBytes
            | Self::HostPort
            | Self::DriverUrl(_)
            | Self::DriverAddress
            | Self::Choice(_)
            | Self::File(_)
            | Self::Levels(_) => false,
        }
    }

    /// URL normalization can remove an empty user-info field and path dot segments. Require the
    /// written origin to contain only an authority and, optionally, the root slash.
    fn writes_only_origin(value: &str) -> bool {
        let Some((_, authority)) = value.split_once("://") else {
            return false;
        };
        let authority = authority.strip_suffix('/').unwrap_or(authority);
        !authority.is_empty()
            && !authority.contains(['/', '\\', '@', '?', '#'])
            && !value.chars().any(char::is_whitespace)
    }

    /// Whether `address` names a host and optional nonzero port and nothing else: no credentials, no path
    /// beyond the root, no query and no fragment.
    fn names_only_origin(address: &Url) -> bool {
        let names_host = matches!(address.host_str(), Some(host) if !host.is_empty());
        let names_port = address.port() != Some(0);
        let names_root = matches!(address.path(), "" | "/");
        let names_credentials = !address.username().is_empty() || address.password().is_some();
        let names_query_or_fragment = address.query().is_some() || address.fragment().is_some();
        names_host && names_port && names_root && !names_credentials && !names_query_or_fragment
    }

    #[cfg_attr(
        nervix_lint,
        nervix::error_boundary(
            outcome,
            reason = "public inspection probes an address only to decide whether its value must \
                      be redacted; a parse refusal means redact it"
        )
    )]
    fn inspection_address(self, value: &str) -> Result<Url, url::ParseError> {
        Url::parse(value)
    }

    fn address_is_confidential(self, value: &str) -> bool {
        if !matches!(
            self,
            Self::Url(_)
                | Self::Origin(_)
                | Self::HostPortUrl(_)
                | Self::DriverAddress
                | Self::DriverUrl(_)
        ) {
            return false;
        }
        match self.inspection_address(value) {
            Ok(address) => {
                address.host_str().is_none()
                    || !address.username().is_empty()
                    || address.password().is_some()
                    || address.query().is_some()
            }
            Err(_) => true,
        }
    }
}

/// One key's current contract. Driver properties still have their offline driver check.
#[cfg_attr(
    nervix_lint,
    nervix::value(
        client_config_key,
        reason = "connector implementations use keys declared in their declaration crate rather \
                  than minting new ones"
    )
)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ClientConfigKey {
    pub name: &'static str,
    pub presence: ClientConfigPresence,
    pub value: ClientConfigValue,
    pub owner: ClientConfigOwner,
    pub confidential: bool,
    pub block: ClientConfigBlock,
    pub readers: ClientConfigReaders,
    pub choice: Option<ClientConfigChoice>,
    /// Whether the file this key names must lie in the resource the client mounts with `MOUNT`, so
    /// that every node reads the version the client is bound to. Only a file key declares it.
    pub mounted: bool,
}

impl ClientConfigKey {
    pub const TLS_CA: Self = Self::optional(
        "tls_ca_file",
        ClientConfigValue::File(ClientConfigFile::CertificateAuthority),
    );
    pub const TLS_CERT: Self = Self::optional(
        "tls_cert_file",
        ClientConfigValue::File(ClientConfigFile::Certificate),
    );
    pub const TLS_KEY: Self = Self::optional(
        "tls_key_file",
        ClientConfigValue::File(ClientConfigFile::PrivateKey),
    );
    pub const TIMEOUT: Self = Self::optional("timeout_ms", ClientConfigValue::Milliseconds);
    pub const CONNECT_TIMEOUT: Self =
        Self::optional("connect_timeout_ms", ClientConfigValue::Milliseconds);
    pub const HANDSHAKE_TIMEOUT: Self =
        Self::optional("handshake_timeout_ms", ClientConfigValue::Milliseconds);
    pub const IDLE_TIMEOUT: Self =
        Self::optional("idle_timeout_ms", ClientConfigValue::Milliseconds);
    pub const POOL_ACQUIRE_TIMEOUT: Self =
        Self::optional("pool_acquire_timeout_ms", ClientConfigValue::Milliseconds);
    /// The shared deadline keys, in the canonical order rendered by capability declarations.
    pub const DEADLINE_KEYS: [Self; 5] = [
        Self::TIMEOUT,
        Self::CONNECT_TIMEOUT,
        Self::HANDSHAKE_TIMEOUT,
        Self::IDLE_TIMEOUT,
        Self::POOL_ACQUIRE_TIMEOUT,
    ];
    /// The HTTP/2 receive window of each stream an HTTP client opens: how many bytes of one
    /// response the server may send before the client reads them. Its default is the window hyper
    /// 1.12 sets, written explicitly so that a driver upgrade cannot move it.
    pub const HTTP2_STREAM_WINDOW: Self = Self::defaulted(
        "http2_stream_window_bytes",
        ClientConfigValue::Http2WindowBytes,
        "2097152",
    );
    /// The HTTP/2 receive window of each connection an HTTP client opens, shared by its streams,
    /// with hyper 1.12's default as for [`Self::HTTP2_STREAM_WINDOW`].
    pub const HTTP2_CONNECTION_WINDOW: Self = Self::defaulted(
        "http2_connection_window_bytes",
        ClientConfigValue::Http2WindowBytes,
        "5242880",
    );

    pub const fn const_eq(&self, other: &Self) -> bool {
        let choice_eq = match (self.choice, other.choice) {
            (None, None) => true,
            (Some(left), Some(right)) => left.const_eq(right),
            _ => false,
        };
        const_str_eq(self.name, other.name)
            && self.presence.const_eq(other.presence)
            && self.value.const_eq(other.value)
            && self.owner.const_eq(other.owner)
            && self.confidential == other.confidential
            && self.block.const_eq(other.block)
            && self.readers.const_eq(other.readers)
            && self.mounted == other.mounted
            && choice_eq
    }

    pub const fn required(name: &'static str, value: ClientConfigValue) -> Self {
        Self {
            name,
            presence: ClientConfigPresence::Required,
            value,
            owner: ClientConfigOwner::Nervix,
            confidential: false,
            block: ClientConfigBlock::Global,
            readers: ClientConfigReaders::All,
            choice: None,
            mounted: false,
        }
    }

    pub const fn optional(name: &'static str, value: ClientConfigValue) -> Self {
        Self {
            presence: ClientConfigPresence::Optional,
            ..Self::required(name, value)
        }
    }

    /// Apply this declared value only when the authored configuration omits the key.
    pub const fn defaulted(
        name: &'static str,
        value: ClientConfigValue,
        default: &'static str,
    ) -> Self {
        Self {
            presence: ClientConfigPresence::Defaulted(default),
            ..Self::required(name, value)
        }
    }

    /// Mark an existing shared key template as required on a connector.
    pub const fn as_required(self) -> Self {
        Self {
            presence: ClientConfigPresence::Required,
            ..self
        }
    }

    /// Mark an existing shared key template with a connector-specific default value.
    pub const fn as_defaulted(self, default: &'static str) -> Self {
        Self {
            presence: ClientConfigPresence::Defaulted(default),
            ..self
        }
    }

    pub fn validate(self, value: &str) -> Result<(), Report<ClientConfigSchemaError>> {
        self.value.validate(self.name, value)
    }

    pub const fn secret(self) -> Self {
        Self {
            confidential: true,
            ..self
        }
    }

    /// Take the file this key names only from the resource the client mounts with `MOUNT`.
    ///
    /// ```
    /// use nervix_connector_declarations::ClientConfigKey;
    /// const TRUST_ROOT: ClientConfigKey = ClientConfigKey::TLS_CA.from_mount();
    /// assert!(TRUST_ROOT.mounted);
    /// ```
    ///
    /// A setting that names no file comes from no mount:
    ///
    /// ```compile_fail
    /// use nervix_connector_declarations::ClientConfigKey;
    /// const TIMEOUT: ClientConfigKey = ClientConfigKey::TIMEOUT.from_mount();
    /// ```
    pub const fn from_mount(self) -> Self {
        assert!(
            matches!(self.value, ClientConfigValue::File(_)),
            "only a file comes from a client's mount"
        );
        Self {
            mounted: true,
            ..self
        }
    }

    /// Require this key when the named address uses a scheme without built-in trust roots.
    pub const fn required_for_scheme(self, address: &'static str, scheme: &'static str) -> Self {
        Self {
            presence: ClientConfigPresence::RequiredForScheme { address, scheme },
            ..self
        }
    }

    /// Permit this key only when the named address uses the declared scheme.
    pub const fn only_for_scheme(self, address: &'static str, scheme: &'static str) -> Self {
        Self {
            presence: ClientConfigPresence::OptionalForScheme { address, scheme },
            ..self
        }
    }

    /// Require this key when the named address uses the declared scheme, and refuse it otherwise,
    /// for a key that only a connection over that scheme reads and that it cannot do without.
    pub const fn exactly_for_scheme(self, address: &'static str, scheme: &'static str) -> Self {
        Self {
            presence: ClientConfigPresence::ExactlyForScheme { address, scheme },
            ..self
        }
    }

    /// Permit this key only while the named driver URL sets its Nervix-owned `option` to `value`.
    pub const fn only_for_query(
        self,
        address: &'static str,
        option: &'static str,
        value: &'static str,
    ) -> Self {
        Self {
            presence: ClientConfigPresence::OptionalForQuery {
                address,
                option,
                value,
            },
            ..self
        }
    }

    /// Permit this key only while the choice key `selector` selects one of `choices`.
    pub const fn only_for_choice(
        self,
        selector: &'static str,
        choices: &'static [&'static str],
    ) -> Self {
        Self {
            choice: Some(ClientConfigChoice { selector, choices }),
            ..self
        }
    }

    pub const fn driver(self) -> Self {
        Self {
            owner: ClientConfigOwner::Driver,
            ..self
        }
    }

    /// How a Plexus client configuration block writes this declared key.
    ///
    /// A Nervix-owned key whose name is a Plexus word is written without quotes in lower case;
    /// every driver-owned key and every non-word key (such as `oauth2-server-uri`) stays quoted.
    ///
    /// ```
    /// use nervix_connector_declarations::{
    ///     ClientConfigKey as K, ClientConfigKeyWrittenForm as W, ClientConfigValue as V,
    /// };
    /// assert_eq!(K::required("endpoint", V::String).written_form(), W::Keyword);
    /// assert_eq!(K::optional("oauth2-server-uri", V::String).written_form(), W::Quoted);
    /// assert_eq!(K::optional("token", V::String).driver().written_form(), W::Quoted);
    /// ```
    pub const fn written_form(self) -> ClientConfigKeyWrittenForm {
        match self.owner {
            ClientConfigOwner::Nervix if is_plexus_word(self.name) => {
                ClientConfigKeyWrittenForm::Keyword
            }
            ClientConfigOwner::Nervix | ClientConfigOwner::Driver => {
                ClientConfigKeyWrittenForm::Quoted
            }
        }
    }

    /// Declare where this setting is written and which connector entities can read it.
    pub const fn in_block(self, block: ClientConfigBlock, readers: ClientConfigReaders) -> Self {
        Self {
            block,
            readers,
            ..self
        }
    }

    fn visible_to(self, entity: ClientConfigEntity) -> bool {
        (self.block == ClientConfigBlock::Global || self.block == entity.block())
            && self.readers.reads(entity)
    }

    fn required_without_entity(self) -> bool {
        self.block == ClientConfigBlock::Global && self.readers == ClientConfigReaders::All
    }

    /// Whether the written settings require this key. `selects` says whether a written selector
    /// value selects one of the key's choices.
    fn required_by<'a>(
        self,
        written: impl Fn(&str) -> Option<&'a str>,
        selects: impl Fn(ClientConfigChoice, &str) -> bool,
    ) -> bool {
        if let Some(choice) = self.choice
            && !written(choice.selector).is_some_and(|value| selects(choice, value))
        {
            return false;
        }
        match self.presence {
            ClientConfigPresence::Required => true,
            ClientConfigPresence::RequiredForScheme { address, scheme }
            | ClientConfigPresence::ExactlyForScheme { address, scheme } => {
                let Some(value) = written(address) else {
                    return false;
                };
                Url::parse(value).is_ok_and(|url| url.scheme() == scheme)
            }
            _ => false,
        }
    }
}

/// Another name a driver reads for one of its properties.
///
/// A driver that reads a property under two names applies the entry it is handed last, and a
/// client's entries reach it in no fixed order, so two entries for one property would leave its
/// value to that order. A schema accepts each such property under one name and refuses the other,
/// even when the configuration writes it alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientConfigAlias {
    /// The other name, which the client refuses.
    pub alias: &'static str,
    /// The one name the client accepts for the property.
    pub accepted: &'static str,
}

impl ClientConfigAlias {
    pub const fn const_eq(self, other: Self) -> bool {
        const_str_eq(self.alias, other.alias) && const_str_eq(self.accepted, other.accepted)
    }
}

/// A prefix a driver strips from a key that names none of its own properties, reading the rest of
/// the key as a property name.
///
/// A schema refuses every key written under the prefix except the driver's own properties whose
/// names begin with it, so a property the prefix would reach is written under its own name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientConfigStrippedPrefix {
    /// The prefix the driver strips, including its separator.
    pub prefix: &'static str,
    /// The driver's own properties whose names begin with the prefix, sorted.
    pub properties: &'static [&'static str],
}

impl ClientConfigStrippedPrefix {
    pub const fn const_eq(self, other: Self) -> bool {
        const_str_eq(self.prefix, other.prefix)
            && const_str_slice_eq(self.properties, other.properties)
    }

    /// Whether the driver strips this prefix from `key` before reading it: `key` is written under
    /// the prefix and is not one of the driver's own properties whose names begin with it.
    fn applies_to(self, key: &str) -> bool {
        if !key.starts_with(self.prefix) {
            return false;
        }
        self.properties.binary_search(&key).is_err()
    }
}

/// A reserved key Nervix sets from a statement rather than from the client, with the clause that
/// sets it, which the key's refusal names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientConfigStatementKey {
    /// The reserved key.
    pub key: &'static str,
    /// The clause to write instead, and the statement that holds it.
    pub clause: &'static str,
}

impl ClientConfigStatementKey {
    pub const fn const_eq(self, other: Self) -> bool {
        const_str_eq(self.key, other.key) && const_str_eq(self.clause, other.clause)
    }
}

/// A pass-through namespace, explicitly including the case where the driver reads every key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientConfigNamespace {
    All,
    Prefix(&'static str),
}

impl ClientConfigNamespace {
    pub const fn const_eq(self, other: Self) -> bool {
        match (self, other) {
            (Self::All, Self::All) => true,
            (Self::Prefix(left), Self::Prefix(right)) => const_str_eq(left, right),
            _ => false,
        }
    }

    fn accepts(self, key: &str) -> bool {
        match self {
            Self::All => true,
            Self::Prefix(prefix) => key.starts_with(prefix),
        }
    }
}

/// The one declaration consumed by validation, completion, previews and generated reference.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientConfigSchema {
    keys: &'static [ClientConfigKey],
    namespaces: &'static [ClientConfigNamespace],
    reserved: &'static [&'static str],
    /// The reserved keys a statement sets, sorted by key.
    statement_keys: &'static [ClientConfigStatementKey],
    /// The other names the driver reads for its properties, sorted by the name each refuses.
    aliases: &'static [ClientConfigAlias],
    stripped_prefix: Option<ClientConfigStrippedPrefix>,
    /// The prefix of the secret keys an operator names on this client, when it declares them.
    secret_key_prefix: Option<&'static str>,
    mutually_exclusive: Option<&'static [&'static str]>,
    /// Groups of keys of which a configuration must write exactly one complete group.
    required_key_groups: Option<&'static [&'static [&'static str]]>,
    /// The clauses of which a client writes exactly one, when it is written for one use.
    single_use: Option<&'static [ClientConfigBlock]>,
}

#[derive(Clone, Copy)]
enum ConfigValueStage {
    Declared,
    Rendered,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ClientConfigSchemaError {
    #[error("unknown client config key '{key}'")]
    UnknownKey { key: String },
    #[error("duplicate client config key '{key}'")]
    DuplicateKey { key: String },
    #[error("client config keys '{first}' and '{second}' are mutually exclusive")]
    MutuallyExclusive {
        first: &'static str,
        second: &'static str,
    },
    #[error("missing required client config key '{key}'")]
    MissingRequired { key: &'static str },
    #[error(
        "missing required client config choice: write {}",
        key_group_list(.groups)
    )]
    MissingKeyGroup {
        groups: &'static [&'static [&'static str]],
    },
    #[error("client config key '{key}' must be lowercase")]
    KeyCase { key: String },
    #[error("invalid client config key '{key}': expected {expected}")]
    InvalidValue { key: String, expected: &'static str },
    #[error("client config key '{key}' requires '{required}'")]
    RequiresKey {
        key: &'static str,
        required: &'static str,
    },
    #[error("client config key '{key}' requires '{address}' to use {scheme}")]
    RequiresScheme {
        key: &'static str,
        address: &'static str,
        scheme: &'static str,
    },
    #[error("client config key '{key}' must be a {} URL", .schemes.join(" or "))]
    Scheme {
        key: String,
        schemes: &'static [&'static str],
    },
    #[error(
        "client config key '{key}' must set the {option} query option once, to {}",
        .choices.join(" or ")
    )]
    QueryOption {
        key: String,
        option: &'static str,
        choices: &'static [&'static str],
    },
    #[error("client config key '{key}' requires '{address}' to set {option}={value}")]
    RequiresQuery {
        key: &'static str,
        address: &'static str,
        option: &'static str,
        value: &'static str,
    },
    #[error(
        "client config key '{key}' requires '{selector}' to be {}",
        .choices.join(" or ")
    )]
    RequiresChoice {
        key: &'static str,
        selector: &'static str,
        choices: &'static [&'static str],
    },
    #[error(
        "client config key '{key}' in {block} requires '{selector}' to be {}",
        .choices.join(" or ")
    )]
    EntityChoice {
        key: &'static str,
        block: ClientConfigBlock,
        selector: &'static str,
        choices: &'static [&'static str],
    },
    #[error("client config key '{key}' belongs in {expected}, found in {found}")]
    WrongBlock {
        key: String,
        expected: ClientConfigBlock,
        found: ClientConfigBlock,
    },
    #[error("{connector} CLIENT does not declare {block} settings")]
    UnsupportedBlock {
        connector: ConnectorKind,
        block: ClientConfigBlock,
    },
    #[error("{connector} CLIENT is written for one use: it cannot hold both {first} and {second}")]
    MixedUses {
        connector: ConnectorKind,
        first: ClientConfigBlock,
        second: ClientConfigBlock,
    },
    #[error("{connector} CLIENT is written for one use; add {}", use_list(.uses))]
    MissingUse {
        connector: ConnectorKind,
        uses: &'static [ClientConfigBlock],
    },
    #[error("missing required client config key '{key}' in {block}")]
    MissingUseKey {
        key: &'static str,
        block: ClientConfigBlock,
    },
    #[error("{entity} does not read client config key '{key}' in {block}")]
    KeyNotRead {
        key: &'static str,
        block: ClientConfigBlock,
        entity: ClientConfigEntity,
    },
    #[error("missing client config key '{key}' in {block}, required by {entity}")]
    MissingEntityKey {
        key: &'static str,
        block: ClientConfigBlock,
        entity: ClientConfigEntity,
    },
    #[error("client config key '{key}' is reserved for Nervix")]
    Reserved { key: String },
    #[error("client config key '{key}' is set by a statement; write {clause}")]
    SetByStatement { key: String, clause: &'static str },
    #[error(
        "client config key '{key}' is the driver's other name for '{accepted}'; write '{accepted}'"
    )]
    DriverAlias { key: String, accepted: &'static str },
    #[error(
        "client config key '{key}' is written under the driver's '{prefix}' prefix; write it \
         without the prefix"
    )]
    DriverPrefix { key: String, prefix: &'static str },
}

/// The clauses a client is written for one at a time, as its refusal and its reference name them.
fn use_list(uses: &[ClientConfigBlock]) -> String {
    let named: Vec<&str> = uses.iter().map(|block| block.keyword()).collect();
    named.join(" or ")
}

fn key_group_list(groups: &[&[&str]]) -> String {
    let parts: Vec<String> = groups
        .iter()
        .map(|group| match group {
            [single] => format!("'{single}'"),
            many => {
                let quoted: Vec<String> = many.iter().map(|k| format!("'{k}'")).collect();
                format!("all of {}", quoted.join(", "))
            }
        })
        .collect();
    parts.join(" or ")
}

const fn const_opt_key_groups_eq(left: Option<&[&[&str]]>, right: Option<&[&[&str]]>) -> bool {
    match (left, right) {
        (None, None) => true,
        (Some(l), Some(r)) => {
            if l.len() != r.len() {
                return false;
            }
            let mut i = 0;
            while i < l.len() {
                if !const_str_slice_eq(l[i], r[i]) {
                    return false;
                }
                i += 1;
            }
            true
        }
        _ => false,
    }
}

impl ClientConfigSchema {
    pub const fn const_eq(&self, other: &Self) -> bool {
        if self.keys.len() != other.keys.len()
            || self.namespaces.len() != other.namespaces.len()
            || !const_str_slice_eq(self.reserved, other.reserved)
            || self.statement_keys.len() != other.statement_keys.len()
            || self.aliases.len() != other.aliases.len()
            || !const_opt_str_eq(self.secret_key_prefix, other.secret_key_prefix)
            || !const_opt_str_slice_eq(self.mutually_exclusive, other.mutually_exclusive)
            || !const_opt_key_groups_eq(self.required_key_groups, other.required_key_groups)
            || !Self::same_uses(self.single_use, other.single_use)
        {
            return false;
        }
        let stripped_eq = match (self.stripped_prefix, other.stripped_prefix) {
            (None, None) => true,
            (Some(left), Some(right)) => left.const_eq(right),
            _ => false,
        };
        if !stripped_eq {
            return false;
        }
        let mut index = 0;
        while index < self.keys.len() {
            if !self.keys[index].const_eq(&other.keys[index]) {
                return false;
            }
            index += 1;
        }
        let mut index = 0;
        while index < self.namespaces.len() {
            if !self.namespaces[index].const_eq(other.namespaces[index]) {
                return false;
            }
            index += 1;
        }
        let mut index = 0;
        while index < self.statement_keys.len() {
            if !self.statement_keys[index].const_eq(other.statement_keys[index]) {
                return false;
            }
            index += 1;
        }
        let mut index = 0;
        while index < self.aliases.len() {
            if !self.aliases[index].const_eq(other.aliases[index]) {
                return false;
            }
            index += 1;
        }
        true
    }

    /// Keys are sorted and unique at construction, so lookup is binary rather than a scan.
    pub const fn new(
        keys: &'static [ClientConfigKey],
        namespaces: &'static [ClientConfigNamespace],
        reserved: &'static [&'static str],
    ) -> Self {
        let mut index = 1;
        while index < keys.len() {
            assert!(Self::name_precedes(keys[index - 1].name, keys[index].name));
            index += 1;
        }
        let mut index = 0;
        while index < keys.len() {
            if let ClientConfigPresence::OptionalForQuery {
                address,
                option,
                value,
            } = keys[index].presence
            {
                assert!(Self::owns_choice(keys, address, option, value));
            }
            if let Some(ClientConfigChoice { selector, choices }) = keys[index].choice {
                assert!(Self::selects_choices(keys, selector, choices));
            }
            index += 1;
        }
        Self {
            keys,
            namespaces,
            reserved,
            statement_keys: &[],
            aliases: &[],
            stripped_prefix: None,
            secret_key_prefix: None,
            mutually_exclusive: None,
            required_key_groups: None,
            single_use: None,
        }
    }

    /// Declares a family of secret keys: the operator names each one after `prefix`, and each holds
    /// a string that a statement reads by the whole key.
    ///
    /// Nervix owns these keys, so this is not a delegated namespace: no driver reads them, and a
    /// client that declares them stays strict about every other key. Inspection masks each one as
    /// it does any key without a public declaration.
    pub const fn with_secret_keys(self, prefix: &'static str) -> Self {
        Self {
            secret_key_prefix: Some(prefix),
            ..self
        }
    }

    /// Declares keys of which an authored or rendered configuration may hold at most one.
    /// Names are sorted, unique and declared by this schema.
    ///
    /// ```
    /// use nervix_connector_declarations::{
    ///     ClientConfigKey as K, ClientConfigSchema, ClientConfigValue as V,
    /// };
    /// const SCHEMA: ClientConfigSchema = ClientConfigSchema::new(
    ///     &[K::optional("key", V::String), K::optional("token", V::String)], &[], &[],
    /// ).with_mutually_exclusive(&["key", "token"]);
    /// assert_eq!(SCHEMA.mutually_exclusive_keys(), Some(["key", "token"].as_slice()));
    /// ```
    ///
    /// A constraint cannot name a key outside its declaration:
    ///
    /// ```compile_fail
    /// use nervix_connector_declarations::{
    ///     ClientConfigKey as K, ClientConfigSchema, ClientConfigValue as V,
    /// };
    /// const SCHEMA: ClientConfigSchema = ClientConfigSchema::new(
    ///     &[K::optional("token", V::String)], &[], &[],
    /// ).with_mutually_exclusive(&["key", "token"]);
    /// ```
    pub const fn with_mutually_exclusive(mut self, keys: &'static [&'static str]) -> Self {
        assert!(
            keys.len() >= 2,
            "an exclusion group names at least two keys"
        );
        let mut index = 0;
        while index < keys.len() {
            assert!(
                Self::declares(self.keys, keys[index]),
                "an exclusion key is declared"
            );
            if index > 0 {
                assert!(
                    Self::name_precedes(keys[index - 1], keys[index]),
                    "exclusion keys are sorted and unique"
                );
            }
            index += 1;
        }
        self.mutually_exclusive = Some(keys);
        self
    }

    /// The declared group from which a client may set at most one key.
    pub const fn mutually_exclusive_keys(self) -> Option<&'static [&'static str]> {
        self.mutually_exclusive
    }

    /// Declares disjoint groups of optional global keys of which an authored or rendered
    /// configuration must supply exactly one complete group.
    pub const fn with_required_key_groups(
        mut self,
        groups: &'static [&'static [&'static str]],
    ) -> Self {
        assert!(groups.len() >= 2, "a choice names at least two key groups");
        let mut group_idx = 0;
        while group_idx < groups.len() {
            let group = groups[group_idx];
            assert!(!group.is_empty(), "every key group names at least one key");
            let mut key_idx = 0;
            while key_idx < group.len() {
                assert!(
                    Self::declares(self.keys, group[key_idx]),
                    "every group key is declared"
                );
                if key_idx > 0 {
                    assert!(
                        Self::name_precedes(group[key_idx - 1], group[key_idx]),
                        "keys within a group are sorted and unique"
                    );
                }
                let mut prior_group = 0;
                while prior_group < group_idx {
                    assert!(
                        !Self::holds_name(groups[prior_group], group[key_idx]),
                        "required key groups must be disjoint"
                    );
                    prior_group += 1;
                }
                key_idx += 1;
            }
            group_idx += 1;
        }
        self.required_key_groups = Some(groups);
        self
    }

    /// The declared groups of which a client must supply exactly one complete group.
    pub const fn required_key_groups(self) -> Option<&'static [&'static [&'static str]]> {
        self.required_key_groups
    }

    /// Declares that a client of this connector is written for one use: it writes exactly one of
    /// `uses`, with every setting that clause requires. Each use declares a key of its own.
    ///
    /// ```
    /// use nervix_connector_declarations::{
    ///     ClientConfigBlock as B, ClientConfigKey as K, ClientConfigReaders as R,
    ///     ClientConfigSchema,
    /// };
    /// const SCHEMA: ClientConfigSchema = ClientConfigSchema::new(
    ///     &[K::TIMEOUT.as_required().in_block(B::Emitter, R::All)], &[], &[],
    /// ).with_single_use(&[B::Emitter]);
    /// assert_eq!(SCHEMA.single_use(), Some([B::Emitter].as_slice()));
    /// ```
    ///
    /// The shared settings are no use:
    ///
    /// ```compile_fail
    /// use nervix_connector_declarations::{
    ///     ClientConfigBlock as B, ClientConfigKey as K, ClientConfigSchema,
    /// };
    /// const SCHEMA: ClientConfigSchema = ClientConfigSchema::new(&[K::TIMEOUT], &[], &[])
    ///     .with_single_use(&[B::Global]);
    /// ```
    pub const fn with_single_use(mut self, uses: &'static [ClientConfigBlock]) -> Self {
        assert!(!uses.is_empty(), "a single-use client has at least one use");
        let mut index = 0;
        while index < uses.len() {
            assert!(
                !uses[index].const_eq(ClientConfigBlock::Global),
                "the shared settings are no use of their own"
            );
            assert!(
                Self::declares_in(self.keys, uses[index]),
                "each use declares a setting"
            );
            let mut earlier = 0;
            while earlier < index {
                assert!(
                    !uses[earlier].const_eq(uses[index]),
                    "each use is named once"
                );
                earlier += 1;
            }
            index += 1;
        }
        self.single_use = Some(uses);
        self
    }

    /// The clauses of which a client writes exactly one, when its connector declares it for one
    /// use.
    pub const fn single_use(self) -> Option<&'static [ClientConfigBlock]> {
        self.single_use
    }

    /// Whether every client of this connector mounts a resource, because a setting it always
    /// writes names a file that is taken only from there.
    ///
    /// ```
    /// use nervix_connector_declarations::{ClientConfigKey as K, ClientConfigSchema};
    /// const OPTIONAL: ClientConfigSchema =
    ///     ClientConfigSchema::new(&[K::TLS_CA.from_mount()], &[], &[]);
    /// const REQUIRED: ClientConfigSchema =
    ///     ClientConfigSchema::new(&[K::TLS_CA.from_mount().as_required()], &[], &[]);
    /// assert!(!OPTIONAL.requires_mount());
    /// assert!(REQUIRED.requires_mount());
    /// ```
    pub fn requires_mount(self) -> bool {
        self.keys
            .iter()
            .any(|key| key.mounted && matches!(key.presence, ClientConfigPresence::Required))
            || self.required_key_groups.is_some_and(|groups| {
                groups.iter().all(|group| {
                    group
                        .iter()
                        .any(|name| self.key(name).is_some_and(|key| key.mounted))
                })
            })
    }

    /// Declares the reserved keys a statement sets: `keys`, sorted by key, each one reserved.
    pub const fn with_statement_keys(self, keys: &'static [ClientConfigStatementKey]) -> Self {
        let mut index = 0;
        while index < keys.len() {
            assert!(Self::holds_name(self.reserved, keys[index].key));
            if index > 0 {
                assert!(Self::name_precedes(keys[index - 1].key, keys[index].key));
            }
            index += 1;
        }
        Self {
            statement_keys: keys,
            ..self
        }
    }

    /// Declares the other names the driver reads for its properties: `aliases`, sorted by the name
    /// each refuses, and the prefix the driver strips from a key before reading it, if it strips
    /// one.
    pub const fn with_driver_aliases(
        self,
        aliases: &'static [ClientConfigAlias],
        stripped_prefix: Option<ClientConfigStrippedPrefix>,
    ) -> Self {
        let mut index = 1;
        while index < aliases.len() {
            assert!(Self::name_precedes(
                aliases[index - 1].alias,
                aliases[index].alias
            ));
            index += 1;
        }
        let mut index = 0;
        while index < aliases.len() {
            let ClientConfigAlias { alias, accepted } = aliases[index];
            // A refused name is no key this schema declares or reserves, and no pair refuses the
            // name another accepts, so each property resolves to its accepted name in one step.
            assert!(!Self::same_name(alias, accepted));
            assert!(!Self::declares(self.keys, alias));
            assert!(!Self::holds_name(self.reserved, alias));
            assert!(!Self::refuses_alias(aliases, accepted));
            index += 1;
        }
        if let Some(stripped) = stripped_prefix {
            self.assert_stripped_prefix(aliases, stripped);
        }
        Self {
            aliases,
            stripped_prefix,
            ..self
        }
    }

    /// Holds a stripped prefix to its declaration: its own properties are sorted and written under
    /// it, and no other name this schema declares, reserves, refuses or accepts is written under
    /// it.
    const fn assert_stripped_prefix(
        self,
        aliases: &[ClientConfigAlias],
        stripped: ClientConfigStrippedPrefix,
    ) {
        let ClientConfigStrippedPrefix { prefix, properties } = stripped;
        let mut index = 0;
        while index < properties.len() {
            assert!(Self::begins_with(properties[index], prefix));
            if index > 0 {
                assert!(Self::name_precedes(
                    properties[index - 1],
                    properties[index]
                ));
            }
            index += 1;
        }
        let mut index = 0;
        while index < self.keys.len() {
            let name = self.keys[index].name;
            assert!(!Self::begins_with(name, prefix) || Self::holds_name(properties, name));
            index += 1;
        }
        let mut index = 0;
        while index < self.reserved.len() {
            let name = self.reserved[index];
            assert!(!Self::begins_with(name, prefix) || Self::holds_name(properties, name));
            index += 1;
        }
        let mut index = 0;
        while index < aliases.len() {
            let ClientConfigAlias { alias, accepted } = aliases[index];
            assert!(!Self::begins_with(alias, prefix));
            assert!(!Self::begins_with(accepted, prefix) || Self::holds_name(properties, accepted));
            index += 1;
        }
    }

    /// Whether `keys` declares `name`.
    const fn declares(keys: &[ClientConfigKey], name: &str) -> bool {
        let mut index = 0;
        while index < keys.len() {
            if Self::same_name(keys[index].name, name) {
                return true;
            }
            index += 1;
        }
        false
    }

    /// Whether `keys` declares a setting written in `block`.
    const fn declares_in(keys: &[ClientConfigKey], block: ClientConfigBlock) -> bool {
        let mut index = 0;
        while index < keys.len() {
            if keys[index].block.const_eq(block) {
                return true;
            }
            index += 1;
        }
        false
    }

    /// Whether two schemas declare the same uses in the same order.
    const fn same_uses(
        left: Option<&[ClientConfigBlock]>,
        right: Option<&[ClientConfigBlock]>,
    ) -> bool {
        let (left, right) = match (left, right) {
            (None, None) => return true,
            (Some(left), Some(right)) => (left, right),
            _ => return false,
        };
        if left.len() != right.len() {
            return false;
        }
        let mut index = 0;
        while index < left.len() {
            if !left[index].const_eq(right[index]) {
                return false;
            }
            index += 1;
        }
        true
    }

    /// Whether one of `aliases` refuses `name`.
    const fn refuses_alias(aliases: &[ClientConfigAlias], name: &str) -> bool {
        let mut index = 0;
        while index < aliases.len() {
            if Self::same_name(aliases[index].alias, name) {
                return true;
            }
            index += 1;
        }
        false
    }

    /// Whether `names` holds `name`.
    const fn holds_name(names: &[&str], name: &str) -> bool {
        let mut index = 0;
        while index < names.len() {
            if Self::same_name(names[index], name) {
                return true;
            }
            index += 1;
        }
        false
    }

    /// Whether `name` is written under `prefix`.
    const fn begins_with(name: &str, prefix: &str) -> bool {
        let name = name.as_bytes();
        let prefix = prefix.as_bytes();
        if name.len() < prefix.len() {
            return false;
        }
        let mut index = 0;
        while index < prefix.len() {
            if name[index] != prefix[index] {
                return false;
            }
            index += 1;
        }
        true
    }

    /// Whether `address` is a driver URL whose Nervix-owned `option` offers `value`, which a key
    /// conditioned on that choice requires of its declaration.
    const fn owns_choice(
        keys: &'static [ClientConfigKey],
        address: &str,
        option: &str,
        value: &str,
    ) -> bool {
        let mut key = 0;
        while key < keys.len() {
            if let ClientConfigValue::DriverUrl(url) = keys[key].value
                && Self::same_name(keys[key].name, address)
                && Self::offers_choice(url.owned, option, value)
            {
                return true;
            }
            key += 1;
        }
        false
    }

    /// Whether one of `owned` is `option` with `value` among its choices.
    const fn offers_choice(owned: &[OwnedQueryOption], option: &str, value: &str) -> bool {
        let mut index = 0;
        while index < owned.len() {
            if Self::same_name(owned[index].name, option)
                && Self::holds_name(owned[index].choices, value)
            {
                return true;
            }
            index += 1;
        }
        false
    }

    /// Whether `selector` is a choice key that offers every one of `choices`, or a Boolean key and
    /// every one of `choices` is `true` or `false`, which a key conditioned on them requires of its
    /// declaration.
    const fn selects_choices(
        keys: &'static [ClientConfigKey],
        selector: &str,
        choices: &[&str],
    ) -> bool {
        const BOOLEANS: &[&str] = &["false", "true"];
        let mut key = 0;
        while key < keys.len() {
            if Self::same_name(keys[key].name, selector) {
                let offered = match keys[key].value {
                    ClientConfigValue::Choice(offered) => offered,
                    ClientConfigValue::Boolean => BOOLEANS,
                    _ => return false,
                };
                let mut choice = 0;
                while choice < choices.len() {
                    if !Self::holds_name(offered, choices[choice]) {
                        return false;
                    }
                    choice += 1;
                }
                return true;
            }
            key += 1;
        }
        false
    }

    const fn same_name(left: &str, right: &str) -> bool {
        !Self::name_precedes(left, right) && !Self::name_precedes(right, left)
    }

    const fn name_precedes(left: &str, right: &str) -> bool {
        let left = left.as_bytes();
        let right = right.as_bytes();
        let mut index = 0;
        while index < left.len() && index < right.len() {
            if left[index] != right[index] {
                return left[index] < right[index];
            }
            index += 1;
        }
        left.len() < right.len()
    }

    pub const fn keys(self) -> &'static [ClientConfigKey] {
        self.keys
    }

    pub const fn namespaces(self) -> &'static [ClientConfigNamespace] {
        self.namespaces
    }

    pub const fn reserved(self) -> &'static [&'static str] {
        self.reserved
    }

    pub const fn statement_keys(self) -> &'static [ClientConfigStatementKey] {
        self.statement_keys
    }

    pub const fn aliases(self) -> &'static [ClientConfigAlias] {
        self.aliases
    }

    pub const fn stripped_prefix(self) -> Option<ClientConfigStrippedPrefix> {
        self.stripped_prefix
    }

    /// The refusal of the reserved key `key`, which names the clause that sets it when a statement
    /// does.
    fn reserved_refusal(self, key: &str) -> ClientConfigSchemaError {
        let declared = self
            .statement_keys
            .binary_search_by_key(&key, |statement_key| statement_key.key);
        match declared {
            Ok(index) => ClientConfigSchemaError::SetByStatement {
                key: key.to_string(),
                clause: self.statement_keys[index].clause,
            },
            Err(_) => ClientConfigSchemaError::Reserved {
                key: key.to_string(),
            },
        }
    }

    /// The pair that refuses `name`, if the driver reads `name` as another name for a property this
    /// schema accepts under one.
    fn alias(self, name: &str) -> Option<&'static ClientConfigAlias> {
        match self
            .aliases
            .binary_search_by_key(&name, |alias| alias.alias)
        {
            Ok(index) => Some(&self.aliases[index]),
            Err(_) => None,
        }
    }

    /// Refuses `key` when the driver reads it as another name for a property: a name a declared
    /// pair refuses, or a key written under the prefix the driver strips.
    fn refuse_driver_alias(self, key: &str) -> Result<(), Report<ClientConfigSchemaError>> {
        if let Some(alias) = self.alias(key) {
            return Err(Report::new(ClientConfigSchemaError::DriverAlias {
                key: key.to_string(),
                accepted: alias.accepted,
            }));
        }
        let Some(stripped) = self.stripped_prefix else {
            return Ok(());
        };
        if !stripped.applies_to(key) {
            return Ok(());
        }
        Err(Report::new(ClientConfigSchemaError::DriverPrefix {
            key: key.to_string(),
            prefix: stripped.prefix,
        }))
    }

    /// The prefix of the secret keys an operator names on this client, when it declares them.
    pub const fn secret_key_prefix(self) -> Option<&'static str> {
        self.secret_key_prefix
    }

    /// Whether `key` belongs to this schema's declared `with_secret_keys` family.
    pub fn is_declared_secret_key(self, key: &str) -> bool {
        self.names_secret_key(key)
    }

    /// The summary is derived from the same per-key and namespace declarations as validation.
    pub fn ownership_label(self) -> &'static str {
        if !self.namespaces.is_empty() {
            "declared keys and driver-delegated property namespaces"
        } else if self.keys.iter().any(|key| {
            matches!(
                key.value,
                ClientConfigValue::DriverAddress | ClientConfigValue::DriverUrl(_)
            )
        }) {
            "Nervix; address query delegated to driver"
        } else {
            "Nervix"
        }
    }

    pub fn key(self, name: &str) -> Option<&'static ClientConfigKey> {
        match self.keys.binary_search_by_key(&name, |key| key.name) {
            Ok(index) => Some(&self.keys[index]),
            Err(_) => None,
        }
    }

    /// How a Plexus client configuration block writes `key` for this client.
    ///
    /// Declared keys follow [`ClientConfigKey::written_form`]; undeclared keys (delegated driver
    /// namespaces, operator-named secret keys, and any unknown key carried by a Model) are written
    /// quoted.
    pub fn key_written_form(self, key: &str) -> ClientConfigKeyWrittenForm {
        match self.key(key) {
            Some(declared) => declared.written_form(),
            None => ClientConfigKeyWrittenForm::Quoted,
        }
    }

    /// Whether `block` of this client accepts `key` written as a quoted string literal in Plexus.
    ///
    /// A quoted key is accepted only when it is:
    /// - a declared key of `block` whose written form is [`ClientConfigKeyWrittenForm::Quoted`]
    ///   (a driver-owned key or a Nervix-owned non-word key such as `oauth2-server-uri`),
    /// - a key under a declared delegated driver namespace (on blocks other than `QUERY`), or
    /// - a key in the client's declared `with_secret_keys` family in `CONFIG` (`Global`).
    ///
    /// Every other quoted key — including the previous quoted spelling of a Nervix keyword and
    /// every quoted key on a strict client — is refused by the parser.
    ///
    /// ```
    /// use nervix_connector_declarations::{
    ///     ClientConfigBlock as B, ClientConfigKey as K, ClientConfigNamespace as N,
    ///     ClientConfigSchema, ClientConfigValue as V,
    /// };
    /// const SCHEMA: ClientConfigSchema = ClientConfigSchema::new(
    ///     &[
    ///         K::optional("endpoint", V::String),
    ///         K::optional("oauth2-server-uri", V::String),
    ///         K::optional("scope", V::String).driver(),
    ///     ],
    ///     &[N::Prefix("s3.")],
    ///     &[],
    /// ).with_secret_keys("secret.");
    /// assert!(!SCHEMA.accepts_quoted_key(B::Global, "endpoint"));
    /// assert!(SCHEMA.accepts_quoted_key(B::Global, "oauth2-server-uri"));
    /// assert!(SCHEMA.accepts_quoted_key(B::Global, "scope"));
    /// assert!(SCHEMA.accepts_quoted_key(B::Global, "s3.sse.type"));
    /// assert!(SCHEMA.accepts_quoted_key(B::Global, "secret.api_key"));
    /// assert!(!SCHEMA.accepts_quoted_key(B::Ingestor, "secret.api_key"));
    /// assert!(!SCHEMA.accepts_quoted_key(B::Global, "unknown"));
    /// ```
    pub fn accepts_quoted_key(self, block: ClientConfigBlock, key: &str) -> bool {
        if let Some(declared) = self.key(key) {
            return declared.block == block
                && declared.written_form() == ClientConfigKeyWrittenForm::Quoted;
        }
        if block == ClientConfigBlock::Global && self.names_secret_key(key) {
            return true;
        }
        block != ClientConfigBlock::Query && self.delegates(key)
    }

    /// Whether `value`, written for `choice`'s selector, selects one of its choices. A Boolean
    /// selector selects its `true` or `false` in any case, as a Boolean value is written; a choice
    /// key selects a choice as it is spelled.
    fn selects(self, choice: ClientConfigChoice, value: &str) -> bool {
        let selector = self.key(choice.selector).assured(
            "`new` refuses a key conditioned on a selector this schema does not declare as a \
             choice or Boolean key",
        );
        match selector.value {
            ClientConfigValue::Boolean => choice
                .choices
                .iter()
                .any(|boolean| boolean.eq_ignore_ascii_case(value)),
            _ => choice.choices.contains(&value),
        }
    }

    /// Whether `key` lies in one of the driver-delegated property namespaces of this schema.
    pub fn delegates(self, key: &str) -> bool {
        self.namespaces
            .iter()
            .any(|namespace| namespace.accepts(key))
    }

    /// Whether `key` is a key of the family `with_secret_keys` declares: its prefix and a name.
    fn names_secret_key(self, key: &str) -> bool {
        let Some(prefix) = self.secret_key_prefix else {
            return false;
        };
        match key.strip_prefix(prefix) {
            Some(name) => !name.is_empty(),
            None => false,
        }
    }

    /// Whether `key` holds a value no inspection prints, which is what lets a statement read it by
    /// name instead of writing the value itself.
    pub fn is_secret(self, key: &str) -> bool {
        if self.names_secret_key(key) {
            return true;
        }
        match self.key(key) {
            Some(declared) => declared.confidential,
            None => false,
        }
    }

    pub fn validate(
        self,
        entries: &[ClientConfigEntry],
    ) -> Result<(), Report<ClientConfigSchemaError>> {
        self.validate_at(entries, ConfigValueStage::Declared)
    }

    pub fn validate_rendered(
        self,
        entries: &[ClientConfigEntry],
    ) -> Result<(), Report<ClientConfigSchemaError>> {
        self.validate_at(entries, ConfigValueStage::Rendered)
    }

    /// Whether this connector declares settings the operator can put in the block.
    pub fn supports_block(self, block: ClientConfigBlock) -> bool {
        block == ClientConfigBlock::Global
            || self.keys.iter().any(|key| key.block == block)
            || (block != ClientConfigBlock::Query && !self.namespaces.is_empty())
    }

    /// Holds a client that is written for one use to exactly one use clause, one its connector
    /// declares, with every setting that use requires.
    fn validate_single_use(
        self,
        connector: ConnectorKind,
        config: &ClientConfig,
    ) -> Result<(), Report<ClientConfigSchemaError>> {
        let Some(uses) = self.single_use else {
            return Ok(());
        };
        let mut chosen: Option<(ClientConfigBlock, &[ClientConfigEntry])> = None;
        for (block, written) in config.blocks() {
            if block == ClientConfigBlock::Global {
                continue;
            }
            if !uses.contains(&block) {
                return Err(Report::new(ClientConfigSchemaError::UnsupportedBlock {
                    connector,
                    block,
                }));
            }
            if let Some((first, _)) = chosen {
                return Err(Report::new(ClientConfigSchemaError::MixedUses {
                    connector,
                    first,
                    second: block,
                }));
            }
            chosen = Some((block, written));
        }
        let Some((block, written)) = chosen else {
            return Err(Report::new(ClientConfigSchemaError::MissingUse {
                connector,
                uses,
            }));
        };
        for key in self.keys {
            let required = key.block == block
                && key.readers == ClientConfigReaders::All
                && key.presence == ClientConfigPresence::Required;
            // A use clause holds at most the few settings its connector declares for it.
            if required && !written.iter().any(|entry| entry.key == key.name) {
                return Err(Report::new(ClientConfigSchemaError::MissingUseKey {
                    key: key.name,
                    block,
                }));
            }
        }
        Ok(())
    }

    /// Checks the authored placement and each combination a client can pass to a connector.
    pub fn validate_blocks(
        self,
        connector: ConnectorKind,
        config: &ClientConfig,
    ) -> Result<(), Report<ClientConfigSchemaError>> {
        for (block, written) in config.blocks() {
            if block == ClientConfigBlock::Query && !self.supports_block(block) {
                return Err(Report::new(ClientConfigSchemaError::UnsupportedBlock {
                    connector,
                    block,
                }));
            }
            for entry in written {
                let expected = match self.key(&entry.key) {
                    Some(key) => key.block,
                    None if self.names_secret_key(&entry.key) => ClientConfigBlock::Global,
                    None => continue,
                };
                if expected != block {
                    return Err(Report::new(ClientConfigSchemaError::WrongBlock {
                        key: entry.key.clone(),
                        expected,
                        found: block,
                    }));
                }
            }
        }
        for (block, written) in config.blocks() {
            if block == ClientConfigBlock::Global || !written.is_empty() {
                self.validate(&config.entries_for(block))?;
            }
        }
        self.validate_single_use(connector, config)
    }

    /// Checks the written shared and use-specific keys visible to a binding.
    pub fn validate_entity_readers(
        self,
        entries: &[ClientConfigEntry],
        entity: ClientConfigEntity,
    ) -> Result<(), Report<ClientConfigSchemaError>> {
        for entry in entries {
            let Some(key) = self.key(&entry.key) else {
                continue;
            };
            if !key.visible_to(entity) {
                return Err(Report::new(ClientConfigSchemaError::KeyNotRead {
                    key: key.name,
                    block: key.block,
                    entity,
                }));
            }
        }
        Ok(())
    }

    /// Requires the keys the entity reads under the chosen client settings.
    pub fn validate_entity_requirements(
        self,
        entries: &[ClientConfigEntry],
        entity: ClientConfigEntity,
    ) -> Result<(), Report<ClientConfigSchemaError>> {
        let written = |name: &str| {
            entries
                .iter()
                .find(|entry| entry.key == name)
                .map(|entry| entry.value.as_str())
        };
        for key in self.keys {
            if key.visible_to(entity)
                && written(key.name).is_none()
                && key.required_by(written, |choice, value| self.selects(choice, value))
            {
                return Err(Report::new(ClientConfigSchemaError::MissingEntityKey {
                    key: key.name,
                    block: key.block,
                    entity,
                }));
            }
        }
        Ok(())
    }

    fn validate_at(
        self,
        entries: &[ClientConfigEntry],
        stage: ConfigValueStage,
    ) -> Result<(), Report<ClientConfigSchemaError>> {
        let mut values = BTreeMap::new();
        for entry in entries {
            match values.entry(entry.key.as_str()) {
                Entry::Vacant(place) => {
                    place.insert(entry.value.as_str());
                }
                Entry::Occupied(_) => {
                    return Err(Report::new(ClientConfigSchemaError::DuplicateKey {
                        key: entry.key.clone(),
                    }));
                }
            }
            if entry.key.bytes().any(|byte| byte.is_ascii_uppercase()) {
                return Err(Report::new(ClientConfigSchemaError::KeyCase {
                    key: entry.key.clone(),
                }));
            }
            if self.reserved.contains(&entry.key.as_str()) {
                return Err(Report::new(self.reserved_refusal(&entry.key)));
            }
            self.refuse_driver_alias(&entry.key)?;
            let Some(key) = self.key(&entry.key) else {
                if self.delegates(&entry.key) || self.names_secret_key(&entry.key) {
                    continue;
                }
                return Err(Report::new(ClientConfigSchemaError::UnknownKey {
                    key: entry.key.clone(),
                }));
            };
            // A declaration retains its mount/instance template. The existing renderer compiles
            // it before commit and validate_rendered holds the resulting value to the same type.
            if matches!(stage, ConfigValueStage::Declared) && entry.value.contains("{{") {
                continue;
            }
            if key.owner == ClientConfigOwner::Nervix {
                key.validate(&entry.value)?;
            }
        }
        for key in self.keys {
            if key.presence == ClientConfigPresence::Required
                && key.required_without_entity()
                && !values.contains_key(key.name)
                && key.required_by(
                    |name| values.get(name).copied(),
                    |choice, value| self.selects(choice, value),
                )
            {
                return Err(Report::new(ClientConfigSchemaError::MissingRequired {
                    key: key.name,
                }));
            }
        }
        self.validate_exclusion(&values)?;
        self.validate_required_key_groups(&values)?;
        self.validate_identity_pair(&values)?;
        self.validate_conditional_presence(&values, stage)?;
        self.validate_query_presence(&values, stage)?;
        self.validate_choice_presence(&values, stage)
    }

    /// Holds each key conditioned on a choice key to what that key selects.
    fn validate_choice_presence(
        self,
        values: &BTreeMap<&str, &str>,
        stage: ConfigValueStage,
    ) -> Result<(), Report<ClientConfigSchemaError>> {
        for key in self.keys {
            let Some(ClientConfigChoice { selector, choices }) = key.choice else {
                continue;
            };
            if !values.contains_key(key.name) {
                continue;
            }
            let refused = || {
                Report::new(ClientConfigSchemaError::RequiresChoice {
                    key: key.name,
                    selector,
                    choices,
                })
            };
            let Some(selected) = values.get(selector) else {
                return Err(refused());
            };
            if matches!(stage, ConfigValueStage::Declared) && selected.contains("{{") {
                continue;
            }
            if !self.selects(ClientConfigChoice { selector, choices }, selected) {
                return Err(refused());
            }
        }
        Ok(())
    }

    fn validate_exclusion(
        self,
        values: &BTreeMap<&str, &str>,
    ) -> Result<(), Report<ClientConfigSchemaError>> {
        let Some(keys) = self.mutually_exclusive else {
            return Ok(());
        };
        let mut selected = None;
        for &key in keys {
            if !values.contains_key(key) {
                continue;
            }
            if let Some(first) = selected {
                return Err(Report::new(ClientConfigSchemaError::MutuallyExclusive {
                    first,
                    second: key,
                }));
            }
            selected = Some(key);
        }
        Ok(())
    }

    fn validate_required_key_groups(
        self,
        values: &BTreeMap<&str, &str>,
    ) -> Result<(), Report<ClientConfigSchemaError>> {
        let Some(groups) = self.required_key_groups else {
            return Ok(());
        };
        let mut chosen: Option<(&'static [&'static str], &'static str)> = None;
        for &group in groups {
            let Some(&first_present) = group.iter().find(|&&key| values.contains_key(key)) else {
                continue;
            };
            if let Some((_, prior_key)) = chosen {
                return Err(Report::new(ClientConfigSchemaError::MutuallyExclusive {
                    first: prior_key,
                    second: first_present,
                }));
            }
            chosen = Some((group, first_present));
        }
        let Some((group, first_present)) = chosen else {
            return Err(Report::new(ClientConfigSchemaError::MissingKeyGroup {
                groups,
            }));
        };
        for &key in group {
            if !values.contains_key(key) {
                return Err(Report::new(ClientConfigSchemaError::RequiresKey {
                    key: first_present,
                    required: key,
                }));
            }
        }
        Ok(())
    }

    /// Holds each key conditioned on a Nervix-owned query option to the choice its address sets.
    fn validate_query_presence(
        self,
        values: &BTreeMap<&str, &str>,
        stage: ConfigValueStage,
    ) -> Result<(), Report<ClientConfigSchemaError>> {
        for key in self.keys {
            let ClientConfigPresence::OptionalForQuery {
                address,
                option,
                value,
            } = key.presence
            else {
                continue;
            };
            if !values.contains_key(key.name) {
                continue;
            }
            let refused = || {
                Report::new(ClientConfigSchemaError::RequiresQuery {
                    key: key.name,
                    address,
                    option,
                    value,
                })
            };
            let Some(written) = values.get(address) else {
                return Err(refused());
            };
            if matches!(stage, ConfigValueStage::Declared) && written.contains("{{") {
                continue;
            }
            let owned = self
                .owned_option(address, option)
                .assured("the schema constructor checked that the address owns this option");
            let parsed = Url::parse(written).change_context_lazy(|| {
                ClientConfigSchemaError::InvalidValue {
                    key: address.to_string(),
                    expected: "URL",
                }
            })?;
            if owned.value_in(address, &parsed)? != value {
                return Err(refused());
            }
        }
        Ok(())
    }

    /// The Nervix-owned query option `option` of the driver URL key `address`, if it declares one.
    fn owned_option(self, address: &str, option: &str) -> Option<OwnedQueryOption> {
        let ClientConfigValue::DriverUrl(url) = self.key(address)?.value else {
            return None;
        };
        url.owned_option(option)
    }

    fn validate_conditional_presence(
        self,
        values: &BTreeMap<&str, &str>,
        stage: ConfigValueStage,
    ) -> Result<(), Report<ClientConfigSchemaError>> {
        for key in self.keys {
            let (address, scheme) = match key.presence {
                ClientConfigPresence::RequiredForScheme { address, scheme }
                | ClientConfigPresence::OptionalForScheme { address, scheme }
                | ClientConfigPresence::ExactlyForScheme { address, scheme } => (address, scheme),
                _ => continue,
            };
            let present = values.contains_key(key.name);
            if matches!(key.presence, ClientConfigPresence::RequiredForScheme { .. }) && present
                || matches!(key.presence, ClientConfigPresence::OptionalForScheme { .. })
                    && !present
            {
                continue;
            }
            let Some(value) = values.get(address) else {
                continue;
            };
            if matches!(stage, ConfigValueStage::Declared) && value.contains("{{") {
                continue;
            }
            let parsed = Url::parse(value).change_context_lazy(|| {
                ClientConfigSchemaError::InvalidValue {
                    key: address.to_string(),
                    expected: "URL",
                }
            })?;
            match key.presence {
                ClientConfigPresence::RequiredForScheme { .. }
                    if parsed.scheme() == scheme && key.required_without_entity() =>
                {
                    return Err(Report::new(ClientConfigSchemaError::RequiresKey {
                        key: address,
                        required: key.name,
                    }));
                }
                ClientConfigPresence::OptionalForScheme { .. } if parsed.scheme() != scheme => {
                    return Err(Report::new(ClientConfigSchemaError::RequiresScheme {
                        key: key.name,
                        address,
                        scheme,
                    }));
                }
                ClientConfigPresence::ExactlyForScheme { .. }
                    if present && parsed.scheme() != scheme =>
                {
                    return Err(Report::new(ClientConfigSchemaError::RequiresScheme {
                        key: key.name,
                        address,
                        scheme,
                    }));
                }
                ClientConfigPresence::ExactlyForScheme { .. }
                    if !present && parsed.scheme() == scheme && key.required_without_entity() =>
                {
                    return Err(Report::new(ClientConfigSchemaError::RequiresKey {
                        key: address,
                        required: key.name,
                    }));
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn validate_identity_pair(
        self,
        values: &BTreeMap<&str, &str>,
    ) -> Result<(), Report<ClientConfigSchemaError>> {
        let certificate = self
            .keys
            .iter()
            .find(|key| key.value == ClientConfigValue::File(ClientConfigFile::Certificate));
        let private_key = self
            .keys
            .iter()
            .find(|key| key.value == ClientConfigValue::File(ClientConfigFile::PrivateKey));
        if let (Some(certificate), Some(private_key)) = (certificate, private_key) {
            for (key, required) in [
                (certificate.name, private_key.name),
                (private_key.name, certificate.name),
            ] {
                if values.contains_key(key) && !values.contains_key(required) {
                    return Err(Report::new(ClientConfigSchemaError::RequiresKey {
                        key,
                        required,
                    }));
                }
            }
        }
        Ok(())
    }

    /// The effective configuration retains authored values and fills only omitted defaults.
    /// This projection never changes the stored entries or their complete serialization.
    pub fn effective_entries(self, entries: &[ClientConfigEntry]) -> Vec<ClientConfigEntry> {
        Self::apply_defaults(entries, self.keys.iter())
    }

    /// Defaults belong to the same block as an explicitly written setting.
    pub fn effective_block_entries(
        self,
        block: ClientConfigBlock,
        entries: &[ClientConfigEntry],
    ) -> Vec<ClientConfigEntry> {
        Self::apply_defaults(entries, self.keys.iter().filter(|key| key.block == block))
    }

    fn apply_defaults(
        entries: &[ClientConfigEntry],
        keys: impl Iterator<Item = &'static ClientConfigKey>,
    ) -> Vec<ClientConfigEntry> {
        let authored: BTreeSet<_> = entries.iter().map(|entry| entry.key.as_str()).collect();
        let mut effective = entries.to_vec();
        for key in keys {
            if let ClientConfigPresence::Defaulted(value) = key.presence
                && !authored.contains(key.name)
            {
                effective.push(ClientConfigEntry {
                    key: key.name.to_string(),
                    value: value.to_string(),
                });
            }
        }
        effective
    }

    /// Delegated keys without an explicit public declaration remain confidential, as do the secret
    /// keys an operator names. Complete serialization never calls this projection, so the stored
    /// configuration is preserved.
    pub fn inspection_entries(self, entries: &[ClientConfigEntry]) -> Vec<ClientConfigEntry> {
        entries
            .iter()
            .map(|entry| {
                let confidential = match self.key(&entry.key) {
                    Some(key) => {
                        key.confidential || key.value.address_is_confidential(&entry.value)
                    }
                    None => true,
                };
                ClientConfigEntry {
                    key: entry.key.clone(),
                    value: if confidential {
                        CLIENT_CONFIG_REDACTION.to_string()
                    } else {
                        entry.value.clone()
                    },
                }
            })
            .collect()
    }
}
