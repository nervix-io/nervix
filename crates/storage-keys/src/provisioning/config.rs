//! The providers configuration: the deployment's scope and the providers whose keys may wrap its
//! metadata secret, each declared by name with its kind: for a local provider its keys and where
//! their secrets live, for an AWS KMS provider its region, account and keys.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Decoding the configuration with serde_json, its bounds and validation, and reading
//!   one declared key into the authority it names, or a recorded authority into the one that opens
//!   what it wrapped.
//! - **Depends on.** serde_json, validated names, secret sources and their bounded reads, the run's
//!   outward services and the authorities this build supports.
//! - **Must not know.** The documents it wraps, command lines or runtime policy.
//!
//! The configuration keeps the key document's rules: its names, secret forms and byte and entry
//! bounds, a refusal of every duplicate or unknown member, and no text of it in any refusal. A
//! provider of a kind this build does not support is refused by name before anything else.
//!
//! The configuration is read twice. The first reading takes only each provider's kind. The second
//! reads each provider with the members of the kind the first found for it, straight from the JSON,
//! so an inline secret is decoded once into the cell that clears it, as in the key document.

use std::{collections::BTreeMap, fmt, path::Path, str::FromStr as _};

use error_stack::{Report, Result};
use meticulous::{OptionExt as _, ResultExt as _};
use serde::{
    Deserialize, Deserializer,
    de::{DeserializeSeed, Error as _, MapAccess, Visitor},
};
use strum::VariantNames as _;
use thiserror::Error;

use super::{
    authority::Authority,
    aws_kms::{
        AwsAccount, AwsEndpoint, AwsKeyId, AwsKmsAuthority, AwsKmsMember, AwsKmsMemberError,
        AwsKmsProvider, AwsRegion, AwsTrust, KmsFailure, Outcome, kms_client,
    },
    local::LocalAuthority,
    outward::Outward,
    wrapped::{AuthorityKind, AuthorityRecord},
};
use crate::{
    document::{DocumentLimits, Members, RawSecretHolder, SecretSource, SyntaxCategory},
    names::Name,
    provider::Unavailability,
    secrets::{DocumentRead, read_document_file},
};

/// One provider's declaration.
#[derive(Debug)]
pub enum ProviderDeclaration {
    /// Local key-encryption keys, by name, each with where its secret lives.
    Local { keys: BTreeMap<Name, SecretSource> },
    /// AWS KMS keys of one region and account, by name, each with the key ID AWS KMS resolves.
    AwsKms(AwsKmsProvider),
}

impl ProviderDeclaration {
    #[must_use]
    pub fn kind(&self) -> AuthorityKind {
        match self {
            Self::Local { .. } => AuthorityKind::Local,
            Self::AwsKms(_) => AuthorityKind::AwsKms,
        }
    }
}

/// A validated providers configuration whose secrets are still references.
#[derive(Debug)]
pub struct ProvidersConfig {
    scope: Name,
    providers: BTreeMap<Name, ProviderDeclaration>,
}

/// Which part of the configuration a refusal concerns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigLocation {
    Scope,
    Provider { name: String },
    Key { provider: String, key: String },
}

impl fmt::Display for ConfigLocation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Scope => formatter.write_str("scope"),
            Self::Provider { name } => write!(formatter, "provider {name:?}"),
            Self::Key { provider, key } => {
                write!(formatter, "key {key:?} of provider {provider:?}")
            }
        }
    }
}

/// Why a providers configuration was refused.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ProvidersConfigError {
    #[error("the providers configuration cannot be read: {class}")]
    Unreadable { class: Unavailability },
    #[error("a providers configuration of {length} bytes exceeds the {limit}-byte limit")]
    TooLarge { length: u64, limit: u64 },
    #[error(
        "the providers configuration is not valid JSON of its shape ({}) at line {line}, column \
         {column}",
        category.as_ref()
    )]
    Syntax {
        category: SyntaxCategory,
        line: usize,
        column: usize,
    },
    #[error(
        "provider {provider:?} is of kind {kind:?}, which this build does not support; it \
         supports {}",
        AuthorityKind::VARIANTS.join(", ")
    )]
    UnsupportedKind { provider: String, kind: String },
    #[error("the providers configuration names {count} keys, more than the {limit} allowed")]
    TooManyEntries { count: u64, limit: u64 },
    #[error("the {location} has an invalid name")]
    InvalidName { location: ConfigLocation },
    #[error("the {location} is named twice")]
    Duplicate { location: ConfigLocation },
    #[error("the {kind} {location} declares no keys")]
    NoKeys {
        kind: AuthorityKind,
        location: ConfigLocation,
    },
    #[error("the {kind} {location} has an invalid {member}")]
    InvalidMember {
        kind: AuthorityKind,
        location: ConfigLocation,
        member: AwsKmsMember,
    },
}

/// Why a declared key could not be read into its authority.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum LookupError {
    #[error("the providers configuration declares no provider {provider:?}")]
    UnknownProvider { provider: Name },
    #[error("provider {provider:?} declares no key {key:?}")]
    UnknownKey { provider: Name, key: Name },
    #[error(
        "provider {provider:?} is a {declared} provider, not the {named} provider the document \
         names"
    )]
    KindMismatch {
        provider: Name,
        declared: AuthorityKind,
        named: AuthorityKind,
    },
    #[error("key {key:?} of provider {provider:?} cannot be used: {class}")]
    Unavailable {
        provider: Name,
        key: Name,
        class: Unavailability,
    },
}

/// The first reading: only each provider's kind, so a kind this build does not know is refused by
/// name whatever members it brings.
#[derive(Deserialize)]
struct RawKinds {
    #[serde(default)]
    providers: Members<RawKind>,
}

#[derive(Deserialize)]
struct RawKind {
    kind: String,
}

/// The second reading, once every kind is known: the complete configuration.
struct RawConfig {
    scope: String,
    providers: Vec<(String, RawProvider)>,
}

/// One provider's members, as its kind declares them.
enum RawProvider {
    Local(RawLocalProvider),
    AwsKms(RawAwsKmsProvider),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawLocalProvider {
    kind: LocalKind,
    keys: Members<RawSecretHolder>,
}

/// The one kind a local provider's members accept.
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum LocalKind {
    Local,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawAwsKmsProvider {
    kind: AwsKmsKind,
    region: String,
    account: String,
    #[serde(default)]
    profile: Option<String>,
    #[serde(default)]
    endpoint: Option<String>,
    #[serde(default)]
    trust: Option<RawTrust>,
    #[serde(default)]
    timeout_ms: Option<u64>,
    keys: Members<RawAwsKey>,
}

/// The one kind an AWS KMS provider's members accept.
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum AwsKmsKind {
    AwsKms,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawTrust {
    ca_file: std::path::PathBuf,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawAwsKey {
    key_id: String,
}

/// The members of the configuration object.
#[derive(Deserialize)]
#[serde(field_identifier, rename_all = "snake_case")]
enum ConfigMember {
    Scope,
    Providers,
}

/// Reads the configuration object with each provider's kind, in the order the first reading found
/// them.
struct ConfigSeed<'kinds> {
    kinds: &'kinds [AuthorityKind],
}

impl<'de> DeserializeSeed<'de> for ConfigSeed<'_> {
    type Value = RawConfig;

    fn deserialize<D: Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<RawConfig, D::Error> {
        deserializer.deserialize_map(self)
    }
}

impl<'de> Visitor<'de> for ConfigSeed<'_> {
    type Value = RawConfig;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a providers configuration object")
    }

    fn visit_map<A: MapAccess<'de>>(
        self,
        mut access: A,
    ) -> std::result::Result<RawConfig, A::Error> {
        let mut scope = None;
        let mut providers = None;
        while let Some(member) = access.next_key::<ConfigMember>()? {
            match member {
                ConfigMember::Scope => {
                    if scope.is_some() {
                        return Err(A::Error::duplicate_field("scope"));
                    }
                    scope = Some(access.next_value::<String>()?);
                }
                ConfigMember::Providers => {
                    if providers.is_some() {
                        return Err(A::Error::duplicate_field("providers"));
                    }
                    providers = Some(access.next_value_seed(ProvidersSeed { kinds: self.kinds })?);
                }
            }
        }
        let Some(scope) = scope else {
            return Err(A::Error::missing_field("scope"));
        };
        Ok(RawConfig {
            scope,
            providers: providers.unwrap_or_default(),
        })
    }
}

/// Reads the providers object, each provider with the members of its kind.
struct ProvidersSeed<'kinds> {
    kinds: &'kinds [AuthorityKind],
}

impl<'de> DeserializeSeed<'de> for ProvidersSeed<'_> {
    type Value = Vec<(String, RawProvider)>;

    fn deserialize<D: Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<Self::Value, D::Error> {
        deserializer.deserialize_map(self)
    }
}

impl<'de> Visitor<'de> for ProvidersSeed<'_> {
    type Value = Vec<(String, RawProvider)>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("an object of named providers")
    }

    fn visit_map<A: MapAccess<'de>>(
        self,
        mut access: A,
    ) -> std::result::Result<Self::Value, A::Error> {
        let mut providers = Vec::new();
        let mut kinds = self.kinds.iter();
        while let Some(name) = access.next_key::<String>()? {
            let Some(kind) = kinds.next() else {
                return Err(A::Error::custom(
                    "a provider the first reading did not find",
                ));
            };
            let provider = access.next_value_seed(ProviderSeed { kind: *kind })?;
            providers.push((name, provider));
        }
        Ok(providers)
    }
}

/// Reads one provider with the members of `kind`.
struct ProviderSeed {
    kind: AuthorityKind,
}

impl<'de> DeserializeSeed<'de> for ProviderSeed {
    type Value = RawProvider;

    fn deserialize<D: Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<RawProvider, D::Error> {
        match self.kind {
            AuthorityKind::Local => {
                RawLocalProvider::deserialize(deserializer).map(RawProvider::Local)
            }
            AuthorityKind::AwsKms => {
                RawAwsKmsProvider::deserialize(deserializer).map(RawProvider::AwsKms)
            }
        }
    }
}

fn syntax(error: &serde_json::Error) -> Report<ProvidersConfigError> {
    Report::new(ProvidersConfigError::Syntax {
        category: SyntaxCategory::of(error),
        line: error.line(),
        column: error.column(),
    })
}

impl ProvidersConfig {
    /// Read and validate the configuration file at `path`, reading at most one byte beyond the
    /// byte limit of `limits`, the key document's bounds.
    pub async fn read(path: &Path, limits: &DocumentLimits) -> Result<Self, ProvidersConfigError> {
        let read = match read_document_file(path, limits.max_document_bytes).await {
            Ok(read) => read,
            Err(report) => {
                let class = *report.current_context();
                return Err(report.change_context(ProvidersConfigError::Unreadable { class }));
            }
        };
        match read {
            DocumentRead::TooLarge { length, limit } => {
                Err(Report::new(ProvidersConfigError::TooLarge {
                    length,
                    limit,
                }))
            }
            DocumentRead::Read(bytes) => Self::parse(&bytes, limits),
        }
    }

    /// Decode and validate one configuration's complete bytes against `limits`, the key
    /// document's bounds.
    pub fn parse(bytes: &[u8], limits: &DocumentLimits) -> Result<Self, ProvidersConfigError> {
        let length = u64::try_from(bytes.len())
            .assured("every supported target addresses memory with at most 64 bits");
        if length > limits.max_document_bytes {
            return Err(Report::new(ProvidersConfigError::TooLarge {
                length,
                limit: limits.max_document_bytes,
            }));
        }
        let declared = serde_json::from_slice::<RawKinds>(bytes).map_err(|error| syntax(&error))?;
        let mut kinds = Vec::with_capacity(declared.providers.0.len());
        for (provider, declared) in declared.providers.0 {
            match AuthorityKind::from_str(&declared.kind) {
                Ok(kind) => kinds.push(kind),
                Err(error) => {
                    return Err(Report::new(error).change_context(
                        ProvidersConfigError::UnsupportedKind {
                            provider,
                            kind: declared.kind,
                        },
                    ));
                }
            }
        }
        let mut reader = serde_json::Deserializer::from_slice(bytes);
        let raw = match (ConfigSeed { kinds: &kinds }).deserialize(&mut reader) {
            Ok(raw) => raw,
            Err(error) => return Err(syntax(&error)),
        };
        if let Err(error) = reader.end() {
            return Err(syntax(&error));
        }
        raw.validate(limits)
    }

    #[must_use]
    pub fn scope(&self) -> &Name {
        &self.scope
    }

    #[must_use]
    pub fn providers(&self) -> &BTreeMap<Name, ProviderDeclaration> {
        &self.providers
    }

    fn declaration(&self, provider: &Name) -> Result<&ProviderDeclaration, LookupError> {
        self.providers.get(provider).ok_or_else(|| {
            Report::new(LookupError::UnknownProvider {
                provider: provider.clone(),
            })
        })
    }

    /// Read key `key` of provider `provider` into the authority it declares, reaching a key
    /// service through `outward`.
    pub async fn authority(
        &self,
        provider: &Name,
        key: &Name,
        outward: &Outward,
    ) -> Result<Authority, LookupError> {
        let unknown_key = || {
            Report::new(LookupError::UnknownKey {
                provider: provider.clone(),
                key: key.clone(),
            })
        };
        match self.declaration(provider)? {
            ProviderDeclaration::Local { keys } => {
                let Some(source) = keys.get(key) else {
                    return Err(unknown_key());
                };
                let read =
                    LocalAuthority::read(provider.clone(), key.clone(), source.clone()).await;
                let local = match read {
                    Ok(local) => local,
                    Err(report) => {
                        let class = *report.current_context();
                        return Err(report.change_context(LookupError::Unavailable {
                            provider: provider.clone(),
                            key: key.clone(),
                            class,
                        }));
                    }
                };
                Ok(Authority::Local(local))
            }
            ProviderDeclaration::AwsKms(declaration) => {
                let Some(key_id) = declaration.keys().get(key) else {
                    return Err(unknown_key());
                };
                let client = aws_client(provider, key, declaration, outward).await?;
                let resolved = AwsKmsAuthority::resolve(
                    provider.clone(),
                    key.clone(),
                    key_id,
                    declaration,
                    client,
                )
                .await;
                match resolved {
                    Ok(authority) => Ok(Authority::AwsKms(authority)),
                    Err(report) => Err(unavailable_key(provider, key, report)),
                }
            }
        }
    }

    /// The authority that opens what the authority `record` names wrapped, reaching a key service
    /// through `outward`. A local key is read by its name; an AWS KMS key is the key ARN the record
    /// names, through its provider's region, account and credentials, whatever key the provider's
    /// name for it declares now.
    pub async fn opening_authority(
        &self,
        record: &AuthorityRecord,
        outward: &Outward,
    ) -> Result<Authority, LookupError> {
        let provider = record.provider();
        let declaration = self.declaration(provider)?;
        if declaration.kind() != record.kind() {
            return Err(Report::new(LookupError::KindMismatch {
                provider: provider.clone(),
                declared: declaration.kind(),
                named: record.kind(),
            }));
        }
        match (record, declaration) {
            (
                AuthorityRecord::AwsKms { key, key_arn, .. },
                ProviderDeclaration::AwsKms(declaration),
            ) => {
                let client = aws_client(provider, key, declaration, outward).await?;
                let pinned = AwsKmsAuthority::pin(
                    provider.clone(),
                    key.clone(),
                    key_arn.clone(),
                    declaration,
                    client,
                )
                .await;
                match pinned {
                    Ok(authority) => Ok(Authority::AwsKms(authority)),
                    Err(report) => Err(unavailable_key(provider, key, report)),
                }
            }
            _ => self.authority(provider, record.key(), outward).await,
        }
    }
}

/// The KMS client of key `key` of provider `provider`.
async fn aws_client(
    provider: &Name,
    key: &Name,
    declaration: &AwsKmsProvider,
    outward: &Outward,
) -> Result<aws_sdk_kms::Client, LookupError> {
    kms_client(declaration, outward).await.map_err(|report| {
        let class = report.current_context().class();
        report.change_context(LookupError::Unavailable {
            provider: provider.clone(),
            key: key.clone(),
            class,
        })
    })
}

/// The lookup refusal of key `key` of provider `provider`, which AWS KMS refused as `report` says.
fn unavailable_key(provider: &Name, key: &Name, report: Report<KmsFailure>) -> Report<LookupError> {
    let class = match report.current_context().outcome() {
        Outcome::Unavailable(class) => class,
        Outcome::DidNotOpen => Unavailability::InvalidMaterial,
    };
    report.change_context(LookupError::Unavailable {
        provider: provider.clone(),
        key: key.clone(),
        class,
    })
}

impl RawConfig {
    fn validate(self, limits: &DocumentLimits) -> Result<ProvidersConfig, ProvidersConfigError> {
        let count = self.entry_count();
        if count > limits.max_entries {
            return Err(Report::new(ProvidersConfigError::TooManyEntries {
                count,
                limit: limits.max_entries,
            }));
        }
        let scope = Name::new(&self.scope).map_err(|report| {
            report.change_context(ProvidersConfigError::InvalidName {
                location: ConfigLocation::Scope,
            })
        })?;
        let mut providers = BTreeMap::new();
        for (name, provider) in self.providers {
            let location = ConfigLocation::Provider { name: name.clone() };
            let validated = Name::new(&name).map_err(|report| {
                report.change_context(ProvidersConfigError::InvalidName {
                    location: location.clone(),
                })
            })?;
            let declaration = match provider {
                RawProvider::Local(local) => local.validate(&name)?,
                RawProvider::AwsKms(aws) => aws.validate(&name)?,
            };
            if providers.insert(validated, declaration).is_some() {
                return Err(Report::new(ProvidersConfigError::Duplicate { location }));
            }
        }
        Ok(ProvidersConfig { scope, providers })
    }

    fn entry_count(&self) -> u64 {
        let mut count = 0_u64;
        for (_, provider) in &self.providers {
            let declared = match provider {
                RawProvider::Local(local) => local.keys.0.len(),
                RawProvider::AwsKms(aws) => aws.keys.0.len(),
            };
            let keys = u64::try_from(declared)
                .assured("every supported target addresses memory with at most 64 bits");
            count = count.checked_add(keys).assured(
                "a parsed configuration's members each occupy memory, far fewer than 2^64",
            );
        }
        count
    }
}

/// The keys of a provider, by validated name, refusing an invalid or repeated name.
fn keys<V, T>(
    kind: AuthorityKind,
    provider: &str,
    declared: Members<V>,
    mut read: impl FnMut(V, &ConfigLocation) -> Result<T, ProvidersConfigError>,
) -> Result<BTreeMap<Name, T>, ProvidersConfigError> {
    if declared.0.is_empty() {
        return Err(Report::new(ProvidersConfigError::NoKeys {
            kind,
            location: ConfigLocation::Provider {
                name: provider.to_owned(),
            },
        }));
    }
    let mut keys = BTreeMap::new();
    for (key, value) in declared.0 {
        let location = ConfigLocation::Key {
            provider: provider.to_owned(),
            key: key.clone(),
        };
        let name = Name::new(&key).map_err(|report| {
            report.change_context(ProvidersConfigError::InvalidName {
                location: location.clone(),
            })
        })?;
        let value = read(value, &location)?;
        if keys.insert(name, value).is_some() {
            return Err(Report::new(ProvidersConfigError::Duplicate { location }));
        }
    }
    Ok(keys)
}

impl RawLocalProvider {
    fn validate(self, provider: &str) -> Result<ProviderDeclaration, ProvidersConfigError> {
        let Self {
            kind: LocalKind::Local,
            keys: declared,
        } = self;
        let keys = keys(AuthorityKind::Local, provider, declared, |holder, _| {
            Ok(holder.secret)
        })?;
        Ok(ProviderDeclaration::Local { keys })
    }
}

/// The refusal of `member` of the AWS KMS provider at `location`, whose value `report` refused.
fn invalid_member(
    location: &ConfigLocation,
    member: AwsKmsMember,
) -> impl FnOnce(Report<AwsKmsMemberError>) -> Report<ProvidersConfigError> + '_ {
    move |report| {
        report.change_context(ProvidersConfigError::InvalidMember {
            kind: AuthorityKind::AwsKms,
            location: location.clone(),
            member,
        })
    }
}

impl RawAwsKmsProvider {
    fn validate(self, provider: &str) -> Result<ProviderDeclaration, ProvidersConfigError> {
        let Self {
            kind: AwsKmsKind::AwsKms,
            region,
            account,
            profile,
            endpoint,
            trust,
            timeout_ms,
            keys: declared,
        } = self;
        let location = ConfigLocation::Provider {
            name: provider.to_owned(),
        };
        let region =
            AwsRegion::new(&region).map_err(invalid_member(&location, AwsKmsMember::Region))?;
        let account =
            AwsAccount::new(&account).map_err(invalid_member(&location, AwsKmsMember::Account))?;
        let profile = match profile {
            Some(profile) => match Name::new(&profile) {
                Ok(profile) => Some(profile),
                Err(report) => {
                    let refused = report.change_context(AwsKmsMemberError::Profile);
                    return Err(invalid_member(&location, AwsKmsMember::Profile)(refused));
                }
            },
            None => None,
        };
        let endpoint = match endpoint {
            Some(endpoint) => Some(
                AwsEndpoint::new(&endpoint)
                    .map_err(invalid_member(&location, AwsKmsMember::Endpoint))?,
            ),
            None => None,
        };
        let trust = match trust {
            Some(RawTrust { ca_file }) if ca_file.as_os_str().is_empty() => {
                let refused = Report::new(AwsKmsMemberError::Trust);
                return Err(invalid_member(&location, AwsKmsMember::Trust)(refused));
            }
            Some(RawTrust { ca_file }) => AwsTrust::CaFile(ca_file),
            None => AwsTrust::Platform,
        };
        let timeout = match timeout_ms {
            Some(0) => {
                let refused = Report::new(AwsKmsMemberError::TimeoutMs);
                return Err(invalid_member(&location, AwsKmsMember::TimeoutMs)(refused));
            }
            Some(milliseconds) => Some(std::time::Duration::from_millis(milliseconds)),
            None => None,
        };
        let keys = keys(
            AuthorityKind::AwsKms,
            provider,
            declared,
            |declared, location| {
                AwsKeyId::new(&declared.key_id)
                    .map_err(invalid_member(location, AwsKmsMember::KeyId))
            },
        )?;
        Ok(ProviderDeclaration::AwsKms(AwsKmsProvider {
            region,
            account,
            profile,
            endpoint,
            trust,
            timeout,
            keys,
        }))
    }
}
