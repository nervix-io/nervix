//! The providers configuration: the deployment's scope and the providers whose keys may wrap its
//! metadata secret, each declared by name with its kind and the members its kind declares: a local
//! provider's keys, an AWS KMS provider's account, region and keys, a Google Cloud KMS provider's
//! endpoint, project, credentials and bounds, or an Azure Key Vault provider's vault, tenant,
//! identity and keys.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Decoding the configuration with serde_json, its bounds and validation, and reading
//!   one declared key into the authority it names.
//! - **Depends on.** serde_json, validated names, secret sources and their bounded reads, the
//!   authorities this build supports and the outward services a remote one reaches its key
//!   service through.
//! - **Must not know.** The documents it wraps, command lines or runtime policy.
//!
//! The configuration keeps the key document's rules: its names, secret forms and byte and entry
//! bounds, a refusal of every duplicate or unknown member, and no text of it in any refusal. A
//! provider of a kind this build does not support is refused by name before anything else.

use std::{
    collections::BTreeMap,
    fmt,
    path::{Path, PathBuf},
    str::FromStr as _,
};

use error_stack::{Report, Result};
use meticulous::{OptionExt as _, ResultExt as _};
use serde::Deserialize;
use strum::VariantNames as _;
use thiserror::Error;
use uuid::Uuid;

use super::{
    Outward,
    authority::Authority,
    aws_kms::{
        AwsAccount, AwsEndpoint, AwsKeyId, AwsKmsAuthority, AwsKmsMember, AwsKmsMemberError,
        AwsKmsProvider, AwsRegion, AwsTrust, Outcome, kms_client,
    },
    azure::{AzureIdentity, AzureVault, key_segment, vault_endpoint},
    google_cloud_kms::{
        CryptoKeyName, GoogleCloudKmsAuthority, GoogleCloudKmsDeclaration, ProjectId,
        RawGoogleCloudKmsProvider,
    },
    local::LocalAuthority,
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
    /// AWS KMS keys of one account and region, by name, each with the key ID AWS KMS resolves.
    AwsKms(AwsKmsProvider),
    /// Cloud KMS CryptoKeys of one project, each named by its full resource name.
    GoogleCloudKms(Box<GoogleCloudKmsDeclaration>),
    /// A trusted vault and its configured logical-to-vault key names.
    AzureKeyVault {
        vault: AzureVault,
        keys: BTreeMap<Name, String>,
    },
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
    #[error("the {kind} {location} has invalid or missing settings")]
    InvalidSettings {
        kind: AuthorityKind,
        location: ConfigLocation,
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
        "key {key:?} of provider {provider:?} is not a Cloud KMS CryptoKey's full resource name"
    )]
    NotACryptoKey { provider: Name, key: Name },
    #[error(
        "key {key:?} belongs to project {key_project}, but provider {provider:?} reaches only \
         project {project}"
    )]
    OutsideProject {
        provider: Name,
        key: Name,
        key_project: ProjectId,
        project: ProjectId,
    },
    #[error("the document's wrapping authority does not match the configured provider and key")]
    WrongAuthority,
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
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawConfig {
    scope: String,
    #[serde(default)]
    providers: Members<RawProvider>,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum RawProvider {
    Local {
        keys: Members<RawSecretHolder>,
    },
    AwsKms {
        region: String,
        account: String,
        profile: Option<String>,
        endpoint: Option<String>,
        trust: Option<RawTrust>,
        timeout_ms: Option<u64>,
        keys: Members<RawAwsKey>,
    },
    GoogleCloudKms(RawGoogleCloudKmsProvider),
    AzureKeyVault {
        vault: String,
        tenant: Uuid,
        ca_file: Option<PathBuf>,
        identity: AzureIdentity,
        keys: Members<String>,
    },
}

/// The trust an AWS KMS provider declares: the CA file its connections trust alone.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawTrust {
    ca_file: PathBuf,
}

/// One AWS KMS key as a provider declares it.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawAwsKey {
    key_id: String,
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
        let kinds = serde_json::from_slice::<RawKinds>(bytes).map_err(|error| syntax(&error))?;
        for (provider, declared) in kinds.providers.0 {
            if let Err(error) = AuthorityKind::from_str(&declared.kind) {
                return Err(Report::new(error).change_context(
                    ProvidersConfigError::UnsupportedKind {
                        provider,
                        kind: declared.kind,
                    },
                ));
            }
        }
        let raw = serde_json::from_slice::<RawConfig>(bytes).map_err(|error| syntax(&error))?;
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

    /// Read key `key` of provider `provider` into the authority it declares.
    pub async fn authority(&self, provider: &Name, key: &Name) -> Result<Authority, LookupError> {
        self.resolve_authority(provider, key, None, None).await
    }

    /// Resolve the authority a wrapped document names through the operator's trusted configuration.
    /// A versioned authority opens its recorded version without discovering the active version.
    pub async fn source_authority(
        &self,
        record: &AuthorityRecord,
    ) -> Result<Authority, LookupError> {
        self.resolve_authority(record.provider(), record.key(), Some(record), None)
            .await
    }

    /// Read key `key` of provider `provider` into the authority it declares. `historical` is the
    /// record of the document being opened, whose version a versioned authority opens without
    /// discovering the active one; a record of another kind is refused. A remote authority reaches
    /// its key service through `outward`, and without it is refused as not configured.
    pub async fn resolve_authority(
        &self,
        provider: &Name,
        key: &Name,
        historical: Option<&AuthorityRecord>,
        outward: Option<&Outward>,
    ) -> Result<Authority, LookupError> {
        let unknown_key = || {
            Report::new(LookupError::UnknownKey {
                provider: provider.clone(),
                key: key.clone(),
            })
        };
        let unavailable = |class| LookupError::Unavailable {
            provider: provider.clone(),
            key: key.clone(),
            class,
        };
        let Some(declaration) = self.providers.get(provider) else {
            return Err(Report::new(LookupError::UnknownProvider {
                provider: provider.clone(),
            }));
        };
        match declaration {
            ProviderDeclaration::GoogleCloudKms(declaration) => {
                let foreign = |record: &AuthorityRecord| {
                    !matches!(record, AuthorityRecord::GoogleCloudKms { .. })
                };
                if historical.is_some_and(foreign) {
                    return Err(Report::new(LookupError::WrongAuthority));
                }
                Self::google_cloud_kms(provider, key, declaration, outward).await
            }
            ProviderDeclaration::Local { keys } => {
                if historical.is_some_and(|record| !matches!(record, AuthorityRecord::Local { .. }))
                {
                    return Err(Report::new(LookupError::WrongAuthority));
                }
                let source = keys.get(key).ok_or_else(unknown_key)?;
                let read =
                    LocalAuthority::read(provider.clone(), key.clone(), source.clone()).await;
                match read {
                    Ok(local) => Ok(Authority::Local(local)),
                    Err(report) => {
                        let class = *report.current_context();
                        Err(report.change_context(unavailable(class)))
                    }
                }
            }
            ProviderDeclaration::AwsKms(declaration) => {
                let key_id = declaration.keys().get(key).ok_or_else(unknown_key)?;
                let Some(outward) = outward else {
                    return Err(Report::new(unavailable(Unavailability::NotConfigured)));
                };
                let client = match kms_client(declaration, outward).await {
                    Ok(client) => client,
                    Err(report) => {
                        let class = report.current_context().class();
                        return Err(report.change_context(unavailable(class)));
                    }
                };
                // A document opens through the key ARN it records, whatever key its name declares
                // now; a new document wraps under the key the declared key ID names now.
                let authority = match historical {
                    None => {
                        AwsKmsAuthority::resolve(
                            provider.clone(),
                            key.clone(),
                            key_id,
                            declaration,
                            client,
                        )
                        .await
                    }
                    Some(AuthorityRecord::AwsKms { key_arn, .. }) => {
                        AwsKmsAuthority::pin(
                            provider.clone(),
                            key.clone(),
                            key_arn.clone(),
                            declaration,
                            client,
                        )
                        .await
                    }
                    Some(_) => return Err(Report::new(LookupError::WrongAuthority)),
                };
                match authority {
                    Ok(authority) => Ok(Authority::AwsKms(authority)),
                    Err(report) => {
                        let class = match report.current_context().outcome() {
                            Outcome::Unavailable(class) => class,
                            Outcome::DidNotOpen => Unavailability::InvalidMaterial,
                        };
                        Err(report.change_context(unavailable(class)))
                    }
                }
            }
            ProviderDeclaration::AzureKeyVault { vault, keys } => {
                let remote_name = keys.get(key).ok_or_else(unknown_key)?;
                let Some(outward) = outward else {
                    return Err(Report::new(unavailable(Unavailability::NotConfigured)));
                };
                let authority = match historical {
                    None => {
                        vault
                            .active(provider.clone(), key.clone(), remote_name, outward)
                            .await
                    }
                    Some(AuthorityRecord::AzureKeyVault { tenant, kid, .. })
                        if vault.owns(*tenant, kid, remote_name) =>
                    {
                        vault
                            .historical(
                                provider.clone(),
                                key.clone(),
                                kid.clone(),
                                remote_name,
                                outward,
                            )
                            .await
                    }
                    Some(_) => return Err(Report::new(LookupError::WrongAuthority)),
                };
                match authority {
                    Ok(authority) => Ok(Authority::AzureKeyVault(Box::new(authority))),
                    Err(report) => {
                        let class = *report.current_context();
                        Err(report.change_context(unavailable(class)))
                    }
                }
            }
        }
    }
}

impl ProvidersConfig {
    /// The CryptoKey `key` names, of the project `declaration` reaches, as an authority that
    /// reaches the service through `outward`.
    async fn google_cloud_kms(
        provider: &Name,
        key: &Name,
        declaration: &GoogleCloudKmsDeclaration,
        outward: Option<&Outward>,
    ) -> Result<Authority, LookupError> {
        let crypto_key = CryptoKeyName::new(key.clone()).map_err(|report| {
            report.change_context(LookupError::NotACryptoKey {
                provider: provider.clone(),
                key: key.clone(),
            })
        })?;
        if crypto_key.project() != declaration.project() {
            return Err(Report::new(LookupError::OutsideProject {
                provider: provider.clone(),
                key: key.clone(),
                key_project: crypto_key.project().clone(),
                project: declaration.project().clone(),
            }));
        }
        let Some(outward) = outward else {
            return Err(Report::new(LookupError::Unavailable {
                provider: provider.clone(),
                key: key.clone(),
                class: Unavailability::NotConfigured,
            }));
        };
        match GoogleCloudKmsAuthority::open(provider.clone(), crypto_key, declaration, outward)
            .await
        {
            Ok(authority) => Ok(Authority::GoogleCloudKms(Box::new(authority))),
            Err(report) => {
                let class = *report.current_context();
                Err(report.change_context(LookupError::Unavailable {
                    provider: provider.clone(),
                    key: key.clone(),
                    class,
                }))
            }
        }
    }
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
        for (name, provider) in self.providers.0 {
            let location = ConfigLocation::Provider { name: name.clone() };
            let validated = Name::new(&name).map_err(|report| {
                report.change_context(ProvidersConfigError::InvalidName {
                    location: location.clone(),
                })
            })?;
            let declaration = provider.validate(&name)?;
            if providers.insert(validated, declaration).is_some() {
                return Err(Report::new(ProvidersConfigError::Duplicate { location }));
            }
        }
        Ok(ProvidersConfig { scope, providers })
    }

    fn entry_count(&self) -> u64 {
        let mut count = 0_u64;
        for (_, provider) in &self.providers.0 {
            let keys = u64::try_from(match provider {
                RawProvider::Local { keys } => keys.0.len(),
                RawProvider::AwsKms { keys, .. } => keys.0.len(),
                RawProvider::AzureKeyVault { keys, .. } => keys.0.len(),
                // A Cloud KMS provider names its keys on the command line, never here.
                RawProvider::GoogleCloudKms(_) => 0,
            })
            .assured("every supported target addresses memory with at most 64 bits");
            count = count.checked_add(keys).assured(
                "a parsed configuration's members each occupy memory, far fewer than 2^64",
            );
        }
        count
    }
}

impl RawProvider {
    fn validate(self, provider: &str) -> Result<ProviderDeclaration, ProvidersConfigError> {
        match self {
            Self::Local { keys } => Self::local(provider, keys),
            Self::AwsKms {
                region,
                account,
                profile,
                endpoint,
                trust,
                timeout_ms,
                keys,
            } => {
                let members = RawAwsKmsMembers {
                    region,
                    account,
                    profile,
                    endpoint,
                    trust,
                    timeout_ms,
                };
                members.validate(provider, keys)
            }
            Self::GoogleCloudKms(google) => {
                let declaration = google.validate().map_err(|report| {
                    report.change_context(ProvidersConfigError::InvalidSettings {
                        kind: AuthorityKind::GoogleCloudKms,
                        location: ConfigLocation::Provider {
                            name: provider.to_owned(),
                        },
                    })
                })?;
                Ok(ProviderDeclaration::GoogleCloudKms(Box::new(declaration)))
            }
            Self::AzureKeyVault {
                vault,
                tenant,
                ca_file,
                identity,
                keys,
            } => {
                let location = ConfigLocation::Provider {
                    name: provider.to_owned(),
                };
                let invalid = |location| {
                    Report::new(ProvidersConfigError::InvalidSettings {
                        kind: AuthorityKind::AzureKeyVault,
                        location,
                    })
                };
                let endpoint = vault_endpoint(&vault).ok_or_else(|| invalid(location.clone()))?;
                if tenant.is_nil() || keys.0.is_empty() {
                    return Err(invalid(location));
                }
                let vault = AzureVault {
                    endpoint,
                    tenant,
                    ca_file,
                    identity,
                };
                let mut named = BTreeMap::new();
                for (key, remote) in keys.0 {
                    let location = ConfigLocation::Key {
                        provider: provider.to_owned(),
                        key: key.clone(),
                    };
                    let name = Name::new(&key).map_err(|report| {
                        report.change_context(ProvidersConfigError::InvalidName {
                            location: location.clone(),
                        })
                    })?;
                    if !key_segment(&remote, 127) {
                        return Err(invalid(location));
                    }
                    if named.insert(name, remote).is_some() {
                        return Err(Report::new(ProvidersConfigError::Duplicate { location }));
                    }
                }
                Ok(ProviderDeclaration::AzureKeyVault { vault, keys: named })
            }
        }
    }

    fn local(
        provider: &str,
        declared: Members<RawSecretHolder>,
    ) -> Result<ProviderDeclaration, ProvidersConfigError> {
        if declared.0.is_empty() {
            return Err(Report::new(ProvidersConfigError::NoKeys {
                kind: AuthorityKind::Local,
                location: ConfigLocation::Provider {
                    name: provider.to_owned(),
                },
            }));
        }
        let mut keys = BTreeMap::new();
        for (key, holder) in declared.0 {
            let location = ConfigLocation::Key {
                provider: provider.to_owned(),
                key: key.clone(),
            };
            let name = Name::new(&key).map_err(|report| {
                report.change_context(ProvidersConfigError::InvalidName {
                    location: location.clone(),
                })
            })?;
            if keys.insert(name, holder.secret).is_some() {
                return Err(Report::new(ProvidersConfigError::Duplicate { location }));
            }
        }
        Ok(ProviderDeclaration::Local { keys })
    }
}

/// The members of an AWS KMS provider beyond its kind and keys, as the configuration writes them.
struct RawAwsKmsMembers {
    region: String,
    account: String,
    profile: Option<String>,
    endpoint: Option<String>,
    trust: Option<RawTrust>,
    timeout_ms: Option<u64>,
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

impl RawAwsKmsMembers {
    /// The declaration of AWS KMS provider `provider`, with its keys `declared`.
    fn validate(
        self,
        provider: &str,
        declared: Members<RawAwsKey>,
    ) -> Result<ProviderDeclaration, ProvidersConfigError> {
        let location = ConfigLocation::Provider {
            name: provider.to_owned(),
        };
        let region = AwsRegion::new(&self.region)
            .map_err(invalid_member(&location, AwsKmsMember::Region))?;
        let account = AwsAccount::new(&self.account)
            .map_err(invalid_member(&location, AwsKmsMember::Account))?;
        let profile = match self.profile {
            Some(profile) => match Name::new(&profile) {
                Ok(profile) => Some(profile),
                Err(report) => {
                    let refused = report.change_context(AwsKmsMemberError::Profile);
                    return Err(invalid_member(&location, AwsKmsMember::Profile)(refused));
                }
            },
            None => None,
        };
        let endpoint = match self.endpoint {
            Some(endpoint) => Some(
                AwsEndpoint::new(&endpoint)
                    .map_err(invalid_member(&location, AwsKmsMember::Endpoint))?,
            ),
            None => None,
        };
        let trust = match self.trust {
            Some(RawTrust { ca_file }) if ca_file.as_os_str().is_empty() => {
                let refused = Report::new(AwsKmsMemberError::Trust);
                return Err(invalid_member(&location, AwsKmsMember::Trust)(refused));
            }
            Some(RawTrust { ca_file }) => AwsTrust::CaFile(ca_file),
            None => AwsTrust::Platform,
        };
        let timeout = match self.timeout_ms {
            Some(0) => {
                let refused = Report::new(AwsKmsMemberError::TimeoutMs);
                return Err(invalid_member(&location, AwsKmsMember::TimeoutMs)(refused));
            }
            Some(milliseconds) => Some(std::time::Duration::from_millis(milliseconds)),
            None => None,
        };
        if declared.0.is_empty() {
            return Err(Report::new(ProvidersConfigError::NoKeys {
                kind: AuthorityKind::AwsKms,
                location,
            }));
        }
        let mut keys = BTreeMap::new();
        for (key, holder) in declared.0 {
            let location = ConfigLocation::Key {
                provider: provider.to_owned(),
                key: key.clone(),
            };
            let name = Name::new(&key).map_err(|report| {
                report.change_context(ProvidersConfigError::InvalidName {
                    location: location.clone(),
                })
            })?;
            let key_id = AwsKeyId::new(&holder.key_id)
                .map_err(invalid_member(&location, AwsKmsMember::KeyId))?;
            if keys.insert(name, key_id).is_some() {
                return Err(Report::new(ProvidersConfigError::Duplicate { location }));
            }
        }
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
