//! Bounded properties of provisioning's representations: the wrapped metadata document round trips
//! exactly and refuses malformed input without panicking, the providers configuration reads back
//! every declared key and Vault declaration exactly and refuses malformed input, and two
//! associations share an encoding exactly when they are equal.

use meticulous::{OptionExt as _, ResultExt as _};
use uuid::Uuid;

use super::{
    azure::{AzureAlgorithm, AzureIdentity, AzureKeyId},
    config::{ProviderDeclaration, ProvidersConfig},
    vault::{VaultNamespace, VaultPath},
    wrapped::{
        Association, AuthorityRecord, Binding, LocalAlgorithm, MAX_DOCUMENT_BYTES,
        MAX_WRAPPED_SECRET_BYTES, VaultAlgorithm, WrappedMetadata, WrappedSecret,
    },
};
use crate::{DocumentLimits, Name, document::SecretSource};

const LIMITS: DocumentLimits = DocumentLimits {
    max_document_bytes: 1 << 20,
    max_entries: 1000,
};

#[derive(Debug, bolero::TypeGenerator)]
enum GeneratedAuthority {
    Local,
    Vault {
        namespace: Option<String>,
        mount: String,
    },
    Azure {
        tenant: u128,
        version: u128,
    },
}

impl GeneratedAuthority {
    fn record(&self, provider: &str, key: &str) -> Option<AuthorityRecord> {
        let provider = Name::new(provider).ok()?;
        let key = Name::new(key).ok()?;
        Some(match self {
            Self::Local => AuthorityRecord::Local {
                provider,
                key,
                algorithm: LocalAlgorithm::Aes256Kw,
            },
            Self::Vault { namespace, mount } => {
                let namespace = match namespace {
                    None => None,
                    Some(namespace) => Some(VaultNamespace::new(namespace).ok()?),
                };
                AuthorityRecord::Vault {
                    provider,
                    key,
                    namespace,
                    mount: VaultPath::new(mount).ok()?,
                    algorithm: VaultAlgorithm::Aes256Gcm96,
                }
            }
            Self::Azure { tenant, version } => AuthorityRecord::AzureKeyVault {
                provider,
                key,
                tenant: Uuid::from_u128((*tenant).max(1)),
                kid: AzureKeyId::parse(&format!(
                    "https://vault.example.test/keys/metadata/{version:032x}"
                ))
                .verified("a synthetic Azure key identifier is canonical"),
                algorithm: AzureAlgorithm::RsaOaep256,
            },
        })
    }
}

#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedDocument {
    association: GeneratedAssociation,
    wrapped: Vec<u8>,
    binding: [u8; 32],
}

#[test]
fn bolero_wrapped_documents_round_trip_exactly() {
    bolero::check!()
        .with_type::<GeneratedDocument>()
        .with_iterations(256)
        .with_max_len(MAX_DOCUMENT_BYTES)
        .for_each(|generated| {
            let Some(association) = generated.association.association() else {
                return;
            };
            let Ok(wrapped) = WrappedSecret::new(generated.wrapped.clone()) else {
                assert!(
                    generated.wrapped.is_empty()
                        || generated.wrapped.len() > MAX_WRAPPED_SECRET_BYTES
                );
                return;
            };
            let document =
                WrappedMetadata::new(association, wrapped, Binding::from_bytes(generated.binding));
            let encoded = document.encode();
            assert!(encoded.len() <= MAX_DOCUMENT_BYTES);
            let parsed =
                WrappedMetadata::parse(&encoded).map_err(|report| report.current_context().clone());
            assert_eq!(parsed, Ok(document), "every member returns unchanged");
        });
}

#[test]
fn bolero_malformed_wrapped_documents_are_refused_or_read_canonically() {
    bolero::check!()
        .with_type::<Vec<u8>>()
        .with_iterations(256)
        .with_max_len(4096)
        .for_each(|bytes| {
            let Ok(document) = WrappedMetadata::parse(bytes) else {
                return;
            };
            let reparsed = WrappedMetadata::parse(&document.encode())
                .map_err(|report| report.current_context().clone());
            assert_eq!(
                reparsed,
                Ok(document),
                "an accepted document encodes to itself"
            );
        });
}

#[derive(Debug, Clone, bolero::TypeGenerator)]
enum GeneratedSource {
    Base64(String),
    Env(String),
    File(String),
}

impl GeneratedSource {
    fn json(&self) -> serde_json::Value {
        match self {
            Self::Base64(text) => serde_json::json!({"base64": text}),
            Self::Env(name) => serde_json::json!({"env": name}),
            Self::File(path) => serde_json::json!({"file": path}),
        }
    }

    fn matches(&self, source: &SecretSource) -> bool {
        match (self, source) {
            (Self::Base64(expected), SecretSource::Base64(text)) => expected == text.as_str(),
            (Self::Env(expected), SecretSource::Env(name)) => expected == name,
            (Self::File(expected), SecretSource::File(path)) => {
                std::path::Path::new(expected) == path
            }
            _ => false,
        }
    }
}

#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedKey {
    name: String,
    source: GeneratedSource,
    remote_number: u64,
}

impl GeneratedKey {
    fn remote_name(&self) -> String {
        format!("metadata-{:016x}", self.remote_number)
    }
}

#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedProvider {
    name: String,
    keys: Vec<GeneratedKey>,
    kind: GeneratedKind,
}

/// A provider's kind and what a kind other than `local` declares beside its keys.
#[derive(Debug, bolero::TypeGenerator)]
enum GeneratedKind {
    Local,
    Azure(GeneratedAzure),
    Vault(GeneratedVault),
}

/// A Vault provider, which declares no keys: a command names the Transit key directly.
#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedVault {
    port: u16,
    namespace: Option<String>,
    mount: String,
    token_file: String,
    ca_file: String,
}

impl GeneratedVault {
    fn address(&self) -> String {
        format!("https://vault.example.test:{}/", self.port)
    }

    /// The declaration's text, when its paths and files are valid: the declarations that read
    /// back exactly.
    fn document(&self) -> Option<serde_json::Value> {
        if let Some(namespace) = &self.namespace {
            VaultNamespace::new(namespace).ok()?;
        }
        VaultPath::new(&self.mount).ok()?;
        if self.token_file.is_empty() || self.ca_file.is_empty() {
            return None;
        }
        let mut document = serde_json::json!({
            "kind": "vault",
            "address": self.address(),
            "mount": self.mount,
            "token_file": self.token_file,
            "ca_file": self.ca_file,
        });
        if let Some(namespace) = &self.namespace {
            document["namespace"] = serde_json::json!(namespace);
        }
        Some(document)
    }

    fn check(&self, declaration: &ProviderDeclaration) {
        let ProviderDeclaration::Vault(vault) = declaration else {
            panic!("the Vault provider kind changed during parsing");
        };
        let expected = url::Url::parse(&self.address()).assured("a synthetic Vault address");
        assert_eq!(vault.address.as_url(), &expected);
        assert_eq!(
            vault.namespace.as_ref().map(VaultNamespace::as_str),
            self.namespace.as_deref()
        );
        assert_eq!(vault.mount.as_str(), self.mount);
        assert_eq!(vault.token_file, std::path::PathBuf::from(&self.token_file));
        assert_eq!(vault.ca_file, std::path::PathBuf::from(&self.ca_file));
    }
}

#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedAzure {
    tenant: u128,
    client: u128,
    workload: bool,
    token_file: Option<String>,
    ca_file: Option<String>,
}

impl GeneratedAzure {
    fn tenant(&self) -> Uuid {
        Uuid::from_u128(self.tenant.max(1))
    }

    fn client(&self) -> Uuid {
        Uuid::from_u128(self.client.max(1))
    }

    fn document(&self, keys: serde_json::Map<String, serde_json::Value>) -> serde_json::Value {
        let identity = if self.workload {
            serde_json::json!({
                "kind": "workload_identity",
                "client_id": self.client(),
                "token_file": self.token_file,
            })
        } else {
            serde_json::json!({"kind": "managed_identity", "client_id": self.client()})
        };
        serde_json::json!({
            "kind": "azure_key_vault",
            "vault": "https://vault.example.test/",
            "tenant": self.tenant(),
            "identity": identity,
            "ca_file": self.ca_file,
            "keys": keys,
        })
    }

    fn check(&self, provider: &GeneratedProvider, declaration: &ProviderDeclaration) {
        let ProviderDeclaration::AzureKeyVault { vault, keys } = declaration else {
            panic!("the Azure provider kind changed during parsing");
        };
        let identity = if self.workload {
            AzureIdentity::WorkloadIdentity {
                client_id: self.client(),
                token_file: self.token_file.as_ref().map(std::path::PathBuf::from),
            }
        } else {
            AzureIdentity::ManagedIdentity {
                client_id: Some(self.client()),
            }
        };
        assert_eq!(vault.endpoint.as_str(), "https://vault.example.test/");
        assert_eq!(vault.tenant, self.tenant());
        assert_eq!(vault.identity, identity);
        assert_eq!(
            vault.ca_file,
            self.ca_file.as_ref().map(std::path::PathBuf::from)
        );
        assert_eq!(keys.len(), provider.keys.len());
        for key in &provider.keys {
            let alias = Name::new(&key.name).assured("checked before writing");
            assert_eq!(keys.get(&alias), Some(&key.remote_name()));
        }
    }
}

#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedConfig {
    scope: String,
    providers: Vec<GeneratedProvider>,
}

impl GeneratedConfig {
    /// The configuration's text, when every name is valid and unique and every provider declares
    /// a key: the configurations that read back exactly.
    fn valid_text(&self) -> Option<String> {
        Name::new(&self.scope).ok()?;
        let mut providers = serde_json::Map::new();
        for provider in &self.providers {
            Name::new(&provider.name).ok()?;
            if providers.contains_key(&provider.name) {
                return None;
            }
            if let GeneratedKind::Vault(vault) = &provider.kind {
                providers.insert(provider.name.clone(), vault.document()?);
                continue;
            }
            if provider.keys.is_empty() {
                return None;
            }
            let mut declared = serde_json::Map::new();
            for key in &provider.keys {
                Name::new(&key.name).ok()?;
                let value = match &provider.kind {
                    GeneratedKind::Azure(_) => serde_json::json!(key.remote_name()),
                    GeneratedKind::Local | GeneratedKind::Vault(_) => {
                        serde_json::json!({"secret": key.source.json()})
                    }
                };
                if declared.insert(key.name.clone(), value).is_some() {
                    return None;
                }
            }
            let declaration = match &provider.kind {
                GeneratedKind::Azure(azure) => azure.document(declared),
                GeneratedKind::Local | GeneratedKind::Vault(_) => {
                    serde_json::json!({"kind": "local", "keys": declared})
                }
            };
            providers.insert(provider.name.clone(), declaration);
        }
        Some(serde_json::json!({"scope": self.scope, "providers": providers}).to_string())
    }
}

#[test]
fn bolero_providers_configurations_read_back_every_key_exactly() {
    bolero::check!()
        .with_type::<GeneratedConfig>()
        .with_iterations(256)
        .with_max_len(4096)
        .for_each(|generated| {
            let Some(text) = generated.valid_text() else {
                return;
            };
            let config = ProvidersConfig::parse(text.as_bytes(), &LIMITS)
                .assured("a configuration of valid unique names within the limits is accepted");
            assert_eq!(config.scope().as_str(), generated.scope);
            assert_eq!(config.providers().len(), generated.providers.len());
            for provider in &generated.providers {
                let declared = config
                    .providers()
                    .get(&Name::new(&provider.name).assured("checked by valid_text"))
                    .verified("every generated provider was written");
                match &provider.kind {
                    GeneratedKind::Azure(azure) => {
                        azure.check(provider, declared);
                        continue;
                    }
                    GeneratedKind::Vault(vault) => {
                        vault.check(declared);
                        continue;
                    }
                    GeneratedKind::Local => {}
                }
                let ProviderDeclaration::Local { keys: declared } = declared else {
                    panic!("the local provider kind changed during parsing");
                };
                assert_eq!(declared.len(), provider.keys.len());
                for key in &provider.keys {
                    let read = declared
                        .get(&Name::new(&key.name).assured("checked by valid_text"))
                        .verified("every generated key was written");
                    assert!(
                        key.source.matches(read),
                        "the key's source returns unchanged"
                    );
                }
            }
        });
}

#[test]
fn bolero_malformed_providers_configurations_are_refused_without_panicking() {
    bolero::check!()
        .with_type::<Vec<u8>>()
        .with_iterations(256)
        .with_max_len(4096)
        .for_each(|bytes| {
            let Ok(config) = ProvidersConfig::parse(bytes, &LIMITS) else {
                return;
            };
            for declaration in config.providers().values() {
                let count = match declaration {
                    ProviderDeclaration::Local { keys } => keys.len(),
                    ProviderDeclaration::AzureKeyVault { keys, .. } => keys.len(),
                    ProviderDeclaration::Vault(vault) => {
                        assert!(
                            !vault.token_file.as_os_str().is_empty()
                                && !vault.ca_file.as_os_str().is_empty(),
                            "an accepted Vault provider names its token and CA files"
                        );
                        continue;
                    }
                };
                assert!(
                    count > 0,
                    "an accepted local or Azure provider declares a key"
                );
            }
        });
}

/// One association's fields as its encoding carries them.
#[derive(Debug, PartialEq, Eq)]
struct DecodedAssociation {
    scope: String,
    kind: u8,
    provider: String,
    key: String,
    algorithm: u8,
    vault: Option<(Option<String>, String)>,
    azure: Option<(Uuid, String)>,
}

/// The test-only reader of an association's encoding: every byte is consumed and every field is
/// returned, so an encoding is lossless when this returns the original.
fn decode(mut encoded: &[u8]) -> Option<DecodedAssociation> {
    fn take<'bytes>(encoded: &mut &'bytes [u8], length: usize) -> Option<&'bytes [u8]> {
        let (taken, rest) = encoded.split_at_checked(length)?;
        *encoded = rest;
        Some(taken)
    }
    fn text(encoded: &mut &[u8]) -> Option<String> {
        let length = usize::from(*take(encoded, 1)?.first()?);
        Some(std::str::from_utf8(take(encoded, length)?).ok()?.to_owned())
    }
    let mut decoded = DecodedAssociation {
        scope: text(&mut encoded)?,
        kind: *take(&mut encoded, 1)?.first()?,
        provider: text(&mut encoded)?,
        key: text(&mut encoded)?,
        algorithm: *take(&mut encoded, 1)?.first()?,
        vault: None,
        azure: None,
    };
    if decoded.kind == 2 {
        let namespace = match *take(&mut encoded, 1)?.first()? {
            0 => None,
            1 => Some(text(&mut encoded)?),
            _ => return None,
        };
        decoded.vault = Some((namespace, text(&mut encoded)?));
    }
    if decoded.kind == 5 {
        let tenant = Uuid::from_bytes(take(&mut encoded, 16)?.try_into().ok()?);
        let length = encoded.len();
        let kid = std::str::from_utf8(take(&mut encoded, length)?)
            .ok()?
            .to_owned();
        decoded.azure = Some((tenant, kid));
    }
    if !encoded.is_empty() {
        return None;
    }
    Some(decoded)
}

#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedAssociation {
    scope: String,
    provider: String,
    key: String,
    authority: GeneratedAuthority,
}

impl GeneratedAssociation {
    fn association(&self) -> Option<Association> {
        Some(Association::new(
            Name::new(&self.scope).ok()?,
            self.authority.record(&self.provider, &self.key)?,
        ))
    }
}

#[test]
fn bolero_associations_share_an_encoding_exactly_when_equal() {
    bolero::check!()
        .with_type::<(GeneratedAssociation, GeneratedAssociation)>()
        .with_iterations(256)
        .with_max_len(2048)
        .for_each(|(left, right)| {
            let (Some(left), Some(right)) = (left.association(), right.association()) else {
                return;
            };
            let (kind, vault, azure) = match left.authority() {
                AuthorityRecord::Local { .. } => (1, None, None),
                AuthorityRecord::Vault {
                    namespace, mount, ..
                } => (
                    2,
                    Some((
                        namespace
                            .as_ref()
                            .map(|namespace| namespace.as_str().to_owned()),
                        mount.as_str().to_owned(),
                    )),
                    None,
                ),
                AuthorityRecord::AzureKeyVault { tenant, kid, .. } => {
                    (5, None, Some((*tenant, kid.as_str().to_owned())))
                }
            };
            let expected = DecodedAssociation {
                scope: left.scope().as_str().to_owned(),
                kind,
                provider: left.authority().provider().as_str().to_owned(),
                key: left.authority().key().as_str().to_owned(),
                algorithm: 1,
                vault,
                azure,
            };
            assert_eq!(
                decode(&left.encoded()),
                Some(expected),
                "the encoding returns every field"
            );
            assert_eq!(
                left.encoded() == right.encoded(),
                left == right,
                "equal encodings exactly for equal associations"
            );
        });
}
