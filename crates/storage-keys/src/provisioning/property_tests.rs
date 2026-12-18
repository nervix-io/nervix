//! Bounded properties of provisioning's representations: the wrapped metadata document round trips
//! exactly and refuses malformed input without panicking, the providers configuration reads back
//! every declared provider and key exactly and refuses malformed input, and two associations share
//! an encoding exactly when they are equal. Every generator covers each kind of authority.

use std::{path::PathBuf, time::Duration};

use meticulous::{OptionExt as _, ResultExt as _};
use uuid::Uuid;

use super::{
    aws_kms::{AwsKeyId, AwsKmsProvider, AwsRegion, AwsTrust},
    azure::{AzureAlgorithm, AzureIdentity, AzureKeyId},
    config::{ProviderDeclaration, ProvidersConfig},
    wrapped::{
        Association, AuthorityRecord, AwsKmsAlgorithm, Binding, KeyArn, LocalAlgorithm,
        MAX_DOCUMENT_BYTES, MAX_WRAPPED_SECRET_BYTES, WrappedMetadata, WrappedSecret,
    },
};
use crate::{DocumentLimits, Name, document::SecretSource};

const LIMITS: DocumentLimits = DocumentLimits {
    max_document_bytes: 1 << 20,
    max_entries: 1000,
};

/// The characters a key ARN is written in.
const ARN_CHARACTERS: &[u8] =
    b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789:/-_.";

/// `bytes` as text of `alphabet`'s characters, one for each byte.
fn spelled(bytes: &[u8], alphabet: &[u8]) -> String {
    bytes
        .iter()
        .map(|byte| {
            let index = usize::from(*byte) % alphabet.len();
            char::from(
                *alphabet
                    .get(index)
                    .verified("an index below the alphabet's length"),
            )
        })
        .collect()
}

#[derive(Debug, bolero::TypeGenerator)]
enum GeneratedAuthority {
    Local,
    AwsKms { key_arn: Vec<u8> },
    Azure { tenant: u128, version: u128 },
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
            Self::AwsKms { key_arn } => AuthorityRecord::AwsKms {
                provider,
                key,
                key_arn: KeyArn::new(&spelled(key_arn, ARN_CHARACTERS)).ok()?,
                algorithm: AwsKmsAlgorithm::SymmetricDefault,
            },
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
    key_id: Vec<u8>,
}

impl GeneratedKey {
    fn remote_name(&self) -> String {
        format!("metadata-{:016x}", self.remote_number)
    }

    /// The AWS KMS key ID an AWS KMS provider declares the key with: visible ASCII characters.
    fn key_id(&self) -> String {
        let graphic: Vec<u8> = (b'!'..=b'~').collect();
        spelled(&self.key_id, &graphic)
    }
}

/// The kind of a generated provider that is not local, with what that kind declares.
#[derive(Debug, bolero::TypeGenerator)]
enum GeneratedRemote {
    AwsKms(GeneratedAwsKms),
    Azure(GeneratedAzure),
}

#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedProvider {
    name: String,
    keys: Vec<GeneratedKey>,
    remote: Option<GeneratedRemote>,
}

/// The characters an AWS region code is written in.
const REGION_CHARACTERS: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789-";

/// Hosts an endpoint can name: AWS KMS's standard, FIPS and VPC endpoint forms and addresses.
const ENDPOINT_HOSTS: [&str; 5] = [
    "kms.eu-central-1.amazonaws.com",
    "kms-fips.us-east-1.amazonaws.com",
    "vpce-0a1b2c3d-kms.kms.us-east-1.vpce.amazonaws.com",
    "127.0.0.1",
    "[::1]",
];

#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedEndpoint {
    host: u8,
    port: Option<u16>,
}

impl GeneratedEndpoint {
    fn host(&self) -> &'static str {
        let index = usize::from(self.host) % ENDPOINT_HOSTS.len();
        ENDPOINT_HOSTS
            .get(index)
            .verified("an index below the hosts' count")
    }

    /// The endpoint as a configuration writes it.
    fn written(&self) -> String {
        match self.port {
            Some(port) => format!("https://{}:{port}", self.host()),
            None => format!("https://{}", self.host()),
        }
    }

    /// The endpoint as the declaration reads it back: HTTPS's own port is the default one, which
    /// the URL parser leaves out.
    fn read(&self) -> String {
        match self.port {
            Some(port) if port != 443 => format!("https://{}:{port}", self.host()),
            _ => format!("https://{}", self.host()),
        }
    }
}

#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedAwsKms {
    region: Vec<u8>,
    account: u64,
    profile: Option<String>,
    endpoint: Option<GeneratedEndpoint>,
    ca_file: Option<String>,
    timeout_ms: Option<u64>,
}

impl GeneratedAwsKms {
    fn region(&self) -> String {
        spelled(&self.region, REGION_CHARACTERS)
    }

    fn account(&self) -> String {
        format!("{:012}", self.account % 1_000_000_000_000)
    }

    /// The declaration's members, with `keys`, when every member is valid.
    fn document(
        &self,
        keys: serde_json::Map<String, serde_json::Value>,
    ) -> Option<serde_json::Value> {
        AwsRegion::new(&self.region()).ok()?;
        if let Some(profile) = &self.profile {
            Name::new(profile).ok()?;
        }
        if self.ca_file.as_deref() == Some("") || self.timeout_ms == Some(0) {
            return None;
        }
        let mut members = serde_json::Map::new();
        members.insert("kind".to_owned(), serde_json::json!("aws_kms"));
        members.insert("region".to_owned(), serde_json::json!(self.region()));
        members.insert("account".to_owned(), serde_json::json!(self.account()));
        if let Some(profile) = &self.profile {
            members.insert("profile".to_owned(), serde_json::json!(profile));
        }
        if let Some(endpoint) = &self.endpoint {
            members.insert("endpoint".to_owned(), serde_json::json!(endpoint.written()));
        }
        if let Some(ca_file) = &self.ca_file {
            members.insert("trust".to_owned(), serde_json::json!({"ca_file": ca_file}));
        }
        if let Some(timeout_ms) = self.timeout_ms {
            members.insert("timeout_ms".to_owned(), serde_json::json!(timeout_ms));
        }
        members.insert("keys".to_owned(), serde_json::Value::Object(keys));
        Some(serde_json::Value::Object(members))
    }

    /// Asserts that `declaration` holds every member and key `provider` was written with.
    fn check(&self, provider: &GeneratedProvider, declaration: &ProviderDeclaration) {
        let ProviderDeclaration::AwsKms(declared) = declaration else {
            panic!("the AWS KMS provider kind changed during parsing");
        };
        self.check_members(declared);
        assert_eq!(declared.keys().len(), provider.keys.len());
        for key in &provider.keys {
            let read = declared
                .keys()
                .get(&Name::new(&key.name).assured("checked before writing"))
                .verified("every generated key was written");
            assert_eq!(read.as_str(), key.key_id());
        }
    }

    fn check_members(&self, declared: &AwsKmsProvider) {
        assert_eq!(declared.region().as_str(), self.region());
        assert_eq!(declared.account().as_str(), self.account());
        assert_eq!(
            declared.profile().map(Name::as_str),
            self.profile.as_deref()
        );
        assert_eq!(
            declared.endpoint().map(ToString::to_string),
            self.endpoint.as_ref().map(GeneratedEndpoint::read)
        );
        let trust = match &self.ca_file {
            Some(path) => AwsTrust::CaFile(PathBuf::from(path)),
            None => AwsTrust::Platform,
        };
        assert_eq!(declared.trust(), &trust);
        assert_eq!(
            declared.timeout(),
            self.timeout_ms.map(Duration::from_millis)
        );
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
            if provider.keys.is_empty() || providers.contains_key(&provider.name) {
                return None;
            }
            let mut declared = serde_json::Map::new();
            for key in &provider.keys {
                Name::new(&key.name).ok()?;
                let value = match &provider.remote {
                    None => serde_json::json!({"secret": key.source.json()}),
                    Some(GeneratedRemote::AwsKms(_)) => {
                        let key_id = key.key_id();
                        AwsKeyId::new(&key_id).ok()?;
                        serde_json::json!({"key_id": key_id})
                    }
                    Some(GeneratedRemote::Azure(_)) => serde_json::json!(key.remote_name()),
                };
                if declared.insert(key.name.clone(), value).is_some() {
                    return None;
                }
            }
            let declaration = match &provider.remote {
                None => serde_json::json!({"kind": "local", "keys": declared}),
                Some(GeneratedRemote::AwsKms(aws)) => aws.document(declared)?,
                Some(GeneratedRemote::Azure(azure)) => azure.document(declared),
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
                match &provider.remote {
                    Some(GeneratedRemote::AwsKms(aws)) => {
                        aws.check(provider, declared);
                        continue;
                    }
                    Some(GeneratedRemote::Azure(azure)) => {
                        azure.check(provider, declared);
                        continue;
                    }
                    None => {}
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
                    ProviderDeclaration::AwsKms(aws) => aws.keys().len(),
                    ProviderDeclaration::AzureKeyVault { keys, .. } => keys.len(),
                };
                assert!(count > 0, "an accepted provider declares a key");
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
    /// The key ARN an AWS KMS record, kind 3, carries.
    key_arn: Option<String>,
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
        key_arn: None,
        azure: None,
    };
    if decoded.kind == 3 {
        let length: [u8; 2] = take(&mut encoded, 2)?.try_into().ok()?;
        let length = usize::from(u16::from_be_bytes(length));
        let key_arn = std::str::from_utf8(take(&mut encoded, length)?)
            .ok()?
            .to_owned();
        decoded.key_arn = Some(key_arn);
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
            let mut expected = DecodedAssociation {
                scope: left.scope().as_str().to_owned(),
                kind: 1,
                provider: left.authority().provider().as_str().to_owned(),
                key: left.authority().key().as_str().to_owned(),
                algorithm: 1,
                key_arn: None,
                azure: None,
            };
            match left.authority() {
                AuthorityRecord::Local { .. } => {}
                AuthorityRecord::AwsKms { key_arn, .. } => {
                    expected.kind = 3;
                    expected.key_arn = Some(key_arn.as_str().to_owned());
                }
                AuthorityRecord::AzureKeyVault { tenant, kid, .. } => {
                    expected.kind = 5;
                    expected.azure = Some((*tenant, kid.as_str().to_owned()));
                }
            }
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
