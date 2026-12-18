//! Bounded properties of provisioning's representations: the wrapped metadata document round trips
//! exactly and refuses malformed input without panicking, the providers configuration reads back
//! every declared provider and key exactly and refuses malformed input, and two associations share
//! an encoding exactly when they are equal. Every generator covers each kind of authority.

use std::{path::PathBuf, time::Duration};

use meticulous::{OptionExt as _, ResultExt as _};

use super::{
    aws_kms::{AwsKmsProvider, AwsTrust},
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

/// Which kind of authority a generated record names, with what that kind records beyond its names.
#[derive(Debug, Clone, bolero::TypeGenerator)]
enum GeneratedKind {
    Local,
    AwsKms { key_arn: Vec<u8> },
}

impl GeneratedKind {
    fn record(&self, provider: &str, key: &str) -> Option<AuthorityRecord> {
        let provider = Name::new(provider).ok()?;
        let key = Name::new(key).ok()?;
        match self {
            Self::Local => Some(AuthorityRecord::Local {
                provider,
                key,
                algorithm: LocalAlgorithm::Aes256Kw,
            }),
            Self::AwsKms { key_arn } => Some(AuthorityRecord::AwsKms {
                provider,
                key,
                key_arn: KeyArn::new(&spelled(key_arn, ARN_CHARACTERS)).ok()?,
                algorithm: AwsKmsAlgorithm::SymmetricDefault,
            }),
        }
    }
}

fn association(
    scope: &str,
    kind: &GeneratedKind,
    provider: &str,
    key: &str,
) -> Option<Association> {
    Some(Association::new(
        Name::new(scope).ok()?,
        kind.record(provider, key)?,
    ))
}

#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedDocument {
    scope: String,
    kind: GeneratedKind,
    provider: String,
    key: String,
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
            let Some(association) = association(
                &generated.scope,
                &generated.kind,
                &generated.provider,
                &generated.key,
            ) else {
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

/// The visible ASCII characters a key ID is written in.
fn key_id_text(bytes: &[u8]) -> String {
    let graphic: Vec<u8> = (b'!'..=b'~').collect();
    spelled(bytes, &graphic)
}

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
struct GeneratedAwsKey {
    name: String,
    key_id: Vec<u8>,
}

#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedAwsProvider {
    region: Vec<u8>,
    account: u64,
    profile: Option<String>,
    endpoint: Option<GeneratedEndpoint>,
    ca_file: Option<String>,
    timeout_ms: Option<u64>,
    keys: Vec<GeneratedAwsKey>,
}

impl GeneratedAwsProvider {
    fn region(&self) -> String {
        spelled(&self.region, REGION_CHARACTERS)
    }

    fn account(&self) -> String {
        format!("{:012}", self.account % 1_000_000_000_000)
    }

    /// The declaration's members, when every one is valid and every key name unique.
    fn valid_json(&self) -> Option<serde_json::Value> {
        super::aws_kms::AwsRegion::new(&self.region()).ok()?;
        if let Some(profile) = &self.profile {
            Name::new(profile).ok()?;
        }
        if self.keys.is_empty() || self.ca_file.as_deref() == Some("") || self.timeout_ms == Some(0)
        {
            return None;
        }
        let mut keys = serde_json::Map::new();
        for key in &self.keys {
            Name::new(&key.name).ok()?;
            let key_id = key_id_text(&key.key_id);
            super::aws_kms::AwsKeyId::new(&key_id).ok()?;
            if keys
                .insert(key.name.clone(), serde_json::json!({"key_id": key_id}))
                .is_some()
            {
                return None;
            }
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

    /// Asserts that `declared` holds every member and key this provider was written with.
    fn assert_read_back(&self, declared: &AwsKmsProvider) {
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
        assert_eq!(declared.keys().len(), self.keys.len());
        for key in &self.keys {
            let read = declared
                .keys()
                .get(&Name::new(&key.name).assured("checked by valid_json"))
                .verified("every generated key was written");
            assert_eq!(read.as_str(), key_id_text(&key.key_id));
        }
    }
}

#[derive(Debug, bolero::TypeGenerator)]
enum GeneratedDeclaration {
    Local { keys: Vec<GeneratedKey> },
    AwsKms(GeneratedAwsProvider),
}

impl GeneratedDeclaration {
    /// The declaration's members, when every one is valid and every key name unique.
    fn valid_json(&self) -> Option<serde_json::Value> {
        let keys = match self {
            Self::Local { keys } => keys,
            Self::AwsKms(aws) => return aws.valid_json(),
        };
        if keys.is_empty() {
            return None;
        }
        let mut declared = serde_json::Map::new();
        for key in keys {
            Name::new(&key.name).ok()?;
            let secret = serde_json::json!({"secret": key.source.json()});
            if declared.insert(key.name.clone(), secret).is_some() {
                return None;
            }
        }
        Some(serde_json::json!({"kind": "local", "keys": declared}))
    }

    /// Asserts that `declared` is this declaration, with every member and key it was written with.
    fn assert_read_back(&self, declared: &ProviderDeclaration) {
        match (self, declared) {
            (Self::Local { keys }, ProviderDeclaration::Local { keys: read }) => {
                assert_eq!(read.len(), keys.len());
                for key in keys {
                    let source = read
                        .get(&Name::new(&key.name).assured("checked by valid_json"))
                        .verified("every generated key was written");
                    assert!(
                        key.source.matches(source),
                        "the key's source returns unchanged"
                    );
                }
            }
            (Self::AwsKms(aws), ProviderDeclaration::AwsKms(read)) => aws.assert_read_back(read),
            (written, read) => panic!("{written:?} was read back as {read:?}"),
        }
    }
}

#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedProvider {
    name: String,
    declaration: GeneratedDeclaration,
}

#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedConfig {
    scope: String,
    providers: Vec<GeneratedProvider>,
}

impl GeneratedConfig {
    /// The configuration's text, when every name and member is valid, every name unique and every
    /// provider declares a key: the configurations that read back exactly.
    fn valid_text(&self) -> Option<String> {
        Name::new(&self.scope).ok()?;
        let mut providers = serde_json::Map::new();
        for provider in &self.providers {
            Name::new(&provider.name).ok()?;
            if providers.contains_key(&provider.name) {
                return None;
            }
            providers.insert(provider.name.clone(), provider.declaration.valid_json()?);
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
                provider.declaration.assert_read_back(declared);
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
                let declares_a_key = match declaration {
                    ProviderDeclaration::Local { keys } => !keys.is_empty(),
                    ProviderDeclaration::AwsKms(aws) => !aws.keys().is_empty(),
                };
                assert!(declares_a_key, "an accepted provider declares a key");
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
    /// The key ARN an AWS KMS record, kind 3, carries.
    key_arn: Option<String>,
    algorithm: u8,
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
    fn long_text(encoded: &mut &[u8]) -> Option<String> {
        let length: [u8; 2] = take(encoded, 2)?.try_into().ok()?;
        let length = usize::from(u16::from_be_bytes(length));
        Some(std::str::from_utf8(take(encoded, length)?).ok()?.to_owned())
    }
    let scope = text(&mut encoded)?;
    let kind = *take(&mut encoded, 1)?.first()?;
    let provider = text(&mut encoded)?;
    let key = text(&mut encoded)?;
    let key_arn = match kind {
        3 => Some(long_text(&mut encoded)?),
        _ => None,
    };
    let decoded = DecodedAssociation {
        scope,
        kind,
        provider,
        key,
        key_arn,
        algorithm: *take(&mut encoded, 1)?.first()?,
    };
    if !encoded.is_empty() {
        return None;
    }
    Some(decoded)
}

#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedAssociation {
    scope: String,
    kind: GeneratedKind,
    provider: String,
    key: String,
}

impl GeneratedAssociation {
    fn association(&self) -> Option<Association> {
        association(&self.scope, &self.kind, &self.provider, &self.key)
    }
}

/// The fields `association`'s encoding must carry, with the tags the derivation table assigns: kind
/// 1 local and 3 AWS KMS, algorithm 1 `aes-256-kw` and 1 `symmetric-default`.
fn expected_fields(association: &Association) -> DecodedAssociation {
    let authority = association.authority();
    let scope = association.scope().as_str().to_owned();
    let provider = authority.provider().as_str().to_owned();
    let key = authority.key().as_str().to_owned();
    match authority {
        AuthorityRecord::Local {
            algorithm: LocalAlgorithm::Aes256Kw,
            ..
        } => DecodedAssociation {
            scope,
            kind: 1,
            provider,
            key,
            key_arn: None,
            algorithm: 1,
        },
        AuthorityRecord::AwsKms {
            key_arn,
            algorithm: AwsKmsAlgorithm::SymmetricDefault,
            ..
        } => DecodedAssociation {
            scope,
            kind: 3,
            provider,
            key,
            key_arn: Some(key_arn.as_str().to_owned()),
            algorithm: 1,
        },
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
            assert_eq!(
                decode(&left.encoded()),
                Some(expected_fields(&left)),
                "the encoding returns every field"
            );
            assert_eq!(
                left.encoded() == right.encoded(),
                left == right,
                "equal encodings exactly for equal associations"
            );
        });
}
