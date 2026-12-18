//! Bounded properties of provisioning's representations: the wrapped metadata document of a local or
//! a Cloud KMS key round trips exactly and refuses malformed input without panicking, the providers
//! configuration reads back every declared key exactly and refuses malformed input, and two
//! associations share an encoding exactly when they are equal.

use meticulous::{OptionExt as _, ResultExt as _};

use super::{
    config::{ProviderDeclaration, ProvidersConfig},
    google_cloud_kms::{CryptoKeyName, property_tests::GeneratedCryptoKey},
    wrapped::{
        Association, AuthorityRecord, Binding, GoogleAlgorithm, LocalAlgorithm, MAX_DOCUMENT_BYTES,
        MAX_WRAPPED_SECRET_BYTES, WrappedMetadata, WrappedSecret,
    },
};
use crate::{DocumentLimits, Name, document::SecretSource};

const LIMITS: DocumentLimits = DocumentLimits {
    max_document_bytes: 1 << 20,
    max_entries: 1000,
};

fn record(provider: &str, key: &str) -> Option<AuthorityRecord> {
    Some(AuthorityRecord::Local {
        provider: Name::new(provider).ok()?,
        key: Name::new(key).ok()?,
        algorithm: LocalAlgorithm::Aes256Kw,
    })
}

fn google_record(provider: &str, key: CryptoKeyName) -> Option<AuthorityRecord> {
    Some(AuthorityRecord::GoogleCloudKms {
        provider: Name::new(provider).ok()?,
        key,
        algorithm: GoogleAlgorithm::GoogleSymmetricEncryption,
    })
}

fn association(scope: &str, provider: &str, key: &str) -> Option<Association> {
    Some(Association::new(
        Name::new(scope).ok()?,
        record(provider, key)?,
    ))
}

#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedDocument {
    scope: String,
    provider: String,
    key: String,
    /// A Cloud KMS key in place of the local `key`, and the version that wrapped the secret.
    google: Option<(GeneratedCryptoKey, u64)>,
    wrapped: Vec<u8>,
    binding: [u8; 32],
}

impl GeneratedDocument {
    /// The association and wrapped secret the generated members describe, when they are valid.
    fn parts(&self) -> Option<(Association, Result<WrappedSecret, usize>)> {
        let length = self.wrapped.len();
        let Some((key, version)) = &self.google else {
            let association = association(&self.scope, &self.provider, &self.key)?;
            let wrapped = WrappedSecret::new(self.wrapped.clone()).map_err(|_| length);
            return Some((association, wrapped));
        };
        let key = key.name()?;
        let version = key
            .version(&GeneratedCryptoKey::version_name(&key, *version))
            .ok()?;
        let association = Association::new(
            Name::new(&self.scope).ok()?,
            google_record(&self.provider, key)?,
        );
        let wrapped =
            WrappedSecret::with_version(self.wrapped.clone(), version).map_err(|_| length);
        Some((association, wrapped))
    }
}

#[test]
fn bolero_wrapped_documents_round_trip_exactly() {
    bolero::check!()
        .with_type::<GeneratedDocument>()
        .with_iterations(256)
        .with_max_len(MAX_DOCUMENT_BYTES)
        .for_each(|generated| {
            let Some((association, wrapped)) = generated.parts() else {
                return;
            };
            let wrapped = match wrapped {
                Ok(wrapped) => wrapped,
                Err(length) => {
                    assert!(length == 0 || length > MAX_WRAPPED_SECRET_BYTES);
                    return;
                }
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

#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedProvider {
    name: String,
    keys: Vec<GeneratedKey>,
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
                let secret = serde_json::json!({"secret": key.source.json()});
                if declared.insert(key.name.clone(), secret).is_some() {
                    return None;
                }
            }
            providers.insert(
                provider.name.clone(),
                serde_json::json!({"kind": "local", "keys": declared}),
            );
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
                let ProviderDeclaration::Local { keys: declared } = declared else {
                    panic!("every generated provider is a local one");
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
                if let ProviderDeclaration::Local { keys } = declaration {
                    assert!(
                        !keys.is_empty(),
                        "an accepted local provider declares a key"
                    );
                }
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
    let decoded = DecodedAssociation {
        scope: text(&mut encoded)?,
        kind: *take(&mut encoded, 1)?.first()?,
        provider: text(&mut encoded)?,
        key: text(&mut encoded)?,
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
    provider: String,
    key: String,
    /// A Cloud KMS key in place of the local `key`.
    google: Option<GeneratedCryptoKey>,
}

impl GeneratedAssociation {
    fn association(&self) -> Option<Association> {
        let Some(key) = &self.google else {
            return association(&self.scope, &self.provider, &self.key);
        };
        Some(Association::new(
            Name::new(&self.scope).ok()?,
            google_record(&self.provider, key.name()?)?,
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
            let kind = match left.authority() {
                AuthorityRecord::Local { .. } => 1,
                AuthorityRecord::GoogleCloudKms { .. } => 4,
            };
            let expected = DecodedAssociation {
                scope: left.scope().as_str().to_owned(),
                kind,
                provider: left.authority().provider().as_str().to_owned(),
                key: left.authority().key().as_str().to_owned(),
                algorithm: 1,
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
