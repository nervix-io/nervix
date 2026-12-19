//! Bounded properties of the Google Cloud KMS authority's representations: resource names read back
//! exactly and refuse malformed text without panicking, an answer is used exactly when every check
//! holds, and a declaration reads back every member exactly.

use std::time::Duration;

use googleapis_tonic_google_cloud_kms_v1::google::cloud::kms::v1::{
    DecryptResponse, EncryptResponse,
};
use meticulous::{OptionExt as _, ResultExt as _};

use super::{
    answer,
    declaration::{Credentials, TokenSource},
    names::{CryptoKeyName, ProjectId},
};
use crate::{
    DocumentLimits,
    names::Name,
    provisioning::{
        config::{ProviderDeclaration, ProvidersConfig},
        wrapped::MAX_WRAPPED_SECRET_BYTES,
    },
    secrets::SECRET_LEN,
};

const LOWER: &[u8] = b"abcdefghijklmnopqrstuvwxyz";
const LOWER_DIGIT: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789";
const LOWER_DIGIT_DASH: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789-";
const RESOURCE_ID: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-";

fn pick(byte: u8, alphabet: &[u8]) -> char {
    let index = usize::from(byte) % alphabet.len();
    char::from(
        *alphabet
            .get(index)
            .verified("the index is reduced modulo the length"),
    )
}

/// An identifier of `length` characters drawn from `bytes`: its first from `first`, its last from
/// `last` and the rest from `middle`.
fn identifier(bytes: &[u8], length: usize, first: &[u8], middle: &[u8], last: &[u8]) -> String {
    let byte = |index: usize| bytes.get(index % bytes.len().max(1)).copied().unwrap_or(0);
    let mut text = String::with_capacity(length);
    for index in 0..length {
        let alphabet = if index == 0 {
            first
        } else if index + 1 == length {
            last
        } else {
            middle
        };
        text.push(pick(byte(index), alphabet));
    }
    text
}

/// A generated CryptoKey of valid identifiers: a project ID, a location, a key ring and a key.
#[derive(Debug, Clone, bolero::TypeGenerator)]
pub(crate) struct GeneratedCryptoKey {
    project: Vec<u8>,
    location: Vec<u8>,
    key_ring: Vec<u8>,
    crypto_key: Vec<u8>,
}

impl GeneratedCryptoKey {
    fn project(&self) -> String {
        let length = 6 + self.project.len() % 25;
        identifier(&self.project, length, LOWER, LOWER_DIGIT_DASH, LOWER_DIGIT)
    }

    fn text(&self) -> String {
        let location_length = 1 + self.location.len() % 20;
        let location = identifier(
            &self.location,
            location_length,
            LOWER,
            LOWER_DIGIT_DASH,
            if location_length == 1 {
                LOWER
            } else {
                LOWER_DIGIT
            },
        );
        let key_ring = identifier(
            &self.key_ring,
            1 + self.key_ring.len() % 63,
            RESOURCE_ID,
            RESOURCE_ID,
            RESOURCE_ID,
        );
        let crypto_key = identifier(
            &self.crypto_key,
            1 + self.crypto_key.len() % 63,
            RESOURCE_ID,
            RESOURCE_ID,
            RESOURCE_ID,
        );
        format!(
            "projects/{}/locations/{location}/keyRings/{key_ring}/cryptoKeys/{crypto_key}",
            self.project()
        )
    }

    /// The generated key, read as a CryptoKey's name.
    pub(crate) fn name(&self) -> Option<CryptoKeyName> {
        CryptoKeyName::new(Name::new(&self.text()).ok()?).ok()
    }

    /// The name of `key`'s version `id`, the generated number made positive.
    pub(crate) fn version_name(key: &CryptoKeyName, id: u64) -> String {
        format!("{key}/cryptoKeyVersions/{}", id.max(1))
    }
}

#[test]
fn bolero_cloud_kms_resource_names_read_back_exactly() {
    bolero::check!()
        .with_type::<(GeneratedCryptoKey, GeneratedCryptoKey, u64)>()
        .with_iterations(256)
        .with_max_len(1024)
        .for_each(|(generated, other, id)| {
            let text = generated.text();
            let key = generated
                .name()
                .unwrap_or_else(|| panic!("a generated name of valid identifiers reads: {text}"));
            assert_eq!(key.as_str(), text, "the name reads back unchanged");
            assert_eq!(key.project().as_str(), generated.project());
            let version = GeneratedCryptoKey::version_name(&key, *id);
            assert_eq!(
                key.version(&version)
                    .map(|version| version.as_str().to_owned())
                    .ok(),
                Some(version),
                "a version of the key reads back unchanged"
            );
            let other = other.name().verified("every generated name reads");
            let foreign = GeneratedCryptoKey::version_name(&other, *id);
            assert_eq!(
                key.version(&foreign).is_ok(),
                other == key,
                "a version of another key is refused"
            );
        });
}

#[test]
fn bolero_malformed_cloud_kms_resource_names_are_refused_without_panicking() {
    bolero::check!()
        .with_type::<(String, String)>()
        .with_iterations(256)
        .with_max_len(1024)
        .for_each(|(text, version)| {
            if let Ok(project) = ProjectId::new(text) {
                assert_eq!(project.as_str(), text);
            }
            let Ok(name) = Name::new(text) else {
                return;
            };
            let Ok(key) = CryptoKeyName::new(name) else {
                return;
            };
            assert_eq!(key.as_str(), text, "an accepted name reads back unchanged");
            assert!(ProjectId::new(key.project().as_str()).is_ok());
            if let Ok(read) = key.version(version) {
                assert_eq!(read.as_str(), version);
                assert!(version.starts_with(&format!("{text}/cryptoKeyVersions/")));
            }
        });
}

/// What a generated answer's checksum is.
#[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
enum GeneratedChecksum {
    Matching,
    Other(i64),
    Missing,
}

impl GeneratedChecksum {
    fn of(self, data: &[u8]) -> Option<i64> {
        match self {
            Self::Matching => Some(answer::crc32c(data)),
            Self::Other(checksum) => Some(checksum),
            Self::Missing => None,
        }
    }

    fn holds(self, data: &[u8]) -> bool {
        self.of(data) == Some(answer::crc32c(data))
    }
}

/// Which version a generated Encrypt answer names.
#[derive(Debug, Clone, bolero::TypeGenerator)]
enum GeneratedVersion {
    Own(u64),
    Other(GeneratedCryptoKey, u64),
    Text(String),
}

#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedEncryptAnswer {
    key: GeneratedCryptoKey,
    version: GeneratedVersion,
    ciphertext: Vec<u8>,
    checksum: GeneratedChecksum,
    verified_plaintext: bool,
    verified_additional: bool,
    protection: i32,
}

#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedDecryptAnswer {
    plaintext: Vec<u8>,
    checksum: GeneratedChecksum,
}

#[test]
fn bolero_cloud_kms_answers_are_used_exactly_when_every_check_holds() {
    bolero::check!()
        .with_type::<(GeneratedEncryptAnswer, GeneratedDecryptAnswer)>()
        .with_iterations(256)
        .with_max_len(MAX_WRAPPED_SECRET_BYTES + 1024)
        .for_each(|(encrypt, decrypt)| {
            let key = encrypt.key.name().verified("every generated name reads");
            let name = match &encrypt.version {
                GeneratedVersion::Own(id) => GeneratedCryptoKey::version_name(&key, *id),
                GeneratedVersion::Other(other, id) => GeneratedCryptoKey::version_name(
                    &other.name().verified("every generated name reads"),
                    *id,
                ),
                GeneratedVersion::Text(text) => text.clone(),
            };
            let names_own_version = key.version(&name).is_ok();
            let consistent = encrypt.verified_plaintext
                && encrypt.verified_additional
                && encrypt.checksum.holds(&encrypt.ciphertext)
                && names_own_version
                && matches!(encrypt.protection, 1 | 2 | 5)
                && !encrypt.ciphertext.is_empty()
                && encrypt.ciphertext.len() <= MAX_WRAPPED_SECRET_BYTES;
            let judged = answer::encrypted(
                &key,
                EncryptResponse {
                    name: name.clone(),
                    ciphertext: encrypt.ciphertext.clone(),
                    ciphertext_crc32c: encrypt.checksum.of(&encrypt.ciphertext),
                    verified_plaintext_crc32c: encrypt.verified_plaintext,
                    verified_additional_authenticated_data_crc32c: encrypt.verified_additional,
                    protection_level: encrypt.protection,
                },
            );
            match judged {
                Ok(used) => {
                    assert!(consistent, "only a consistent Encrypt answer is used");
                    assert_eq!(used.ciphertext, encrypt.ciphertext, "the exact ciphertext");
                    assert_eq!(used.version.as_str(), name, "the exact version");
                }
                Err(_) => assert!(!consistent, "a consistent Encrypt answer is used"),
            }

            let consistent =
                decrypt.checksum.holds(&decrypt.plaintext) && decrypt.plaintext.len() == SECRET_LEN;
            let judged = answer::decrypted(DecryptResponse {
                plaintext: decrypt.plaintext.clone(),
                plaintext_crc32c: decrypt.checksum.of(&decrypt.plaintext),
                used_primary: true,
                protection_level: 1,
            });
            match judged {
                Ok(secret) => {
                    assert!(consistent, "only a consistent Decrypt answer is used");
                    assert_eq!(secret.expose().as_slice(), decrypt.plaintext.as_slice());
                }
                Err(_) => assert!(!consistent, "a consistent Decrypt answer is used"),
            }
        });
}

/// Where a generated declaration's token comes from.
#[derive(Debug, Clone, bolero::TypeGenerator)]
enum GeneratedCredentials {
    Metadata,
    MetadataAt(u16),
    TokenFile(String),
    TokenEnv(String),
}

#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedDeclaration {
    key: GeneratedCryptoKey,
    port: u16,
    credentials: GeneratedCredentials,
    ca_file: Option<String>,
    timeout_ms: u64,
    attempts: u32,
    retry_delay_ms: u64,
}

#[test]
fn bolero_cloud_kms_declarations_read_back_exactly() {
    const LIMITS: DocumentLimits = DocumentLimits {
        max_document_bytes: 1 << 20,
        max_entries: 1000,
    };
    bolero::check!()
        .with_type::<GeneratedDeclaration>()
        .with_iterations(256)
        .with_max_len(4096)
        .for_each(|generated| {
            let timeout_ms = generated.timeout_ms.max(1);
            let attempts = generated.attempts.max(1);
            let credentials = match &generated.credentials {
                GeneratedCredentials::Metadata => serde_json::json!({"metadata": {}}),
                GeneratedCredentials::MetadataAt(port) => {
                    serde_json::json!({"metadata": {"endpoint": format!("http://127.0.0.1:{port}")}})
                }
                GeneratedCredentials::TokenFile(path) => {
                    serde_json::json!({"access_token": {"file": path}})
                }
                GeneratedCredentials::TokenEnv(name) => {
                    serde_json::json!({"access_token": {"env": name}})
                }
            };
            let project = generated.key.project();
            let mut declaration = serde_json::json!({
                "kind": "google_cloud_kms",
                "endpoint": format!("https://kms.example.test:{}", generated.port),
                "project": project,
                "credentials": credentials,
                "timeout_ms": timeout_ms,
                "attempts": attempts,
                "retry_delay_ms": generated.retry_delay_ms,
            });
            if let Some(ca_file) = &generated.ca_file {
                declaration["ca_file"] = serde_json::json!(ca_file);
            }
            let configuration = serde_json::json!({
                "scope": "acme-prod",
                "providers": {"google": declaration},
            });
            let bytes = serde_json::to_vec(&configuration).assured("a JSON value serializes");
            let config = ProvidersConfig::parse(&bytes, &LIMITS)
                .unwrap_or_else(|report| panic!("a valid declaration is accepted: {report:?}"));
            let Some(ProviderDeclaration::GoogleCloudKms(read)) =
                config.providers().get(&Name::new("google").assured("a valid name"))
            else {
                panic!("the provider is a Google Cloud KMS provider");
            };
            assert_eq!(read.project().as_str(), project);
            assert_eq!(read.endpoint().port_or_known_default(), Some(generated.port));
            assert_eq!(read.endpoint().host_str(), Some("kms.example.test"));
            assert_eq!(
                read.ca_file().map(|path| path.to_string_lossy().into_owned()),
                generated.ca_file.clone()
            );
            let bounds = read.bounds();
            assert_eq!(bounds.timeout, Duration::from_millis(timeout_ms));
            assert_eq!(bounds.attempts.get(), attempts);
            assert_eq!(bounds.retry_delay, Duration::from_millis(generated.retry_delay_ms));
            match (&generated.credentials, read.credentials()) {
                (GeneratedCredentials::Metadata, Credentials::Metadata { token_url }) => {
                    assert_eq!(token_url.host_str(), Some("metadata.google.internal"));
                }
                (GeneratedCredentials::MetadataAt(port), Credentials::Metadata { token_url }) => {
                    assert_eq!(token_url.port_or_known_default(), Some(*port));
                    assert_eq!(
                        token_url.path(),
                        "/computeMetadata/v1/instance/service-accounts/default/token"
                    );
                }
                (
                    GeneratedCredentials::TokenFile(path),
                    Credentials::AccessToken(TokenSource::File(read)),
                ) => assert_eq!(read.to_string_lossy(), path.as_str()),
                (
                    GeneratedCredentials::TokenEnv(name),
                    Credentials::AccessToken(TokenSource::Env(read)),
                ) => assert_eq!(read, name),
                (generated, read) => panic!("{generated:?} read back as {read:?}"),
            }
        });
}
