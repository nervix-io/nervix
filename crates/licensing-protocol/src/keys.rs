//! Public ML-DSA-65 keys and their RFC 9964 identities.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The public-only JWK profile and canonical key identifiers.
//! - **Depends on.** Maintained base64 and JWK encodings and the cryptography boundary.
//! - **Must not know.** Private-key storage, trust grants, Models or service state.

use std::fmt;

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use error_stack::{Report, ResultExt as _};
use nervix_crypto::{jws, ml_dsa::PUBLIC_KEY_BYTES};
use serde::{Deserialize, Serialize, Serializer};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum PublicKeyError {
    #[error("the public key or key identifier is not canonical base64url")]
    Encoding,
    #[error("the public key or key identifier must encode exactly {bytes} bytes")]
    Width { bytes: usize },
    #[error("failed to derive the public key's content identity")]
    Identity,
}

/// An RFC 7638 SHA-256 thumbprint, with exactly one canonical base64url spelling.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct KeyId(String);

impl TryFrom<String> for KeyId {
    type Error = Report<PublicKeyError>;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        let bytes = URL_SAFE_NO_PAD
            .decode(&value)
            .change_context(PublicKeyError::Encoding)?;
        if bytes.len() != 32 {
            return Err(Report::new(PublicKeyError::Width { bytes: 32 }));
        }
        if URL_SAFE_NO_PAD.encode(&bytes) != value {
            return Err(Report::new(PublicKeyError::Encoding));
        }
        Ok(Self(value))
    }
}

impl From<KeyId> for String {
    fn from(value: KeyId) -> Self {
        value.0
    }
}

impl AsRef<str> for KeyId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for KeyId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum KeyType {
    #[serde(rename = "AKP")]
    AlgorithmKeyPair,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum KeyAlgorithm {
    #[serde(rename = "ML-DSA-65")]
    MlDsa65,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PublicKeyWire {
    kty: KeyType,
    alg: KeyAlgorithm,
    #[serde(rename = "pub")]
    public_key: String,
}

/// A raw ML-DSA-65 public key. The JWK wire profile admits only the RFC 9964 public members.
#[derive(Clone, PartialEq, Eq, Deserialize)]
#[serde(try_from = "PublicKeyWire")]
pub struct PublicKey(Box<[u8; PUBLIC_KEY_BYTES]>);

impl PublicKey {
    pub fn from_bytes(bytes: [u8; PUBLIC_KEY_BYTES]) -> Self {
        Self(Box::new(bytes))
    }

    pub fn as_bytes(&self) -> &[u8; PUBLIC_KEY_BYTES] {
        &self.0
    }

    pub fn key_id(&self) -> Result<KeyId, Report<PublicKeyError>> {
        let encoded = jws::thumbprint(self.as_bytes()).change_context(PublicKeyError::Identity)?;
        encoded.try_into()
    }
}

impl fmt::Debug for PublicKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("PublicKey").finish_non_exhaustive()
    }
}

impl TryFrom<PublicKeyWire> for PublicKey {
    type Error = Report<PublicKeyError>;

    fn try_from(wire: PublicKeyWire) -> Result<Self, Self::Error> {
        let wrong_width = || {
            Report::new(PublicKeyError::Width {
                bytes: PUBLIC_KEY_BYTES,
            })
        };
        if Some(wire.public_key.len()) != base64::encoded_len(PUBLIC_KEY_BYTES, false) {
            return Err(wrong_width());
        }
        let mut bytes = Box::new([0; PUBLIC_KEY_BYTES]);
        let written = URL_SAFE_NO_PAD
            .decode_slice(wire.public_key, bytes.as_mut_slice())
            .change_context(PublicKeyError::Encoding)?;
        if written != PUBLIC_KEY_BYTES {
            return Err(wrong_width());
        }
        Ok(Self(bytes))
    }
}

impl Serialize for PublicKey {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        PublicKeyWire {
            kty: KeyType::AlgorithmKeyPair,
            alg: KeyAlgorithm::MlDsa65,
            public_key: URL_SAFE_NO_PAD.encode(self.as_bytes()),
        }
        .serialize(serializer)
    }
}
