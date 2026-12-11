//! Bounded signed documents under the exact licensing JWS profile.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Profile checks, original signed bytes, external custodian RFC 7515 compact
//!   serialization, signature sets and bounded JSON writes.
//! - **Depends on.** Maintained compact JWS/JSON encodings and the cryptography boundary.
//! - **Must not know.** Trust decisions, networking, clocks, Models or persistence.

use std::{marker::PhantomData, num::NonZeroUsize};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use error_stack::{Report, ResultExt as _};
use nervix_bounded_write::{BoundedWrite, BoundedWriter};
use nervix_crypto::{jws, ml_dsa::SIGNATURE_BYTES};
use serde::{
    Deserialize, Serialize,
    de::{DeserializeOwned, IgnoredAny},
};
use serde_json::value::RawValue;
use thiserror::Error;
use zeroize::Zeroizing;

use crate::keys::{KeyId, PublicKey};

/// A licensing HTTP envelope or retained collection of signed trust documents.
///
/// A three-root succession, working-key authorization and revocation use more than 64 KiB
/// when published with their public root sets. The licensing envelope reserves 96 KiB for
/// these documents and their surrounding fields.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the licensing protocol admits a full ML-DSA-65 trust publication and reserves \
                  room for its envelope and signed decision"
    )
)]
pub const LICENSING_ENVELOPE_BYTES: usize = 96 * 1024;

/// Allocation and work bounds supplied by the transport or stored-record owner.
#[derive(Clone, Copy, Debug)]
pub struct DocumentLimits {
    pub bytes: NonZeroUsize,
    pub signatures: NonZeroUsize,
    pub trust_documents: NonZeroUsize,
}

macro_rules! document_types {
    ($($variant:ident => $name:literal),* $(,)?) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
        pub enum DocumentType { $(#[serde(rename = $name)] $variant,)* }
        impl DocumentType {
            pub const fn as_str(self) -> &'static str { match self { $(Self::$variant => $name,)* } }
        }
    };
}

document_types! {
    Decision => "nervix.licensing.decision",
    Request => "nervix.licensing.request",
    StreamTicket => "nervix.licensing.stream-ticket",
    WorkingKey => "nervix.licensing.trust.working-key",
    Revocation => "nervix.licensing.trust.revocation",
    Succession => "nervix.licensing.trust.succession",
    ProofOfLife => "nervix.licensing.trust.proof-of-life",
}

pub trait Document: Serialize + DeserializeOwned {
    const TYPE: DocumentType;
}

/// A root-custodian payload eligible for the externally held key ceremony.
pub trait ExternalCustodianDocument: Document {}

#[derive(Debug, Error)]
pub enum DocumentError {
    #[error("the document exceeds its {limit}-byte bound")]
    Size { limit: NonZeroUsize },
    #[error("the compact JWS is malformed")]
    Compact,
    #[error("the protected header must contain exactly ML-DSA-65, the expected type and a key id")]
    Header,
    #[error("the signing key identity does not match the protected header")]
    KeyIdentity,
    #[error("the document signature is invalid")]
    Verification,
    #[error("the signed payload is not the expected document")]
    Payload,
    #[error("failed to encode the document")]
    Encoding,
    #[error("failed to prepare the signing key")]
    SigningKey,
    #[error("a signature set is empty or exceeds its {limit}-signature bound")]
    SignatureCount { limit: NonZeroUsize },
    #[error("signature-set members have different payload segments")]
    PayloadMismatch,
    #[error("signature-set members repeat a signing key")]
    RepeatedSigner,
}

#[derive(Debug, Serialize, Deserialize)]
enum Algorithm {
    #[serde(rename = "ML-DSA-65")]
    MlDsa65,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ProtectedHeader {
    typ: DocumentType,
    #[serde(rename = "alg")]
    _algorithm: Algorithm,
    kid: KeyId,
}

/// Parsed framing only. No JSON payload is interpreted before signature verification.
pub(crate) struct UnverifiedDocument<'a> {
    compact: &'a str,
    header: ProtectedHeader,
    payload: Zeroizing<Vec<u8>>,
}

impl<'a> UnverifiedDocument<'a> {
    pub(crate) fn parse(
        compact: &'a str,
        expected: DocumentType,
        limits: DocumentLimits,
    ) -> Result<Self, Report<DocumentError>> {
        let parsed = Self::parse_kind(compact, limits)?;
        if parsed.header.typ != expected {
            return Err(Report::new(DocumentError::Header));
        }
        Ok(parsed)
    }

    fn parse_kind(compact: &'a str, limits: DocumentLimits) -> Result<Self, Report<DocumentError>> {
        if compact.len() > limits.bytes.get() {
            return Err(Report::new(DocumentError::Size {
                limit: limits.bytes,
            }));
        }
        let parts =
            jws::CompactJws::parse(compact.as_bytes()).change_context(DocumentError::Compact)?;
        let protected = parts
            .decode_protected()
            .change_context(DocumentError::Compact)?;
        let header: ProtectedHeader =
            serde_json::from_slice(&protected).change_context(DocumentError::Header)?;
        let signature = parts
            .decode_signature()
            .change_context(DocumentError::Compact)?;
        if signature.len() != SIGNATURE_BYTES {
            return Err(Report::new(DocumentError::Verification));
        }
        let payload = Zeroizing::new(
            parts
                .decode_payload()
                .change_context(DocumentError::Compact)?,
        );
        if payload.is_empty() {
            return Err(Report::new(DocumentError::Compact));
        }
        Ok(Self {
            compact,
            header,
            payload,
        })
    }

    pub(crate) fn key_id(&self) -> &KeyId {
        &self.header.kid
    }

    /// The decoded payload segment, before any signature verified it. Only a self-signed request
    /// reads it unverified, for the one key that must then verify it.
    pub(crate) fn payload(&self) -> &[u8] {
        &self.payload
    }

    pub(crate) fn same_payload(&self, other: &Self) -> bool {
        // The compact decoder requires unpadded base64url, so equal decoded bytes have exactly
        // equal payload segments. It retains the protected JSON separately, without rewriting it.
        self.payload.as_slice() == other.payload.as_slice()
    }

    /// Verifies the signature over the received signing input, then decodes the payload as `T`.
    pub(crate) fn verify<T: Document>(&self, key: &PublicKey) -> Result<T, Report<DocumentError>> {
        if key.key_id().change_context(DocumentError::KeyIdentity)? != self.header.kid {
            return Err(Report::new(DocumentError::KeyIdentity));
        }
        // The maintained verifier checks the signature over the exact received signing input before
        // it decodes anything. Decoding it as IgnoredAny there keeps that step free of the
        // document's own shape, so a payload that is not a `T` is reported apart from a signature
        // that does not verify.
        if let Err(report) = jws::verify::<IgnoredAny>(self.compact, key.as_bytes()) {
            let failure = Self::verification_failure(&report);
            return Err(report.change_context(failure));
        }
        serde_json::from_slice(&self.payload).change_context(DocumentError::Payload)
    }

    /// The maintained verifier also reads the payload as a JSON object of claims after the
    /// signature verified. A payload that fails that read, with a valid signature, is a payload
    /// failure, not a signature failure.
    fn verification_failure(report: &Report<jws::JwsError>) -> DocumentError {
        let Some(source) = report.downcast_ref::<jws::LibraryError>() else {
            return DocumentError::Verification;
        };
        match source.kind() {
            jws::LibraryErrorKind::Json(_) | jws::LibraryErrorKind::Utf8(_) => {
                DocumentError::Payload
            }
            _ => DocumentError::Verification,
        }
    }
}

/// The exact compact strings supplied by the signers, with a byte-identical payload segment.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignatureSet {
    pub signatures: Vec<String>,
}

impl SignatureSet {
    pub(crate) fn check_bounds(
        &self,
        limits: DocumentLimits,
    ) -> Result<usize, Report<DocumentError>> {
        if self.signatures.is_empty() || self.signatures.len() > limits.signatures.get() {
            return Err(Report::new(DocumentError::SignatureCount {
                limit: limits.signatures,
            }));
        }
        self.signatures.iter().try_fold(0, |total, compact| {
            admit_bytes(total, compact.len(), limits.bytes)
        })
    }

    pub(crate) fn document_type(
        &self,
        limits: DocumentLimits,
    ) -> Result<DocumentType, Report<DocumentError>> {
        let Some(first) = self.signatures.first() else {
            return Err(Report::new(DocumentError::SignatureCount {
                limit: limits.signatures,
            }));
        };
        let parsed = UnverifiedDocument::parse_kind(first, limits)?;
        Ok(parsed.header.typ)
    }

    pub(crate) fn parse(
        &self,
        expected: DocumentType,
        limits: DocumentLimits,
    ) -> Result<Vec<UnverifiedDocument<'_>>, Report<DocumentError>> {
        self.check_bounds(limits)?;
        let mut documents: Vec<UnverifiedDocument<'_>> = Vec::with_capacity(self.signatures.len());
        let mut signers = std::collections::BTreeSet::new();
        for compact in &self.signatures {
            let parsed = UnverifiedDocument::parse(compact, expected, limits)?;
            if !signers.insert(parsed.key_id().clone()) {
                return Err(Report::new(DocumentError::RepeatedSigner));
            }
            if let Some(first) = documents.first()
                && !first.same_payload(&parsed)
            {
                return Err(Report::new(DocumentError::PayloadMismatch));
            }
            documents.push(parsed);
        }
        Ok(documents)
    }
}

pub(crate) fn admit_bytes(
    used: usize,
    more: usize,
    limit: NonZeroUsize,
) -> Result<usize, Report<DocumentError>> {
    match used.checked_add(more) {
        Some(total) if total <= limit.get() => Ok(total),
        _ => Err(Report::new(DocumentError::Size { limit })),
    }
}

/// A signer whose public identity is always derived from its actual private key.
#[derive(Debug)]
pub struct DocumentSigner {
    key: jws::SigningKey,
    public: PublicKey,
    kid: KeyId,
}

impl DocumentSigner {
    pub fn from_pkcs8(bytes: &[u8]) -> Result<Self, Report<DocumentError>> {
        let key = jws::SigningKey::from_pkcs8(bytes).change_context(DocumentError::SigningKey)?;
        let public = PublicKey::from_bytes(*key.public_key());
        let kid = public.key_id().change_context(DocumentError::SigningKey)?;
        Ok(Self { key, public, kid })
    }

    pub fn public_key(&self) -> &PublicKey {
        &self.public
    }

    pub fn key_id(&self) -> &KeyId {
        &self.kid
    }

    pub fn sign<T: Document>(
        &self,
        document: &T,
        limits: DocumentLimits,
    ) -> Result<String, Report<DocumentError>> {
        // Bound the typed JSON once and pass those bytes to the maintained signer without
        // allocating a second copy of the payload's strings.
        let encoded = Zeroizing::new(encode_json(document, limits.bytes)?);
        let value: &RawValue =
            serde_json::from_slice(&encoded).change_context(DocumentError::Encoding)?;
        let compact = self
            .key
            .sign(T::TYPE.as_str(), self.kid.as_ref(), &value)
            .change_context(DocumentError::Encoding)?;
        if compact.len() > limits.bytes.get() {
            return Err(Report::new(DocumentError::Size {
                limit: limits.bytes,
            }));
        }
        Ok(compact)
    }
}

/// A bounded ML-DSA-65 compact JWS prepared for one external custodian. This owns the RFC 7515
/// compact serialization for the trust-document handoff. The caller receives the exact signing
/// bytes, while the private root remains in the custodian's account. The document type and public
/// root stay bound to completion, so a returned signature cannot be attached elsewhere.
pub struct ExternalSigningInput<T: ExternalCustodianDocument> {
    bytes: String,
    public: PublicKey,
    limits: DocumentLimits,
    document: PhantomData<T>,
}

impl<T: ExternalCustodianDocument> ExternalSigningInput<T> {
    pub fn prepare(
        document: &T,
        public: &PublicKey,
        limits: DocumentLimits,
    ) -> Result<Self, Report<DocumentError>> {
        let header = ProtectedHeader {
            typ: T::TYPE,
            _algorithm: Algorithm::MlDsa65,
            kid: public.key_id().change_context(DocumentError::KeyIdentity)?,
        };
        let header = encode_json(&header, limits.bytes)?;
        let payload = Zeroizing::new(encode_json(document, limits.bytes)?);
        let bytes = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(header),
            URL_SAFE_NO_PAD.encode(payload.as_slice())
        );
        let signature_chars = base64::encoded_len(SIGNATURE_BYTES, false)
            .ok_or_else(|| Report::new(DocumentError::Encoding))?;
        admit_bytes(bytes.len(), signature_chars + 1, limits.bytes)?;
        Ok(Self {
            bytes,
            public: public.clone(),
            limits,
            document: PhantomData,
        })
    }

    /// Bytes to give the external signer unchanged. It signs them with pure ML-DSA-65 and an
    /// empty context, without any additional hashing, JSON encoding or newline.
    pub fn as_bytes(&self) -> &[u8] {
        self.bytes.as_bytes()
    }

    /// Attach a raw 3,309-byte signature, then verify the complete document exactly as a cluster
    /// does before allowing the compact member into a trust-document signature set.
    pub fn complete(&self, signature: &[u8]) -> Result<String, Report<DocumentError>> {
        if signature.len() != SIGNATURE_BYTES {
            return Err(Report::new(DocumentError::Verification));
        }
        let compact = format!("{}.{}", self.bytes, URL_SAFE_NO_PAD.encode(signature));
        verify::<T>(&compact, &self.public, self.limits)?;
        Ok(compact)
    }
}

pub fn verify<T: Document>(
    compact: &str,
    key: &PublicKey,
    limits: DocumentLimits,
) -> Result<T, Report<DocumentError>> {
    UnverifiedDocument::parse(compact, T::TYPE, limits)?.verify(key)
}

pub(crate) fn encode_json<T: Serialize>(
    value: &T,
    limit: NonZeroUsize,
) -> Result<Vec<u8>, Report<DocumentError>> {
    let written = BoundedWriter::write_with(limit, |writer| serde_json::to_writer(writer, value))
        .change_context(DocumentError::Encoding)?;
    match written {
        BoundedWrite::Complete(bytes) => Ok(bytes),
        BoundedWrite::LimitReached => Err(Report::new(DocumentError::Size { limit })),
    }
}
