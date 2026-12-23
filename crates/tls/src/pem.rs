//! The certificates and the private key a PEM text holds.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Reading the certificates and the first private key of a PEM text with the maintained
//!   parser, and naming how a text that cannot be used is damaged.
//! - **Depends on.** rustls's certificate and key types with their PEM parser.
//! - **Must not know.** Which file a text came from, who uses what it holds, or how a failure is
//!   reported.
//!
//! The parser's own error repeats what it read: the label of a section that never ends, and the
//! whole line of a malformed section start. A private key that lost its line breaks is one such
//! label. That error therefore ends here, and a caller learns only the kind of the damage.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns reading the PEM texts TLS material comes in")
)]

use rustls::pki_types::{
    CertificateDer, PrivateKeyDer,
    pem::{Error as ParserError, PemObject as _},
};
use thiserror::Error;

/// Why a PEM text cannot be used. It says nothing the text holds, so it may be shown wherever the
/// name of the text may be. It reads as what the named text does: `the file` followed by it is a
/// sentence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "reading a PEM text is a pure conversion, whose refusal is the kind of its damage"
    )
)]
pub enum PemDamage {
    /// A section starts and never ends, as when the text lost its line breaks.
    #[error("has a PEM section without an end")]
    SectionWithoutEnd,
    #[error("has a PEM section with a malformed start")]
    MalformedSectionStart,
    #[error("has a PEM section with invalid base64")]
    InvalidBase64,
    #[error("has a PEM section over the size limit")]
    SectionTooLarge,
    #[error("holds no PEM certificate")]
    NoCertificate,
    #[error("holds no PEM private key")]
    NoPrivateKey,
    /// The parser refused the text for a reason that this list does not name.
    #[error("is not valid PEM")]
    Unclassified,
}

impl From<ParserError> for PemDamage {
    fn from(error: ParserError) -> Self {
        match error {
            ParserError::MissingSectionEnd { .. } => Self::SectionWithoutEnd,
            ParserError::IllegalSectionStart { .. } => Self::MalformedSectionStart,
            ParserError::Base64Decode(_) => Self::InvalidBase64,
            ParserError::SectionTooLarge => Self::SectionTooLarge,
            _ => Self::Unclassified,
        }
    }
}

/// A PEM text, such as the content of a TLS file.
#[derive(Clone, Copy)]
pub struct PemText<'a>(&'a [u8]);

impl<'a> PemText<'a> {
    pub fn new(text: &'a [u8]) -> Self {
        Self(text)
    }

    /// Every certificate of the text, in its order: none when it has no certificate section.
    pub fn certificates(self) -> Result<Vec<CertificateDer<'static>>, PemDamage> {
        let mut certificates = Vec::new();
        for certificate in CertificateDer::pem_slice_iter(self.0) {
            certificates.push(certificate?);
        }
        Ok(certificates)
    }

    /// Every certificate of a text that must hold at least one, in its order.
    pub fn required_certificates(self) -> Result<Vec<CertificateDer<'static>>, PemDamage> {
        let certificates = self.certificates()?;
        if certificates.is_empty() {
            return Err(PemDamage::NoCertificate);
        }
        Ok(certificates)
    }

    /// The first private key of the text, or none when it has no private key section. What follows
    /// that key is not read.
    pub fn private_key(self) -> Result<Option<PrivateKeyDer<'static>>, PemDamage> {
        match PrivateKeyDer::pem_slice_iter(self.0).next() {
            Some(key) => Ok(Some(key?)),
            None => Ok(None),
        }
    }

    /// The first private key of a text that must hold one. What follows that key is not read.
    pub fn required_private_key(self) -> Result<PrivateKeyDer<'static>, PemDamage> {
        match self.private_key()? {
            Some(key) => Ok(key),
            None => Err(PemDamage::NoPrivateKey),
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use super::*;

    const FIRST: &str = "-----BEGIN CERTIFICATE-----\nAQ==\n-----END CERTIFICATE-----\n";
    const SECOND: &str = "-----BEGIN CERTIFICATE-----\nAg==\n-----END CERTIFICATE-----\n";
    const KEY: &str = "-----BEGIN PRIVATE KEY-----\nAw==\n-----END PRIVATE KEY-----\n";
    /// A key whose line breaks are gone, so the parser takes all of it for the label of a section.
    const ONE_LINE: &str =
        "-----BEGIN PRIVATE KEY-----MadeUpKeyNobodyMayRead-----END PRIVATE KEY-----";
    /// The same line without its last dash, so the parser takes it for no section start at all.
    const ONE_LINE_WITHOUT_LAST_DASH: &str =
        "-----BEGIN PRIVATE KEY-----MadeUpKeyNobodyMayRead-----END PRIVATE KEY----";
    const NOT_BASE64: &str = "-----BEGIN PRIVATE KEY-----\n!!!\n-----END PRIVATE KEY-----\n";

    #[test]
    fn a_damaged_text_is_refused_by_the_kind_of_its_damage() {
        for (text, damage) in [
            (ONE_LINE, PemDamage::SectionWithoutEnd),
            (ONE_LINE_WITHOUT_LAST_DASH, PemDamage::MalformedSectionStart),
            (NOT_BASE64, PemDamage::InvalidBase64),
        ] {
            let text = PemText::new(text.as_bytes());
            assert_eq!(text.certificates(), Err(damage));
            assert_eq!(text.required_certificates(), Err(damage));
            assert_eq!(text.private_key(), Err(damage));
            assert_eq!(text.required_private_key(), Err(damage));
        }
        assert_eq!(
            PemDamage::from(ParserError::SectionTooLarge),
            PemDamage::SectionTooLarge
        );
        assert_eq!(
            PemDamage::from(ParserError::NoItemsFound),
            PemDamage::Unclassified
        );
    }

    #[test]
    fn a_text_without_a_section_is_refused_only_where_the_section_is_required() {
        for text in ["", "no section is written here\n", KEY] {
            let text = PemText::new(text.as_bytes());
            assert_eq!(text.certificates(), Ok(Vec::new()));
            assert_eq!(text.required_certificates(), Err(PemDamage::NoCertificate));
        }
        for text in ["", "no section is written here\n", FIRST] {
            let text = PemText::new(text.as_bytes());
            assert_eq!(text.private_key(), Ok(None));
            assert_eq!(text.required_private_key(), Err(PemDamage::NoPrivateKey));
        }
    }

    #[test]
    fn a_text_yields_every_certificate_in_order_and_its_first_private_key() {
        let certificates = vec![CertificateDer::from(vec![1]), CertificateDer::from(vec![2])];
        let combined = format!("{FIRST}{KEY}{SECOND}");
        let text = PemText::new(combined.as_bytes());
        assert_eq!(text.certificates(), Ok(certificates.clone()));
        assert_eq!(text.required_certificates(), Ok(certificates));
        // A private key's debug form shows none of it, so the key itself is compared.
        let key = text
            .required_private_key()
            .map(|key| key.secret_der().to_vec());
        assert_eq!(key, Ok(vec![3]));

        // What follows the first key is not read, as a driver that takes one key reads it.
        let followed = format!("{KEY}{ONE_LINE}");
        let text = PemText::new(followed.as_bytes());
        assert!(matches!(text.private_key(), Ok(Some(_))));
        assert_eq!(text.certificates(), Err(PemDamage::SectionWithoutEnd));
    }
}
