//! Key-pair JWT authentication for a Snowflake client.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Reading a mounted unencrypted PKCS#8 PEM RSA signing key up to a fixed length,
//!   computing the Snowflake SQL API `iss` (`<ACCOUNT>.<USER>.SHA256:<FP>`) and `sub`
//!   (`<ACCOUNT>.<USER>`) claims from normalized uppercase account and user identifiers and the
//!   key's DER SubjectPublicKeyInfo SHA-256 fingerprint, and signing fresh short-lived RS256 JWTs
//!   on demand from the node clock.
//! - **Depends on.** `nervix-crypto` (AWS-LC-backed RSA PKCS#8 loading, SPKI SHA-256 and RS256 JWT
//!   signing), `nervix-models` (Snowflake account and user identifier normalization), `data-encoding`
//!   for standard base64, `serde` for claims serialization, and `zeroize` for clearing secrets.
//! - **Must not know.** HTTP, SQL, retries, statement handles, or background timers.
//!
//! No error or debug representation names the file path, key bytes, or generated JWT text.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns key-pair JWT signing for a Snowflake client")
)]

use std::{fmt, fs::File, io::Read as _};

use arch_into::ArchInto as _;
use data_encoding::BASE64;
use error_stack::{Report, ResultExt as _};
use meticulous::ResultExt as _;
use nervix_crypto::rsa::{MAX_PKCS8_PEM_BYTES, RsaPrivateKeyError, RsaSigningKey};
use nervix_models::{Timestamp, normalize_snowflake_account, normalize_snowflake_user};
use serde::Serialize;
use thiserror::Error;
use zeroize::Zeroizing;

/// Snowflake SQL API limits key-pair JWT lifetimes to at most one hour (3600 seconds).
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "Snowflake SQL API key-pair authentication rejects tokens whose lifetime exceeds \
                  1 hour (3600 seconds)"
    )
)]
pub(crate) const MAX_JWT_LIFETIME_SECS: u64 = 3_600;

/// Short on-demand lifetime for each freshly signed HTTP request JWT.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a freshly signed per-call JWT uses a 60-second validity window, well within \
                  Snowflake's 3600-second ceiling while tolerating brief transport delay"
    )
)]
pub(crate) const JWT_LIFETIME_SECS: u64 = 60;

/// Maximum bytes read from a private key file (one byte past the PKCS#8 PEM limit to detect
/// oversize inputs without reading unbounded files).
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "reading one byte past MAX_PKCS8_PEM_BYTES detects oversize files without \
                  unbounded memory allocation"
    )
)]
const READ_BYTES: usize = MAX_PKCS8_PEM_BYTES + 1;

/// Why a key-pair credential could not be loaded. Never includes file paths or key bytes.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(crate) enum KeyPairError {
    /// The filesystem error is beneath.
    #[error("the private key file could not be read")]
    Unreadable,
    #[error("the private key file holds more than {limit} bytes")]
    TooLong { limit: usize },
    #[error("the Snowflake account identifier is invalid for key-pair authentication")]
    InvalidAccount,
    #[error("the Snowflake user identifier is invalid for key-pair authentication")]
    InvalidUser,
    #[error("{0}")]
    InvalidPrivateKey(RsaPrivateKeyError),
}

/// Why a key-pair JWT could not be signed for a request. Never includes key material or JWT text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub(crate) enum KeyPairSignError {
    #[error("the node UTC clock is outside the valid JWT timestamp range")]
    InvalidClock,
    #[error("the Snowflake key-pair JWT could not be signed")]
    Signing,
}

/// Snowflake SQL API v2 key-pair JWT claims (`iss`, `sub`, `iat`, `exp`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct SnowflakeJwtClaims<'a> {
    pub(crate) iss: &'a str,
    pub(crate) sub: &'a str,
    pub(crate) iat: u64,
    pub(crate) exp: u64,
}

/// Validated Snowflake key-pair signing credential with precomputed normalized claims.
pub(crate) struct KeyPairCredential {
    issuer: String,
    subject: String,
    signing_key: RsaSigningKey,
}

impl fmt::Debug for KeyPairCredential {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("KeyPairCredential")
            .field("subject", &self.subject)
            .finish_non_exhaustive()
    }
}

impl KeyPairCredential {
    /// Reads and validates an unencrypted PKCS#8 PEM RSA private key from `path` together with
    /// `account` and `user`. Waits on the filesystem, so callers must invoke this on a blocking
    /// thread.
    pub(crate) fn read(
        account: &str,
        user: &str,
        path: &str,
    ) -> error_stack::Result<Self, KeyPairError> {
        let file = File::open(path).change_context(KeyPairError::Unreadable)?;
        let mut content = Zeroizing::new(Vec::with_capacity(READ_BYTES));
        file.take(READ_BYTES.arch_into())
            .read_to_end(&mut content)
            .change_context(KeyPairError::Unreadable)?;
        if content.len() > MAX_PKCS8_PEM_BYTES {
            return Err(Report::new(KeyPairError::TooLong {
                limit: MAX_PKCS8_PEM_BYTES,
            }));
        }
        Self::from_pem(account, user, &content)
    }

    /// Parses an unencrypted PKCS#8 PEM RSA private key from `pem` and precomputes the Snowflake
    /// `iss` and `sub` claims.
    pub(crate) fn from_pem(
        account: &str,
        user: &str,
        pem: &[u8],
    ) -> error_stack::Result<Self, KeyPairError> {
        let normalized_account =
            normalize_snowflake_account(account).change_context(KeyPairError::InvalidAccount)?;
        let normalized_user =
            normalize_snowflake_user(user).change_context(KeyPairError::InvalidUser)?;
        let signing_key = match RsaSigningKey::from_pkcs8_pem(pem) {
            Ok(signing_key) => signing_key,
            Err(report) => {
                let reason = *report.current_context();
                return Err(report.change_context(KeyPairError::InvalidPrivateKey(reason)));
            }
        };
        let fingerprint = BASE64.encode(signing_key.spki_sha256());
        let subject = format!("{normalized_account}.{normalized_user}");
        let issuer = format!("{subject}.SHA256:{fingerprint}");
        Ok(Self {
            issuer,
            subject,
            signing_key,
        })
    }

    /// Computes the JWT `iat` and `exp` timestamps (UTC seconds) for `now_utc`, enforcing
    /// Snowflake's 1-hour maximum lifetime and rejecting pre-epoch or overflowing clocks.
    pub(crate) fn claim_window(
        now_utc: Timestamp,
    ) -> error_stack::Result<(u64, u64), KeyPairSignError> {
        const { assert!(JWT_LIFETIME_SECS > 0 && JWT_LIFETIME_SECS <= MAX_JWT_LIFETIME_SECS) };

        let millis = now_utc.unix_millis();
        if millis < 0 {
            return Err(Report::new(KeyPairSignError::InvalidClock));
        }
        let iat = u64::try_from(millis / 1_000)
            .verified("non-negative Unix milliseconds divided by 1000 fit in u64");
        let exp = iat
            .checked_add(JWT_LIFETIME_SECS)
            .ok_or_else(|| Report::new(KeyPairSignError::InvalidClock))?;
        if exp - iat > MAX_JWT_LIFETIME_SECS {
            return Err(Report::new(KeyPairSignError::InvalidClock));
        }
        Ok((iat, exp))
    }

    /// Signs a fresh RS256 Snowflake SQL API JWT for `now_utc`.
    pub(crate) fn sign_at(
        &self,
        now_utc: Timestamp,
    ) -> error_stack::Result<Zeroizing<String>, KeyPairSignError> {
        let (iat, exp) = Self::claim_window(now_utc)?;
        let claims = SnowflakeJwtClaims {
            iss: &self.issuer,
            sub: &self.subject,
            iat,
            exp,
        };
        self.signing_key
            .sign_rs256_jwt(&claims)
            .change_context(KeyPairSignError::Signing)
    }

    #[cfg(test)]
    pub(crate) fn issuer(&self) -> &str {
        &self.issuer
    }

    #[cfg(test)]
    pub(crate) fn subject(&self) -> &str {
        &self.subject
    }

    #[cfg(test)]
    pub(crate) fn spki_der(&self) -> &[u8] {
        self.signing_key.spki_der()
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_arbitrary::Entropy;
    use nervix_crypto::rsa::{RsaSigningKey, verify_rs256_jwt};
    use serde::Deserialize;

    use super::*;

    #[derive(Debug, Deserialize, PartialEq, Eq)]
    struct DecodedClaims {
        iss: String,
        sub: String,
        iat: u64,
        exp: u64,
    }

    fn synthetic_pem() -> nervix_crypto::rsa::RsaPkcs8Pem {
        RsaSigningKey::generate_rsa2048_pkcs8_pem()
            .expect("AWS-LC generates synthetic RSA-2048 keys")
    }

    #[test]
    fn signs_valid_rs256_jwt_with_normalized_snowflake_claims_and_spki_fingerprint() {
        let pem = synthetic_pem();
        let credential = KeyPairCredential::from_pem("example.test", "device_writer", pem.as_ref())
            .expect("valid PKCS#8 PEM and identifiers load");

        assert_eq!(credential.subject(), "EXAMPLE-TEST.DEVICE_WRITER");
        assert!(
            credential
                .issuer()
                .starts_with("EXAMPLE-TEST.DEVICE_WRITER.SHA256:")
        );
        let fp = credential
            .issuer()
            .strip_prefix("EXAMPLE-TEST.DEVICE_WRITER.SHA256:")
            .expect("issuer carries SHA256 fingerprint");
        assert_eq!(
            BASE64
                .decode(fp.as_bytes())
                .expect("valid standard base64")
                .len(),
            32
        );

        let now = Timestamp::from_unix_nanos(1_796_515_200_999_000_000);
        let jwt = credential.sign_at(now).expect("fresh JWT signs cleanly");
        let decoded: DecodedClaims = verify_rs256_jwt(jwt.as_str(), credential.spki_der())
            .expect("SPKI DER verifies RS256 signature");
        assert_eq!(decoded.sub, "EXAMPLE-TEST.DEVICE_WRITER");
        assert_eq!(decoded.iss, credential.issuer());
        assert_eq!(decoded.iat, 1_796_515_200);
        assert_eq!(decoded.exp, 1_796_515_260);
        assert!(decoded.exp - decoded.iat <= MAX_JWT_LIFETIME_SECS);
    }

    #[test]
    fn claim_window_rejects_pre_epoch_and_overflow_timestamps() {
        let pre_epoch = Timestamp::from_unix_nanos(-1_000_000);
        let err = KeyPairCredential::claim_window(pre_epoch).expect_err("pre-epoch must fail");
        assert_eq!(*err.current_context(), KeyPairSignError::InvalidClock);

        let epoch = Timestamp::from_unix_nanos(0);
        assert_eq!(
            KeyPairCredential::claim_window(epoch).expect("epoch is valid"),
            (0, JWT_LIFETIME_SECS)
        );
    }

    #[test]
    fn rejects_oversize_missing_and_malformed_files_without_leaking_secrets_or_paths() {
        let dir = tempfile::tempdir().expect("tempdir");
        let missing = dir.path().join("secret-missing-key.p8");
        let err = KeyPairCredential::read("ORG-ACCT", "USER1", missing.to_str().expect("utf8"))
            .expect_err("missing key file fails");
        assert_eq!(*err.current_context(), KeyPairError::Unreadable);
        for rendered in [format!("{err:#}"), format!("{err:?}")] {
            assert!(!rendered.contains("secret-missing-key"), "{rendered}");
        }

        let big_path = dir.path().join("too-big.p8");
        std::fs::write(&big_path, vec![b'A'; MAX_PKCS8_PEM_BYTES + 1]).expect("write");
        let err = KeyPairCredential::read("ORG-ACCT", "USER1", big_path.to_str().expect("utf8"))
            .expect_err("oversize file fails");
        assert_eq!(
            *err.current_context(),
            KeyPairError::TooLong {
                limit: MAX_PKCS8_PEM_BYTES
            }
        );

        let bad_pem = b"-----BEGIN PRIVATE KEY-----\nSECRETKEYBYTES\n-----END PRIVATE KEY-----\n";
        let err =
            KeyPairCredential::from_pem("ORG-ACCT", "USER1", bad_pem).expect_err("bad PEM fails");
        for rendered in [format!("{err:#}"), format!("{err:?}")] {
            assert!(!rendered.contains("SECRETKEYBYTES"), "{rendered}");
        }

        let pem = synthetic_pem();
        let cred = KeyPairCredential::from_pem("ORG-ACCT", "USER1", pem.as_ref()).expect("valid");
        let debug = format!("{cred:?}");
        assert!(debug.contains("ORG-ACCT.USER1"), "{debug}");
        assert!(!debug.contains("BEGIN PRIVATE KEY"), "{debug}");
        assert!(!debug.contains(pem.as_str()), "{debug}");
    }

    #[test]
    fn bolero_key_pair_from_pem_rejects_arbitrary_non_key_bytes_without_panic() {
        bolero::check!()
            .with_iterations(256)
            .with_max_len(512)
            .for_each(|bytes: &[u8]| {
                let outcome = KeyPairCredential::from_pem("EXAMPLE-TEST", "DEVICE_WRITER", bytes);
                assert!(
                    outcome.is_err(),
                    "random bytes must never parse as an RSA key"
                );
            });
    }

    #[test]
    fn bolero_snowflake_claim_window_is_bounded_within_one_hour_for_valid_timestamps() {
        bolero::check!()
            .with_iterations(256)
            .with_max_len(16)
            .for_each(|bytes: &[u8]| {
                let mut entropy = Entropy::new(bytes);
                let mut raw = [0u8; 8];
                for slot in &mut raw {
                    *slot = entropy.byte();
                }
                let nanos = i64::from_le_bytes(raw);
                let ts = Timestamp::from_unix_nanos(nanos);
                let millis = ts.unix_millis();
                match KeyPairCredential::claim_window(ts) {
                    Ok((iat, exp)) => {
                        assert!(millis >= 0);
                        assert_eq!(iat, u64::try_from(millis / 1_000).expect("non-negative"));
                        assert_eq!(exp - iat, JWT_LIFETIME_SECS);
                        assert!(exp - iat <= MAX_JWT_LIFETIME_SECS);
                    }
                    Err(err) => {
                        assert_eq!(*err.current_context(), KeyPairSignError::InvalidClock);
                        assert!(millis < 0);
                    }
                }
            });
    }
}
