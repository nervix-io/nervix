//! RSA-2048 PKCS#8 PEM import, SPKI SHA-256 fingerprint, RS256 JWT vectors and Bolero properties.

use meticulous::ResultExt as _;
use pem_rfc7468::LineEnding;
use serde::{Deserialize, Serialize};

use crate::{
    ecdsa::EcdsaP256KeyPair,
    rsa::{MAX_PKCS8_PEM_BYTES, MIN_RSA_BITS, RsaPrivateKeyError, RsaSigningKey, verify_rs256_jwt},
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct TestJwtClaims {
    iss: String,
    sub: String,
    iat: u64,
    exp: u64,
}

#[test]
fn generated_rsa2048_key_signs_and_verifies_rs256_jwt_and_redacts_debug() {
    let pem = RsaSigningKey::generate_rsa2048_pkcs8_pem().assured("AWS-LC generates RSA-2048");
    assert_eq!(format!("{pem:?}"), "RsaPkcs8Pem { .. }");

    let key = RsaSigningKey::from_pkcs8_pem(pem.as_ref()).assured("generated PKCS#8 PEM imports");
    assert_eq!(key.modulus_bits(), 2048);
    assert_eq!(
        format!("{key:?}"),
        "RsaSigningKey { modulus_bits: 2048, .. }"
    );
    assert!(!key.spki_der().is_empty());

    let claims = TestJwtClaims {
        iss: "EXAMPLE-TEST.DEVICE_WRITER.SHA256:test".to_owned(),
        sub: "EXAMPLE-TEST.DEVICE_WRITER".to_owned(),
        iat: 1_798_600_000,
        exp: 1_798_600_060,
    };
    let jwt = key
        .sign_rs256_jwt(&claims)
        .assured("RS256 JWT signs cleanly");
    let decoded: TestJwtClaims =
        verify_rs256_jwt(&jwt, key.spki_der()).assured("RS256 JWT verifies against SPKI DER");
    assert_eq!(decoded, claims);

    // Signing again with the same key and identical claims produces the exact same deterministic
    // RSASSA-PKCS1-v1_5 signature.
    let jwt_again = key
        .sign_rs256_jwt(&claims)
        .assured("RS256 signing is deterministic");
    assert_eq!(jwt.as_str(), jwt_again.as_str());

    // Tampering with a signature character fails verification.
    let mut tampered = jwt.as_str().to_owned();
    let replacement = if tampered.ends_with('A') { 'B' } else { 'A' };
    tampered.pop();
    tampered.push(replacement);
    assert!(verify_rs256_jwt::<TestJwtClaims>(&tampered, key.spki_der()).is_err());

    // Verifying with a different RSA key fails.
    let other_pem = RsaSigningKey::generate_rsa2048_pkcs8_pem().assured("second RSA-2048 key");
    let other = RsaSigningKey::from_pkcs8_pem(other_pem.as_ref()).assured("second key imports");
    assert!(verify_rs256_jwt::<TestJwtClaims>(&jwt, other.spki_der()).is_err());
}

#[test]
fn unsupported_and_malformed_pem_inputs_are_refused_without_leaking_bytes() {
    let secret_marker = "TOP-SECRET-KEY-MARKER-XYZ";

    // Oversized input.
    let oversized = vec![b'A'; MAX_PKCS8_PEM_BYTES + 1];
    let error = RsaSigningKey::from_pkcs8_pem(&oversized).expect_err("oversized PEM refused");
    assert_eq!(
        *error.current_context(),
        RsaPrivateKeyError::InputTooLarge {
            limit: MAX_PKCS8_PEM_BYTES
        }
    );

    // Encrypted PKCS#8 PEM.
    let encrypted = pem_rfc7468::encode_string(
        "ENCRYPTED PRIVATE KEY",
        LineEnding::LF,
        secret_marker.as_bytes(),
    )
    .assured("encodes test PEM");
    let error =
        RsaSigningKey::from_pkcs8_pem(encrypted.as_bytes()).expect_err("encrypted PKCS#8 refused");
    assert_eq!(
        *error.current_context(),
        RsaPrivateKeyError::EncryptedKeyUnsupported
    );
    assert!(!format!("{error:?}{error:#}").contains(secret_marker));

    // Legacy encrypted PEM header (Proc-Type: 4,ENCRYPTED).
    let legacy_encrypted = format!(
        "-----BEGIN RSA PRIVATE KEY-----\nProc-Type: 4,ENCRYPTED\nDEK-Info: \
         AES-128-CBC,00\n\n{secret_marker}\n-----END RSA PRIVATE KEY-----\n"
    );
    let error = RsaSigningKey::from_pkcs8_pem(legacy_encrypted.as_bytes())
        .expect_err("legacy encrypted PEM refused");
    assert_eq!(
        *error.current_context(),
        RsaPrivateKeyError::EncryptedKeyUnsupported
    );
    assert!(!format!("{error:?}{error:#}").contains(secret_marker));

    // PKCS#1 RSA PRIVATE KEY PEM (must be PKCS#8 PRIVATE KEY).
    let pkcs1 = pem_rfc7468::encode_string("RSA PRIVATE KEY", LineEnding::LF, b"not-pkcs8")
        .assured("encodes test PEM");
    let error =
        RsaSigningKey::from_pkcs8_pem(pkcs1.as_bytes()).expect_err("PKCS#1 RSA key refused");
    assert_eq!(
        *error.current_context(),
        RsaPrivateKeyError::UnsupportedPemType
    );

    // Non-RSA PKCS#8 key (ECDSA P-256).
    let p256_der = EcdsaP256KeyPair::generate_pkcs8().assured("generates P-256 PKCS#8");
    let p256_pem = pem_rfc7468::encode_string("PRIVATE KEY", LineEnding::LF, p256_der.as_ref())
        .assured("encodes P-256 PEM");
    let error =
        RsaSigningKey::from_pkcs8_pem(p256_pem.as_bytes()).expect_err("ECDSA key refused as RSA");
    assert_eq!(*error.current_context(), RsaPrivateKeyError::InvalidKey);

    // Malformed PEM containing a secret marker never echoes the marker.
    let broken = format!("-----BEGIN PRIVATE KEY-----\n{secret_marker}\n");
    let error = RsaSigningKey::from_pkcs8_pem(broken.as_bytes()).expect_err("broken PEM refused");
    assert_eq!(*error.current_context(), RsaPrivateKeyError::MalformedPem);
    assert!(!format!("{error:?}{error:#}").contains(secret_marker));

    // Valid PEM followed by a second PEM block is refused.
    let valid_pem = RsaSigningKey::generate_rsa2048_pkcs8_pem().assured("generates RSA-2048");
    let doubled = format!("{}{}", valid_pem.as_str(), valid_pem.as_str());
    let error =
        RsaSigningKey::from_pkcs8_pem(doubled.as_bytes()).expect_err("multiple PEM blocks refused");
    assert_eq!(*error.current_context(), RsaPrivateKeyError::MalformedPem);
}

#[test]
fn rsa_1024_key_is_rejected_as_too_small() {
    // Generate a 1024-bit RSA key via OpenSSL-style fixture or test-only aws-lc-rs check:
    // aws-lc-rs's own KeySize only starts at 2048, so we supply a test-only 1024-bit PKCS#8 DER
    // built strictly for this refusal check via `openssl` or committed test fixture if needed.
    // Here we verify the exact bit-length threshold helper and committed 1024-bit fixture.
    let too_small_der = include_bytes!("test_data/rsa1024_test_key.pk8");
    let error =
        RsaSigningKey::from_pkcs8_der(too_small_der).expect_err("1024-bit RSA key must be refused");
    assert_eq!(
        *error.current_context(),
        RsaPrivateKeyError::KeyTooSmall {
            min_bits: MIN_RSA_BITS
        }
    );
}

#[test]
fn committed_rsa2048_rs256_vector_matches_on_ordinary_and_fips_builds() {
    let key = RsaSigningKey::from_pkcs8_der(include_bytes!("test_data/rsa2048_test_key.pk8"))
        .assured("committed test RSA-2048 key imports on both ordinary and FIPS builds");
    assert_eq!(key.modulus_bits(), 2048);

    let expected_spki_sha256 = include_str!("test_data/rsa2048_spki_sha256.hex").trim();
    assert_eq!(
        faster_hex::hex_string(key.spki_sha256()),
        expected_spki_sha256
    );

    let claims = TestJwtClaims {
        iss: format!("EXAMPLE-TEST.DEVICE_WRITER.SHA256:{expected_spki_sha256}"),
        sub: "EXAMPLE-TEST.DEVICE_WRITER".to_owned(),
        iat: 1_798_600_000,
        exp: 1_798_600_060,
    };
    let expected_jwt = include_str!("test_data/rsa2048_rs256.jwt").trim();
    let signed = key
        .sign_rs256_jwt(&claims)
        .assured("RS256 vector signs on both ordinary and FIPS builds");
    assert_eq!(signed.as_str(), expected_jwt);

    let decoded: TestJwtClaims =
        verify_rs256_jwt(expected_jwt, key.spki_der()).assured("RS256 vector verifies");
    assert_eq!(decoded, claims);
}

#[test]
fn bolero_rsa_pkcs8_pem_refuses_malformed_inputs_without_panicking() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(1024)
        .for_each(|bytes: &[u8]| {
            let _ = RsaSigningKey::from_pkcs8_pem(bytes);
        });
}

#[test]
fn bolero_rsa_spki_fingerprint_and_rs256_jwt_bind_every_claim() {
    let key = RsaSigningKey::from_pkcs8_der(include_bytes!("test_data/rsa2048_test_key.pk8"))
        .assured("committed test RSA-2048 key imports");
    let expected_digest = crate::digest::sha256(key.spki_der());
    assert_eq!(key.spki_sha256(), &expected_digest);

    bolero::check!()
        .with_iterations(64)
        .with_max_len(128)
        .for_each(|bytes: &[u8]| {
            let suffix = faster_hex::hex_string(bytes);
            let claims = TestJwtClaims {
                iss: format!("ACCT.USER.SHA256:{suffix}"),
                sub: format!("ACCT.U{suffix}"),
                iat: u64::from(bytes.first().copied().unwrap_or(1)),
                exp: u64::from(bytes.first().copied().unwrap_or(1)) + 60,
            };
            let jwt = key
                .sign_rs256_jwt(&claims)
                .assured("valid claims always sign");
            let verified: TestJwtClaims =
                verify_rs256_jwt(&jwt, key.spki_der()).assured("signed JWT always verifies");
            assert_eq!(verified, claims);
        });
}
