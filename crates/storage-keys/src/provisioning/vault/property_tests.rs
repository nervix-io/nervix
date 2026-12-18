//! Bounded properties of the Transit answers the Vault authority reads: a served answer gives back
//! its exact secret and its whole ciphertext, and an answer of any status and any bytes is refused
//! or read without a panic.

use base64::Engine as _;
use reqwest::StatusCode;

use super::transit::{TransitError, data_key_answer, decrypt_answer, encrypt_answer};
use crate::provisioning::wrapped::MAX_WRAPPED_SECRET_BYTES;

/// A served answer's members: the secret, the ciphertext Vault wrote, and members the authority
/// leaves unread.
#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedAnswer {
    secret: [u8; 32],
    ciphertext: String,
    key_version: u64,
    warnings: Option<Vec<String>>,
}

impl GeneratedAnswer {
    fn bytes(&self, data: serde_json::Value) -> Vec<u8> {
        serde_json::json!({
            "request_id": "265c3df9-8fa3-86ca-cff0-12f972a10d6c",
            "lease_id": "",
            "renewable": false,
            "lease_duration": 0,
            "data": data,
            "wrap_info": null,
            "warnings": self.warnings,
            "auth": null,
            "mount_type": "transit",
        })
        .to_string()
        .into_bytes()
    }

    fn plaintext(&self) -> String {
        base64::engine::general_purpose::STANDARD.encode(self.secret)
    }

    /// Whether a document can hold the ciphertext as a wrapped secret.
    fn holds(&self) -> bool {
        !self.ciphertext.is_empty() && self.ciphertext.len() <= MAX_WRAPPED_SECRET_BYTES
    }
}

#[test]
fn bolero_transit_answers_give_back_their_exact_secret_and_ciphertext() {
    bolero::check!()
        .with_type::<GeneratedAnswer>()
        .with_iterations(256)
        .with_max_len(16 * 1024)
        .for_each(|generated| {
            let data_key = data_key_answer(
                StatusCode::OK,
                &generated.bytes(serde_json::json!({
                    "plaintext": generated.plaintext(),
                    "ciphertext": generated.ciphertext,
                    "key_version": generated.key_version,
                })),
            );
            let encrypted = encrypt_answer(
                StatusCode::OK,
                &generated.bytes(serde_json::json!({
                    "ciphertext": generated.ciphertext,
                    "key_version": generated.key_version,
                })),
            );
            if generated.holds() {
                match data_key.map_err(|report| *report.current_context()) {
                    Ok(data_key) => {
                        assert_eq!(data_key.secret.expose(), &generated.secret);
                        assert_eq!(data_key.wrapped.as_bytes(), generated.ciphertext.as_bytes());
                    }
                    Err(error) => panic!("a served data key answer was refused as {error:?}"),
                }
                match encrypted.map_err(|report| *report.current_context()) {
                    Ok(encrypted) => {
                        assert_eq!(encrypted.as_bytes(), generated.ciphertext.as_bytes());
                    }
                    Err(error) => panic!("a served encrypt answer was refused as {error:?}"),
                }
            } else {
                assert_eq!(
                    data_key.err().map(|report| *report.current_context()),
                    Some(TransitError::Malformed)
                );
                assert_eq!(
                    encrypted.err().map(|report| *report.current_context()),
                    Some(TransitError::Malformed)
                );
            }
            let decrypted = decrypt_answer(
                StatusCode::OK,
                &generated.bytes(serde_json::json!({"plaintext": generated.plaintext()})),
            );
            match decrypted.map_err(|report| *report.current_context()) {
                Ok(decrypted) => assert_eq!(decrypted.expose(), &generated.secret),
                Err(error) => panic!("a served decrypt answer was refused as {error:?}"),
            }
        });
}

#[test]
fn bolero_malformed_transit_answers_are_refused_without_panicking() {
    bolero::check!()
        .with_type::<(u16, Vec<u8>)>()
        .with_iterations(256)
        .with_max_len(4096)
        .for_each(|(status, body)| {
            let Ok(status) = StatusCode::from_u16(*status) else {
                return;
            };
            let read = [
                data_key_answer(status, body).is_ok(),
                encrypt_answer(status, body).is_ok(),
                decrypt_answer(status, body).is_ok(),
            ];
            if status != StatusCode::OK {
                assert_eq!(read, [false; 3], "only a 200 OK answer is read");
            }
        });
}
