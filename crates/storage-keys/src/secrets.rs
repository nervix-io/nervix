//! Reading the key document and the secrets it references.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Bounded reads of the document file and secret files, environment secrets, base64
//!   decoding into cleared cells and the classification of each failure.
//! - **Depends on.** Tokio's filesystem, the maintained base64 implementation, `zeroize` and the
//!   crypto boundary's fixed-width secrets.
//! - **Must not know.** Key semantics, generations, adoption rules or runtime policy.

use std::{io, path::Path};

use base64::Engine as _;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_crypto::secret::SecretBytes;
use tokio::io::AsyncReadExt as _;
use zeroize::{Zeroize as _, Zeroizing};

use crate::{document::SecretSource, provider::Unavailability};

/// Width of every secret: an AES-256 key-encryption key, a derivation root or the metadata secret.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "AES-256 and HMAC-SHA-256 keys are 256 bits")
)]
pub const SECRET_LEN: usize = 32;

/// The most bytes read from one secret file: the 44 base64 characters of a 32-byte secret, one
/// line ending of up to two bytes, and one byte more to tell a longer file apart.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "base64 of a 32-byte secret is 44 characters; a file may add one CRLF or LF"
    )
)]
const SECRET_FILE_READ_BYTES: usize = 47;

/// Decoding scratch large enough for any base64 text a secret source may hold.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "standard base64 of at most 47 bytes decodes to at most 35 bytes"
    )
)]
const DECODE_SCRATCH_LEN: usize = 48;

fn classify(error: &io::Error) -> Unavailability {
    match error.kind() {
        io::ErrorKind::PermissionDenied => Unavailability::AccessDenied,
        _ => Unavailability::SourceUnreachable,
    }
}

/// Decode standard base64 holding exactly one 32-byte secret.
fn decode(text: &[u8]) -> Result<SecretBytes<SECRET_LEN>, Unavailability> {
    let mut scratch = Zeroizing::new([0_u8; DECODE_SCRATCH_LEN]);
    let Ok(length) = base64::engine::general_purpose::STANDARD.decode_slice(text, &mut *scratch)
    else {
        return Err(Unavailability::InvalidMaterial);
    };
    if length != SECRET_LEN {
        return Err(Unavailability::InvalidMaterial);
    }
    Ok(SecretBytes::fill_with(|secret| {
        secret.copy_from_slice(&scratch[..SECRET_LEN]);
    }))
}

/// Strip one trailing line ending a file editor or `openssl rand -base64 32` adds.
fn without_line_ending(text: &[u8]) -> &[u8] {
    if let Some(stripped) = text.strip_suffix(b"\r\n") {
        return stripped;
    }
    if let Some(stripped) = text.strip_suffix(b"\n") {
        return stripped;
    }
    text
}

/// Resolve one secret reference into its bytes, clearing every intermediate buffer.
pub(crate) async fn resolve(source: SecretSource) -> Result<SecretBytes<SECRET_LEN>, Unavailability> {
    match source {
        SecretSource::Base64(mut text) => {
            let decoded = decode(text.as_bytes());
            text.zeroize();
            decoded
        }
        SecretSource::Env(name) => {
            let Some(value) = std::env::var_os(&name) else {
                return Err(Unavailability::SourceUnreachable);
            };
            let mut value = value.into_encoded_bytes();
            let decoded = decode(&value);
            value.zeroize();
            decoded
        }
        SecretSource::File(path) => read_secret_file(&path).await,
    }
}

async fn read_secret_file(path: &Path) -> Result<SecretBytes<SECRET_LEN>, Unavailability> {
    let file = match tokio::fs::File::open(path).await {
        Ok(file) => file,
        Err(error) => return Err(classify(&error)),
    };
    let mut text = Zeroizing::new([0_u8; SECRET_FILE_READ_BYTES]);
    let mut filled = 0;
    let read_limit = u64::try_from(SECRET_FILE_READ_BYTES)
        .assured("the 47-byte secret file read fits every integer width");
    let mut bounded = file.take(read_limit);
    loop {
        let Some(remaining) = text.get_mut(filled..) else {
            break;
        };
        if remaining.is_empty() {
            break;
        }
        match bounded.read(remaining).await {
            Ok(0) => break,
            Ok(read) => {
                filled = filled
                    .checked_add(read)
                    .assured("a read fills at most the remaining slice of a 47-byte buffer");
            }
            Err(error) => return Err(classify(&error)),
        }
    }
    if filled == SECRET_FILE_READ_BYTES {
        return Err(Unavailability::InvalidMaterial);
    }
    decode(without_line_ending(&text[..filled]))
}

/// Why a document could not be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DocumentReadFailure {
    Unavailable(Unavailability),
    TooLarge { length: u64, limit: u64 },
}

/// Read at most `limit` bytes of the document file, into a buffer cleared when dropped.
pub(crate) async fn read_document_file(
    path: &Path,
    limit: u64,
) -> Result<Zeroizing<Vec<u8>>, DocumentReadFailure> {
    let file = tokio::fs::File::open(path)
        .await
        .map_err(|error| DocumentReadFailure::Unavailable(classify(&error)))?;
    let mut bytes = Zeroizing::new(Vec::new());
    // Saturation: one byte past the limit tells a larger file apart, and a limit of u64::MAX
    // already reads everything.
    let read_limit = limit.saturating_add(1);
    file.take(read_limit)
        .read_to_end(&mut bytes)
        .await
        .map_err(|error| DocumentReadFailure::Unavailable(classify(&error)))?;
    let length = u64::try_from(bytes.len())
        .assured("every supported target addresses memory with at most 64 bits");
    if length > limit {
        return Err(DocumentReadFailure::TooLarge { length, limit });
    }
    Ok(bytes)
}

#[cfg(all(test, not(feature = "shuttle")))]
mod tests {
    use std::os::unix::fs::PermissionsExt as _;

    use super::*;

    const SECRET_TEXT: &str = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=";

    #[nervix_primitives::test]
    async fn every_source_decodes_the_same_secret() {
        let directory = tempfile::tempdir().assured("a temporary directory");
        let expected: [u8; 32] = std::array::from_fn(|index| u8::try_from(index).assured("32 indexes fit a byte"));
        let inline = resolve(SecretSource::Base64(SECRET_TEXT.to_owned())).await;
        assert_eq!(inline.map(|secret| *secret.expose()), Ok(expected));

        for ending in ["", "\n", "\r\n"] {
            let path = directory.path().join(format!("secret{}", ending.len()));
            std::fs::write(&path, format!("{SECRET_TEXT}{ending}")).assured("write");
            let read = resolve(SecretSource::File(path)).await;
            assert_eq!(read.map(|secret| *secret.expose()), Ok(expected));
        }
    }

    #[nervix_primitives::test]
    async fn each_failure_has_its_class() {
        let directory = tempfile::tempdir().assured("a temporary directory");
        let missing = directory.path().join("missing");
        assert_eq!(
            resolve(SecretSource::File(missing)).await.map(|_| ()),
            Err(Unavailability::SourceUnreachable)
        );
        assert_eq!(
            resolve(SecretSource::Env("NERVIX_STORAGE_KEYS_TEST_UNSET_VARIABLE".to_owned()))
                .await
                .map(|_| ()),
            Err(Unavailability::SourceUnreachable)
        );
        for invalid in [
            "not base64!",
            "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHg==",
            "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gIQ==",
            "",
        ] {
            assert_eq!(
                resolve(SecretSource::Base64(invalid.to_owned()))
                    .await
                    .map(|_| ()),
                Err(Unavailability::InvalidMaterial),
                "{invalid:?}"
            );
        }
        let long = directory.path().join("long");
        std::fs::write(&long, format!("{SECRET_TEXT}\n\n\n")).assured("write");
        assert_eq!(
            resolve(SecretSource::File(long)).await.map(|_| ()),
            Err(Unavailability::InvalidMaterial)
        );

        // A root process reads every file, so permission is only meaningful for other users.
        let denied = directory.path().join("denied");
        std::fs::write(&denied, SECRET_TEXT).assured("write");
        std::fs::set_permissions(&denied, std::fs::Permissions::from_mode(0o000))
            .assured("set permissions");
        if std::fs::read(&denied).is_err() {
            assert_eq!(
                resolve(SecretSource::File(denied)).await.map(|_| ()),
                Err(Unavailability::AccessDenied)
            );
        }
    }

    #[nervix_primitives::test]
    async fn a_document_above_its_limit_is_refused_after_reading_one_byte_more() {
        let directory = tempfile::tempdir().assured("a temporary directory");
        let path = directory.path().join("keys.json");
        std::fs::write(&path, vec![b' '; 11]).assured("write");
        assert_eq!(
            read_document_file(&path, 10).await.map(|bytes| bytes.len()),
            Err(DocumentReadFailure::TooLarge {
                length: 11,
                limit: 10
            })
        );
        assert_eq!(
            read_document_file(&path, 11).await.map(|bytes| bytes.len()),
            Ok(11)
        );
    }
}
