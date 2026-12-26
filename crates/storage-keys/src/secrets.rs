//! Reading the key document and the secrets it references.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Bounded reads of the document file and secret files, environment secrets, base64
//!   decoding into cleared cells and the classification of each failure.
//! - **Depends on.** Tokio's filesystem, the maintained base64 implementation, `zeroize` and the
//!   crypto boundary's fixed-width secrets.
//! - **Must not know.** Key semantics, generations, adoption rules or runtime policy.

use std::{fmt, io, path::Path};

use base64::Engine as _;
use error_stack::{Report, Result};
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

/// Why a secret or the document could not be read, with the I/O failure beneath its class.
pub(crate) fn unreadable(error: io::Error) -> Report<Unavailability> {
    let class = match error.kind() {
        io::ErrorKind::PermissionDenied => Unavailability::AccessDenied,
        _ => Unavailability::SourceUnreachable,
    };
    Report::new(error).change_context(class)
}

/// The maintained decoder's refusal of a secret's base64 text, described by where the text went
/// wrong and never by its characters.
///
/// The decoder's own message names the offending byte, which can be a character of a nearly valid
/// secret, so this cause renders and debugs without it, and offers no source that would.
struct MalformedBase64(base64::DecodeSliceError);

impl fmt::Display for MalformedBase64 {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            base64::DecodeSliceError::DecodeError(base64::DecodeError::InvalidByte(offset, _)) => {
                write!(
                    formatter,
                    "a character outside standard base64 at offset {offset}"
                )
            }
            base64::DecodeSliceError::DecodeError(base64::DecodeError::InvalidLength(length)) => {
                write!(
                    formatter,
                    "{length} base64 symbols, a length no base64 text has"
                )
            }
            base64::DecodeSliceError::DecodeError(base64::DecodeError::InvalidLastSymbol {
                offset,
                ..
            }) => write!(
                formatter,
                "a last symbol at offset {offset} that no whole number of bytes encodes to"
            ),
            base64::DecodeSliceError::DecodeError(base64::DecodeError::InvalidPadding) => {
                formatter.write_str("padding other than standard base64's")
            }
            base64::DecodeSliceError::OutputSliceTooSmall => {
                write!(formatter, "more than the base64 of {SECRET_LEN} bytes")
            }
        }
    }
}

impl fmt::Debug for MalformedBase64 {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "MalformedBase64({self})")
    }
}

impl std::error::Error for MalformedBase64 {}

/// Decode standard base64 holding exactly one 32-byte secret.
pub(crate) fn decode(text: &[u8]) -> Result<SecretBytes<SECRET_LEN>, Unavailability> {
    let mut scratch = Zeroizing::new([0_u8; DECODE_SCRATCH_LEN]);
    let length = match base64::engine::general_purpose::STANDARD.decode_slice(text, &mut *scratch) {
        Ok(length) => length,
        Err(error) => {
            return Err(
                Report::new(MalformedBase64(error)).change_context(Unavailability::InvalidMaterial)
            );
        }
    };
    if length != SECRET_LEN {
        return Err(Report::new(Unavailability::InvalidMaterial)
            .attach_printable(format!("decodes to {length} bytes, not {SECRET_LEN}")));
    }
    Ok(SecretBytes::fill_with(|secret| {
        secret.copy_from_slice(&scratch[..SECRET_LEN]);
    }))
}

/// Strip one trailing line ending a file editor or `openssl rand -base64 32` adds.
pub(crate) fn without_line_ending(text: &[u8]) -> &[u8] {
    if let Some(stripped) = text.strip_suffix(b"\r\n") {
        return stripped;
    }
    if let Some(stripped) = text.strip_suffix(b"\n") {
        return stripped;
    }
    text
}

/// Resolve one secret reference into its bytes, clearing every intermediate buffer.
pub(crate) async fn resolve(
    source: SecretSource,
) -> Result<SecretBytes<SECRET_LEN>, Unavailability> {
    match source {
        SecretSource::Base64(text) => decode(text.as_bytes()),
        SecretSource::Env(name) => {
            let Some(value) = std::env::var_os(&name) else {
                return Err(Report::new(Unavailability::SourceUnreachable)
                    .attach_printable(format!("environment variable {name} is unset")));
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
        Err(error) => return Err(unreadable(error)),
    };
    let mut text = Zeroizing::new([0_u8; SECRET_FILE_READ_BYTES]);
    let mut filled = 0;
    let read_limit = u64::try_from(SECRET_FILE_READ_BYTES)
        .assured("the 47-byte secret file read fits every integer width");
    let mut bounded = file.take(read_limit);
    while let Some(remaining) = text.get_mut(filled..) {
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
            Err(error) => return Err(unreadable(error)),
        }
    }
    if filled == SECRET_FILE_READ_BYTES {
        return Err(
            Report::new(Unavailability::InvalidMaterial).attach_printable(format!(
                "the file holds more than {SECRET_FILE_READ_BYTES} bytes"
            )),
        );
    }
    decode(without_line_ending(&text[..filled]))
}

/// What reading the document file gave: its bytes, the length that exceeds the limit, or why it
/// could not be read.
pub(crate) enum DocumentRead {
    Read(Zeroizing<Vec<u8>>),
    TooLarge { length: u64, limit: u64 },
}

/// Read at most `limit` bytes of the document file, into a buffer cleared when dropped.
pub(crate) async fn read_document_file(
    path: &Path,
    limit: u64,
) -> Result<DocumentRead, Unavailability> {
    let file = tokio::fs::File::open(path).await.map_err(unreadable)?;
    let mut bytes = Zeroizing::new(Vec::new());
    let read_limit = nervix_primitives::expect_lint!(
        nervix::clamped_arithmetic,
        "one byte past the limit tells a larger file apart, and a limit of u64::MAX reads all",
        limit.saturating_add(1)
    );
    file.take(read_limit)
        .read_to_end(&mut bytes)
        .await
        .map_err(unreadable)?;
    let length = u64::try_from(bytes.len())
        .assured("every supported target addresses memory with at most 64 bits");
    if length > limit {
        return Ok(DocumentRead::TooLarge { length, limit });
    }
    Ok(DocumentRead::Read(bytes))
}

#[cfg(all(test, not(feature = "shuttle")))]
mod tests {
    use std::os::unix::fs::PermissionsExt as _;

    use super::*;

    fn class<T>(result: Result<T, Unavailability>) -> Option<Unavailability> {
        match result {
            Ok(_) => None,
            Err(report) => Some(*report.current_context()),
        }
    }

    fn bytes(result: Result<SecretBytes<SECRET_LEN>, Unavailability>) -> Option<[u8; 32]> {
        match result {
            Ok(secret) => Some(*secret.expose()),
            Err(_) => None,
        }
    }

    const SECRET_TEXT: &str = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=";

    #[nervix_primitives::test]
    async fn every_source_decodes_the_same_secret() {
        let directory = tempfile::tempdir().assured("a temporary directory");
        let expected: [u8; 32] =
            std::array::from_fn(|index| u8::try_from(index).assured("32 indexes fit a byte"));
        let inline = resolve(SecretSource::Base64(Zeroizing::new(SECRET_TEXT.to_owned()))).await;
        assert_eq!(bytes(inline), Some(expected));

        for ending in ["", "\n", "\r\n"] {
            let path = directory.path().join(format!("secret{}", ending.len()));
            std::fs::write(&path, format!("{SECRET_TEXT}{ending}")).assured("write");
            let read = resolve(SecretSource::File(path)).await;
            assert_eq!(bytes(read), Some(expected));
        }
    }

    #[nervix_primitives::test]
    async fn each_failure_has_its_class() {
        let directory = tempfile::tempdir().assured("a temporary directory");
        let missing = directory.path().join("missing");
        assert_eq!(
            class(resolve(SecretSource::File(missing)).await),
            Some(Unavailability::SourceUnreachable)
        );
        assert_eq!(
            class(
                resolve(SecretSource::Env(
                    "NERVIX_STORAGE_KEYS_TEST_UNSET_VARIABLE".to_owned()
                ))
                .await
            ),
            Some(Unavailability::SourceUnreachable)
        );
        for invalid in [
            "not base64!",
            "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHg==",
            "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gIQ==",
            "",
        ] {
            assert_eq!(
                class(resolve(SecretSource::Base64(Zeroizing::new(invalid.to_owned()))).await),
                Some(Unavailability::InvalidMaterial),
                "{invalid:?}"
            );
        }
        let long = directory.path().join("long");
        std::fs::write(&long, format!("{SECRET_TEXT}\n\n\n")).assured("write");
        assert_eq!(
            class(resolve(SecretSource::File(long)).await),
            Some(Unavailability::InvalidMaterial)
        );

        // A root process reads every file, so permission is only meaningful for other users.
        let denied = directory.path().join("denied");
        std::fs::write(&denied, SECRET_TEXT).assured("write");
        std::fs::set_permissions(&denied, std::fs::Permissions::from_mode(0o000))
            .assured("set permissions");
        if std::fs::read(&denied).is_err() {
            assert_eq!(
                class(resolve(SecretSource::File(denied)).await),
                Some(Unavailability::AccessDenied)
            );
        }
    }

    #[nervix_primitives::test]
    async fn a_document_above_its_limit_is_refused_after_reading_one_byte_more() {
        let directory = tempfile::tempdir().assured("a temporary directory");
        let path = directory.path().join("keys.json");
        std::fs::write(&path, vec![b' '; 11]).assured("write");
        let over = read_document_file(&path, 10)
            .await
            .assured("the file is readable");
        assert!(matches!(
            over,
            DocumentRead::TooLarge {
                length: 11,
                limit: 10
            }
        ));
        let within = read_document_file(&path, 11)
            .await
            .assured("the file is readable");
        let DocumentRead::Read(read) = within else {
            panic!("a document at its limit is read");
        };
        assert_eq!(read.len(), 11);
    }
}
