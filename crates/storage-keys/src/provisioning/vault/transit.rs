//! The Vault Transit HTTP API the Vault authority speaks: one bounded JSON request and answer per
//! operation, over HTTPS to the declared address, with the token Vault Agent keeps in its file
//! read again for every request.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The `datakey/plaintext`, `encrypt` and `decrypt` requests and answers, their
//!   bounds, reading the token file, classifying Vault's answers and decoding them without showing
//!   a secret.
//! - **Depends on.** Reqwest over the shared resolver and outward TLS policy, serde_json, the
//!   maintained base64 implementation, `url` and the crate's bounded secret decoding.
//! - **Must not know.** Documents, providers configurations or what the secrets are for.
//!
//! The client sends each request once: it follows no redirect, reads no proxy from the
//! environment and repeats nothing a refusal answered. A request has no deadline of its own: the
//! operation that sends it waits until Vault answers, the connection fails or its caller cancels
//! it. A body or an answer that holds a secret, and the token, live in buffers that never grow and
//! are cleared when they are dropped; the copies the HTTP and TLS stack makes while it sends and
//! reads are outside the client's reach.

use std::{fmt, path::PathBuf};

use base64::Engine as _;
use bytes::Bytes;
use error_stack::{Report, Result};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_crypto::secret::SecretBytes;
use nervix_dns::DnsResolver;
use nervix_tls::OutwardTlsPolicy;
use reqwest::{
    Body, Client, StatusCode,
    header::{CONTENT_TYPE, HeaderName, HeaderValue},
};
use rustls::RootCertStore;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use thiserror::Error;
use tokio::io::AsyncReadExt as _;
use url::Url;
use zeroize::Zeroizing;

use super::{VaultAddress, VaultNamespace, VaultPath};
use crate::{
    document::SyntaxCategory,
    names::Name,
    provider::Unavailability,
    provisioning::{
        authority::GeneratedSecret,
        wrapped::{MAX_WRAPPED_SECRET_BYTES, WrappedSecret},
    },
    secrets::{SECRET_LEN, decode, unreadable, without_line_ending},
};

/// The largest Transit answer read, in bytes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the storage keys chapter bounds a Transit answer at 64 KiB: one ciphertext of \
                  at most 8 KiB and a 44-character plaintext inside Vault's response envelope"
    )
)]
pub const MAX_ANSWER_BYTES: u32 = 64 * 1024;
const _: () = assert!(MAX_ANSWER_BYTES >= 4 * 8 * 1024);
const _: () = assert!(MAX_WRAPPED_SECRET_BYTES == 8 * 1024);

/// The largest token file read, in bytes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the storage keys chapter bounds a Vault token file at 16 KiB, far above the few \
                  hundred bytes of a batch token, Vault's longest"
    )
)]
pub const MAX_TOKEN_FILE_BYTES: usize = 16 * 1024;

/// The bits of the data key `datakey/plaintext` generates.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "the metadata secret is 32 bytes, 256 bits")
)]
const DATA_KEY_BITS: u32 = 256;
const _: () = assert!(SECRET_LEN * 8 == 256);

/// The room the one request body that holds a secret takes: `{"plaintext":"…"}` around the
/// 44-character base64 of 32 bytes. The body never grows past it, so no copy of the secret is left
/// behind by a reallocation.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the encrypt request is 16 bytes of JSON around 44 base64 characters"
    )
)]
const SECRET_BODY_BYTES: usize = 64;

/// The room a `decrypt` request takes: `{"ciphertext":"…"}` around the longest wrapped secret.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a decrypt request is 17 bytes of JSON around one wrapped secret, which the \
                  wrapped document bounds at 8 KiB"
    )
)]
const DECRYPT_BODY_BYTES: usize = MAX_WRAPPED_SECRET_BYTES + SECRET_BODY_BYTES;

/// The base64 text of a 32-byte secret, in characters.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "standard base64 writes 32 bytes as 44 characters")
)]
const SECRET_TEXT_LEN: usize = 44;

/// The header that carries the token.
const TOKEN_HEADER: HeaderName = HeaderName::from_static("x-vault-token");

/// The header that carries the namespace.
const NAMESPACE_HEADER: HeaderName = HeaderName::from_static("x-vault-namespace");

/// One Transit operation, by the path segments that follow the mount.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Operation {
    /// `datakey/plaintext`: a fresh key and its wrapped form.
    DataKey,
    /// `encrypt`: the wrapped form of a given secret.
    Encrypt,
    /// `decrypt`: the secret a wrapped form holds.
    Decrypt,
}

impl Operation {
    fn segments(self) -> &'static [&'static str] {
        match self {
            Self::DataKey => &["datakey", "plaintext"],
            Self::Encrypt => &["encrypt"],
            Self::Decrypt => &["decrypt"],
        }
    }
}

/// Why a Transit exchange did not give the answer its operation needs.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum TransitError {
    #[error("the Vault token file cannot be used: {class}")]
    Token { class: Unavailability },
    #[error("Vault could not be reached")]
    Unreachable,
    #[error("Vault cannot serve the request now ({status})")]
    Unavailable { status: StatusCode },
    #[error("Vault refused the token or the operation it asked for (403 Forbidden)")]
    Denied,
    #[error("Vault has no such operation at the mount (404 Not Found)")]
    NotFound,
    #[error("Vault refused the request ({status})")]
    Refused { status: StatusCode },
    #[error("Vault answered with an unexpected status ({status})")]
    Unexpected { status: StatusCode },
    #[error("Vault's answer is not the Transit answer the operation expects")]
    Malformed,
    #[error("Vault's answer exceeds the {MAX_ANSWER_BYTES}-byte bound")]
    TooLarge,
    #[error("the plaintext Vault answered is not the base64 of a 32-byte secret")]
    Plaintext,
}

/// What Vault said when it refused a request: the `errors` of its answer, as it wrote them. A
/// refusal keeps them beneath its class, so the report an operator reads ends with Vault's own
/// words, such as `encryption key not found`.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
#[error("Vault answered {messages:?}")]
pub struct VaultAnswered {
    messages: Vec<String>,
}

/// Why the client could not be built.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub(super) enum ClientError {
    #[error("the TLS configuration could not be built")]
    Tls,
    #[error("the HTTP client could not be built")]
    Http,
}

/// Base64 text of a secret, cleared when it is dropped.
struct SecretText(Zeroizing<String>);

impl<'de> Deserialize<'de> for SecretText {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        String::deserialize(deserializer).map(|text| Self(Zeroizing::new(text)))
    }
}

impl fmt::Debug for SecretText {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("SecretText(…)")
    }
}

/// A JSON request body held in a buffer that is cleared when the last of its uses drops it.
struct ClearedBody(Zeroizing<Vec<u8>>);

impl AsRef<[u8]> for ClearedBody {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

#[derive(Serialize)]
struct DataKeyRequest {
    bits: u32,
}

#[derive(Serialize)]
struct EncryptRequest<'secret> {
    plaintext: &'secret str,
}

#[derive(Serialize)]
struct DecryptRequest<'wrapped> {
    ciphertext: &'wrapped str,
}

/// Vault's answer to a request it served; every member beside `data` is left unread.
#[derive(Deserialize)]
struct Answer<Data> {
    data: Data,
}

#[derive(Deserialize)]
struct DataKeyData {
    plaintext: SecretText,
    ciphertext: String,
}

#[derive(Deserialize)]
struct EncryptData {
    ciphertext: String,
}

#[derive(Deserialize)]
struct DecryptData {
    plaintext: SecretText,
}

/// Vault's answer to a request it refused.
#[derive(Deserialize)]
struct Refusal {
    errors: Vec<String>,
}

/// The JSON body of `request` in a buffer of `capacity` bytes it never outgrows when the request
/// holds a secret.
fn body<T: Serialize>(request: &T, capacity: usize) -> Body {
    let mut encoded = Zeroizing::new(Vec::with_capacity(capacity));
    serde_json::to_writer(&mut *encoded, request)
        .assured("a request of strings and numbers always encodes as JSON");
    Body::from(Bytes::from_owner(ClearedBody(encoded)))
}

/// The refusal a status other than `200 OK` means, above Vault's own words when its answer carries
/// them.
fn refusal(status: StatusCode, answer: &[u8]) -> Report<TransitError> {
    let error = match status {
        StatusCode::FORBIDDEN => TransitError::Denied,
        StatusCode::NOT_FOUND => TransitError::NotFound,
        StatusCode::BAD_REQUEST => TransitError::Refused { status },
        StatusCode::TOO_MANY_REQUESTS => TransitError::Unavailable { status },
        _ if status.is_server_error() => TransitError::Unavailable { status },
        _ => TransitError::Unexpected { status },
    };
    match serde_json::from_slice::<Refusal>(answer) {
        Ok(refusal) if !refusal.errors.is_empty() => Report::new(VaultAnswered {
            messages: refusal.errors,
        })
        .change_context(error),
        Ok(_) | Err(_) => Report::new(error),
    }
}

/// The `data` of Vault's answer to a request it served, or the refusal its status means. A refused
/// answer is described by where its JSON went wrong, never by its text.
fn data<Data: DeserializeOwned>(status: StatusCode, answer: &[u8]) -> Result<Data, TransitError> {
    if status != StatusCode::OK {
        return Err(refusal(status, answer));
    }
    match serde_json::from_slice::<Answer<Data>>(answer) {
        Ok(answer) => Ok(answer.data),
        Err(error) => Err(
            Report::new(TransitError::Malformed).attach_printable(format!(
                "the answer is not valid JSON of its shape ({}) at line {}, column {}",
                SyntaxCategory::of(&error).as_ref(),
                error.line(),
                error.column()
            )),
        ),
    }
}

/// The secret a plaintext's base64 text holds.
fn plaintext(text: &SecretText) -> Result<SecretBytes<SECRET_LEN>, TransitError> {
    decode(text.0.as_bytes()).map_err(|report| report.change_context(TransitError::Plaintext))
}

/// The wrapped secret a ciphertext is: its whole text, kept as Vault wrote it.
fn ciphertext(text: String) -> Result<WrappedSecret, TransitError> {
    WrappedSecret::new(text.into_bytes())
        .map_err(|report| report.change_context(TransitError::Malformed))
}

/// The fresh secret and its wrapped form in Vault's answer to `datakey/plaintext`.
pub(super) fn data_key_answer(
    status: StatusCode,
    answer: &[u8],
) -> Result<GeneratedSecret, TransitError> {
    let data: DataKeyData = data(status, answer)?;
    let secret = plaintext(&data.plaintext)?;
    let wrapped = ciphertext(data.ciphertext)?;
    Ok(GeneratedSecret { secret, wrapped })
}

/// The wrapped secret in Vault's answer to `encrypt`.
pub(super) fn encrypt_answer(
    status: StatusCode,
    answer: &[u8],
) -> Result<WrappedSecret, TransitError> {
    let data: EncryptData = data(status, answer)?;
    ciphertext(data.ciphertext)
}

/// The secret in Vault's answer to `decrypt`.
pub(super) fn decrypt_answer(
    status: StatusCode,
    answer: &[u8],
) -> Result<SecretBytes<SECRET_LEN>, TransitError> {
    let data: DecryptData = data(status, answer)?;
    plaintext(&data.plaintext)
}

/// Why the token file could not be read, by the class of its I/O failure.
fn unusable_token(error: std::io::Error) -> Report<TransitError> {
    let report = unreadable(error);
    let class = *report.current_context();
    report.change_context(TransitError::Token { class })
}

/// The token the token file holds, without one trailing line ending, as a header value marked
/// sensitive. The file is read into one buffer of its bound, which is cleared when dropped.
pub(super) async fn read_token(path: &std::path::Path) -> Result<HeaderValue, TransitError> {
    let refused = |class| TransitError::Token { class };
    let mut file = tokio::fs::File::open(path).await.map_err(unusable_token)?;
    let capacity = MAX_TOKEN_FILE_BYTES
        .checked_add(1)
        .assured("a 16 KiB bound has a successor");
    let mut text = Zeroizing::new(vec![0_u8; capacity]);
    let mut filled = 0_usize;
    while let Some(remaining) = text.get_mut(filled..) {
        if remaining.is_empty() {
            break;
        }
        match file.read(remaining).await {
            Ok(0) => break,
            Ok(read) => {
                filled = filled
                    .checked_add(read)
                    .assured("a read fills at most the remaining slice of the buffer");
            }
            Err(error) => return Err(unusable_token(error)),
        }
    }
    if filled > MAX_TOKEN_FILE_BYTES {
        return Err(
            Report::new(refused(Unavailability::InvalidMaterial)).attach_printable(format!(
                "the file holds more than {MAX_TOKEN_FILE_BYTES} bytes"
            )),
        );
    }
    let token = without_line_ending(&text[..filled]);
    if token.is_empty() {
        return Err(Report::new(refused(Unavailability::InvalidMaterial))
            .attach_printable("the file holds no token"));
    }
    if !token.iter().all(u8::is_ascii_graphic) {
        return Err(Report::new(refused(Unavailability::InvalidMaterial))
            .attach_printable("the file holds a character other than visible ASCII"));
    }
    let shared = Bytes::from_owner(ClearedBody(Zeroizing::new(token.to_vec())));
    let mut value = HeaderValue::from_maybe_shared(shared)
        .verified("the loop above admitted only visible ASCII, which a header value carries");
    value.set_sensitive(true);
    Ok(value)
}

/// A Transit client of one Vault server and namespace.
pub(super) struct TransitClient {
    http: Client,
    address: Url,
    namespace: Option<HeaderValue>,
    token_file: PathBuf,
}

impl TransitClient {
    /// A client that reaches `address` through the operation's resolver, trusts only `roots` and
    /// negotiates TLS under the outward policy, sending `namespace` with every request when given.
    pub(super) fn new(
        address: &VaultAddress,
        namespace: Option<&VaultNamespace>,
        token_file: PathBuf,
        roots: RootCertStore,
        network: &(DnsResolver, OutwardTlsPolicy),
    ) -> Result<Self, ClientError> {
        let (resolver, policy) = network;
        let tls = rustls::ClientConfig::builder_with_provider(policy.provider())
            .with_safe_default_protocol_versions()
            .map_err(|error| Report::new(error).change_context(ClientError::Tls))?;
        let mut tls = tls.with_root_certificates(roots).with_no_client_auth();
        // Reqwest keeps a preconfigured client's ALPN instead of setting its own.
        tls.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        let tls = policy.client_config(tls);
        let window = MAX_ANSWER_BYTES;
        let http = Client::builder()
            .dns_resolver(resolver.clone())
            .retry(reqwest::retry::never())
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .https_only(true)
            .http2_initial_stream_window_size(window)
            .http2_initial_connection_window_size(window)
            .tls_backend_preconfigured(tls)
            .build()
            .map_err(|error| Report::new(error).change_context(ClientError::Http))?;
        let namespace = namespace.map(|namespace| {
            HeaderValue::from_str(namespace.as_str())
                .assured("a namespace is visible ASCII by construction, which a header carries")
        });
        Ok(Self {
            http,
            address: address.as_url().clone(),
            namespace,
            token_file,
        })
    }

    /// The URL of `operation` on key `key` of mount `mount`, each name one percent-encoded path
    /// segment.
    pub(super) fn url(&self, operation: Operation, mount: &VaultPath, key: &Name) -> Url {
        let mut url = self.address.clone();
        {
            let mut segments = url
                .path_segments_mut()
                .assured("a Vault address is an https URL, whose path holds segments");
            segments.clear();
            segments.push("v1");
            segments.extend(mount.segments());
            segments.extend(operation.segments());
            segments.push(key.as_str());
        }
        url
    }

    /// The request of `operation` on key `key` of mount `mount`, carrying `token` and `body`.
    pub(super) fn request(
        &self,
        operation: Operation,
        mount: &VaultPath,
        key: &Name,
        token: HeaderValue,
        body: Body,
    ) -> Result<reqwest::Request, TransitError> {
        let mut builder = self
            .http
            .post(self.url(operation, mount, key))
            .header(TOKEN_HEADER, token)
            .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
            .body(body);
        if let Some(namespace) = &self.namespace {
            builder = builder.header(NAMESPACE_HEADER, namespace.clone());
        }
        builder.build().map_err(|error| {
            Report::new(error.without_url()).change_context(TransitError::Unreachable)
        })
    }

    /// Send `operation` with `body` and read the whole answer, within its bound, into a buffer of
    /// that bound that is cleared when dropped.
    async fn exchange(
        &self,
        operation: Operation,
        mount: &VaultPath,
        key: &Name,
        body: Body,
    ) -> Result<(StatusCode, Zeroizing<Vec<u8>>), TransitError> {
        let token = read_token(&self.token_file).await?;
        let request = self.request(operation, mount, key, token, body)?;
        let unreachable = |error: reqwest::Error| {
            Report::new(error.without_url()).change_context(TransitError::Unreachable)
        };
        let mut response = self.http.execute(request).await.map_err(unreachable)?;
        let status = response.status();
        let bound = usize::try_from(MAX_ANSWER_BYTES).assured("a 64 KiB bound fits every usize");
        let mut answer = Zeroizing::new(Vec::with_capacity(bound));
        loop {
            nervix_primitives::task::consume_budget().await;
            let Some(chunk) = response.chunk().await.map_err(unreachable)? else {
                break;
            };
            let length = answer
                .len()
                .checked_add(chunk.len())
                .assured("an answer within a 64 KiB bound and one chunk fit in memory");
            if length > bound {
                return Err(Report::new(TransitError::TooLarge));
            }
            answer.extend_from_slice(&chunk);
        }
        Ok((status, answer))
    }

    /// A fresh 32-byte secret and its wrapped form, from `datakey/plaintext` on key `key`.
    pub(super) async fn data_key(
        &self,
        mount: &VaultPath,
        key: &Name,
    ) -> Result<GeneratedSecret, TransitError> {
        let request = body(
            &DataKeyRequest {
                bits: DATA_KEY_BITS,
            },
            SECRET_BODY_BYTES,
        );
        let (status, answer) = self
            .exchange(Operation::DataKey, mount, key, request)
            .await?;
        data_key_answer(status, &answer)
    }

    /// The wrapped form of `secret`, from `encrypt` on key `key`.
    pub(super) async fn encrypt(
        &self,
        mount: &VaultPath,
        key: &Name,
        secret: &SecretBytes<SECRET_LEN>,
    ) -> Result<WrappedSecret, TransitError> {
        let mut text = Zeroizing::new(String::with_capacity(SECRET_TEXT_LEN));
        base64::engine::general_purpose::STANDARD.encode_string(secret.expose(), &mut text);
        let request = body(&EncryptRequest { plaintext: &text }, SECRET_BODY_BYTES);
        let (status, answer) = self
            .exchange(Operation::Encrypt, mount, key, request)
            .await?;
        encrypt_answer(status, &answer)
    }

    /// The secret `ciphertext` wraps, from `decrypt` on key `key`.
    pub(super) async fn decrypt(
        &self,
        mount: &VaultPath,
        key: &Name,
        ciphertext: &str,
    ) -> Result<SecretBytes<SECRET_LEN>, TransitError> {
        let request = body(&DecryptRequest { ciphertext }, DECRYPT_BODY_BYTES);
        let (status, answer) = self
            .exchange(Operation::Decrypt, mount, key, request)
            .await?;
        decrypt_answer(status, &answer)
    }
}
