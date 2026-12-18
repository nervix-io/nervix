//! The offline Azure Key Vault wrapping authority.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Vault, tenant and key identity checks, version discovery and the bounded wrapping
//!   requests to an existing Azure Key Vault key.
//! - **Depends on.** The Azure Identity SDK, the shared outbound TLS policy, the maintained HTTP
//!   client, and the wrapping and fixed-width secret contracts.
//! - **Must not know.** Saved state, CLI arguments, the cluster or licenses.

use std::{env, path::PathBuf, time::Duration};

use azure_core::{
    cloud::CloudConfiguration,
    credentials::TokenCredential,
    error::ErrorKind,
    http::{ClientMethodOptions, ClientOptions, RetryOptions, Transport},
};
use azure_identity::{
    ClientAssertion, ClientAssertionCredential, ClientAssertionCredentialOptions,
    ManagedIdentityCredential, ManagedIdentityCredentialOptions, UserAssignedId,
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use bytes::Bytes;
use error_stack::{Report, Result, ResultExt as _};
use nervix_crypto::secret::SecretBytes;
use nervix_primitives::sync::StdArc;
use reqwest::{Client, RequestBuilder, Response, StatusCode, Url, header};
use rustls::{ClientConfig, RootCertStore};
use rustls_pki_types::{CertificateDer, pem::PemObject as _};
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use zeroize::Zeroizing;

use super::{
    Outward,
    authority::{AuthorityError, WrappingAuthority},
    wrapped::{Association, AuthorityRecord, WrappedSecret},
};
use crate::{
    names::Name,
    provider::Unavailability,
    secrets::{DocumentRead, SECRET_LEN, read_document_file},
};

const API_VERSION: &str = "7.4";
const AUDIENCE: &str = "https://vault.azure.net";
const SCOPE: &str = "https://vault.azure.net/.default";
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "one ten-second budget bounds each offline HTTP exchange"
    )
)]
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the vault reply bound admits RSA-4096 material and its JSON envelope"
    )
)]
const MAX_RESPONSE_BYTES: usize = 16 * 1024;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the offline vault trust input is a bounded PEM CA file"
    )
)]
const MAX_CA_BYTES: u64 = 64 * 1024;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the only workload credential read is one bounded projected JWT"
    )
)]
const MAX_ASSERTION_BYTES: u64 = 16 * 1024;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the wrapped document bounds the canonical vault, key and version identifier"
    )
)]
pub(super) const MAX_KEY_ID_BYTES: usize = 512;

type VaultResult<T> = Result<T, Unavailability>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, strum::IntoStaticStr, strum::EnumString)]
pub enum AzureAlgorithm {
    #[strum(serialize = "RSA-OAEP-256")]
    RsaOaep256,
}

/// The exact versioned identifier returned by Azure, kept as data even when read from a document.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct AzureKeyId {
    text: String,
    endpoint: Url,
    name: String,
    version: String,
}

impl AzureKeyId {
    pub fn parse(text: &str) -> Option<Self> {
        if text.len() > MAX_KEY_ID_BYTES {
            return None;
        }
        let mut endpoint = Url::parse(text).ok()?;
        if endpoint.as_str() != text || !clean_https(&endpoint) {
            return None;
        }
        let mut segments = endpoint.path().strip_prefix("/keys/")?.split('/');
        let (name, version) = (segments.next()?, segments.next()?);
        if segments.next().is_some() || !key_segment(name, 127) || !key_segment(version, 64) {
            return None;
        }
        let name = name.to_owned();
        let version = version.to_owned();
        endpoint.set_path("/");
        Some(Self {
            text: text.to_owned(),
            endpoint,
            name,
            version,
        })
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.text
    }

    fn belongs_to(&self, endpoint: &Url, name: &str) -> bool {
        &self.endpoint == endpoint && self.name.eq_ignore_ascii_case(name)
    }
}

pub(super) fn vault_endpoint(text: &str) -> Option<Url> {
    // The key identifier has room for the entire configured endpoint, name and version.
    if text.len() > 300 || text.contains(['\\', '@', '%']) {
        return None;
    }
    let endpoint = Url::parse(text).ok()?;
    (clean_https(&endpoint) && endpoint.path() == "/").then_some(endpoint)
}

fn clean_https(url: &Url) -> bool {
    url.scheme() == "https"
        && url.has_host()
        && url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && url.fragment().is_none()
}

pub(super) fn key_segment(text: &str, limit: usize) -> bool {
    !text.is_empty()
        && text.len() <= limit
        && text
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum AzureIdentity {
    ManagedIdentity {
        client_id: Option<Uuid>,
    },
    WorkloadIdentity {
        client_id: Uuid,
        token_file: Option<PathBuf>,
    },
}

/// Connection parameters adopted only from the operator's provider configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AzureVault {
    pub(super) endpoint: Url,
    pub(super) tenant: Uuid,
    pub(super) ca_file: Option<PathBuf>,
    pub(super) identity: AzureIdentity,
}

impl AzureVault {
    pub(super) async fn active(
        &self,
        provider: Name,
        key: Name,
        remote_name: &str,
        outward: &Outward,
    ) -> VaultResult<AzureAuthority> {
        let connection = self.connect(remote_name, outward).await?;
        self.discover(connection, provider, key, remote_name).await
    }

    async fn discover(
        &self,
        connection: VaultConnection,
        provider: Name,
        key: Name,
        remote_name: &str,
    ) -> VaultResult<AzureAuthority> {
        let response = connection
            .send(connection.client.get(connection.key_url("", "")))
            .await?;
        let reply = read_json(checked(response)?).await?;
        let material: KeyBundle<'_> = serde_json::from_slice(&reply)
            .map_err(|source| Report::new(Unavailability::InvalidMaterial).attach(source))?;
        let Some(kid) = AzureKeyId::parse(material.key.kid) else {
            return Err(Report::new(Unavailability::InvalidMaterial));
        };
        if !kid.belongs_to(&self.endpoint, remote_name)
            || !matches!(material.key.kty, "RSA" | "RSA-HSM")
        {
            return Err(Report::new(Unavailability::InvalidMaterial));
        }
        Ok(AzureAuthority {
            connection,
            provider,
            key,
            tenant: self.tenant,
            kid,
        })
    }

    pub(super) fn owns(&self, tenant: Uuid, kid: &AzureKeyId, remote_name: &str) -> bool {
        self.tenant == tenant && kid.belongs_to(&self.endpoint, remote_name)
    }

    pub(super) async fn historical(
        &self,
        provider: Name,
        key: Name,
        kid: AzureKeyId,
        remote_name: &str,
        outward: &Outward,
    ) -> VaultResult<AzureAuthority> {
        Ok(AzureAuthority {
            connection: self.connect(remote_name, outward).await?,
            provider,
            key,
            tenant: self.tenant,
            kid,
        })
    }

    async fn connect(&self, key: &str, outward: &Outward) -> VaultResult<VaultConnection> {
        let client = https_client(public_roots(), false, outward).await?;
        let credential = self.credentials(Transport::new(StdArc::new(client)))?;
        VaultConnection::new(self, key, credential, outward).await
    }

    fn credentials(&self, transport: Transport) -> VaultResult<StdArc<dyn TokenCredential>> {
        let client_options = ClientOptions {
            transport: Some(transport),
            retry: RetryOptions::none(),
            cloud: Some(StdArc::new(CloudConfiguration::AzurePublic)),
            ..ClientOptions::default()
        };
        let credential: StdArc<dyn TokenCredential> = match &self.identity {
            AzureIdentity::ManagedIdentity { client_id } => {
                ManagedIdentityCredential::new(Some(ManagedIdentityCredentialOptions {
                    client_options,
                    user_assigned_id: client_id.map(|id| UserAssignedId::ClientId(id.to_string())),
                }))
                .map_err(|source| Report::new(Unavailability::AccessDenied).attach(source))?
            }
            AzureIdentity::WorkloadIdentity {
                client_id,
                token_file,
            } => {
                let path = match token_file {
                    Some(path) => path.clone(),
                    None => {
                        let Some(path) = env::var_os("AZURE_FEDERATED_TOKEN_FILE") else {
                            return Err(Report::new(Unavailability::NotConfigured));
                        };
                        PathBuf::from(path)
                    }
                };
                ClientAssertionCredential::new(
                    self.tenant.to_string(),
                    client_id.to_string(),
                    ProjectedAssertion { path },
                    Some(ClientAssertionCredentialOptions { client_options }),
                )
                .map_err(|source| Report::new(Unavailability::AccessDenied).attach(source))?
            }
        };
        Ok(credential)
    }
}

/// Reload the projected assertion whenever the SDK exchanges it for an access token. Kubernetes
/// can atomically replace the file between exchanges.
#[derive(Debug)]
struct ProjectedAssertion {
    path: PathBuf,
}

#[async_trait::async_trait]
impl ClientAssertion for ProjectedAssertion {
    #[cfg_attr(
        nervix_lint,
        nervix::error_boundary(
            library,
            reason = "Azure Identity's assertion callback returns an Azure SDK error"
        )
    )]
    async fn secret(&self, _: Option<ClientMethodOptions<'_>>) -> azure_core::Result<String> {
        let refusal = || {
            azure_core::Error::with_message(
                ErrorKind::Credential,
                "the projected Entra assertion could not be read",
            )
        };
        let read = read_document_file(&self.path, MAX_ASSERTION_BYTES)
            .await
            .map_err(|source| azure_core::Error::new(ErrorKind::Credential, source.into_error()))?;
        let DocumentRead::Read(bytes) = read else {
            return Err(refusal());
        };
        let text = std::str::from_utf8(&bytes)
            .map_err(|source| azure_core::Error::new(ErrorKind::Credential, source))?;
        let text = text.trim();
        if text.is_empty() {
            return Err(refusal());
        }
        Ok(text.to_owned())
    }
}

async fn https_client(
    roots: RootCertStore,
    https_only: bool,
    outward: &Outward,
) -> VaultResult<Client> {
    let (resolver, policy) = outward.network().await?;
    let config = ClientConfig::builder_with_provider(policy.provider())
        .with_safe_default_protocol_versions()
        .change_context(Unavailability::InvalidMaterial)?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Client::builder()
        .tls_backend_preconfigured(policy.client_config(config))
        .dns_resolver(StdArc::new(resolver.clone()))
        .https_only(https_only)
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(REQUEST_TIMEOUT)
        .build()
        .map_err(|source| {
            Report::new(source.without_url()).change_context(Unavailability::InvalidMaterial)
        })
}

fn public_roots() -> RootCertStore {
    RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    }
}

async fn vault_roots(vault: &AzureVault) -> VaultResult<RootCertStore> {
    let Some(path) = &vault.ca_file else {
        return Ok(public_roots());
    };
    let file = read_document_file(path, MAX_CA_BYTES).await?;
    let DocumentRead::Read(bytes) = file else {
        return Err(Report::new(Unavailability::InvalidMaterial));
    };
    let mut roots = RootCertStore::empty();
    for der in CertificateDer::pem_slice_iter(&bytes) {
        let certificate =
            der.map_err(|source| Report::new(Unavailability::InvalidMaterial).attach(source))?;
        roots
            .add(certificate)
            .change_context(Unavailability::InvalidMaterial)?;
    }
    if roots.is_empty() {
        return Err(Report::new(Unavailability::InvalidMaterial));
    }
    Ok(roots)
}

struct VaultConnection {
    client: Client,
    credentials: StdArc<dyn TokenCredential>,
    endpoint: Url,
    key: String,
}

impl VaultConnection {
    async fn new(
        vault: &AzureVault,
        key: &str,
        credentials: StdArc<dyn TokenCredential>,
        outward: &Outward,
    ) -> VaultResult<Self> {
        let connection = Self {
            client: https_client(vault_roots(vault).await?, true, outward).await?,
            credentials,
            endpoint: vault.endpoint.clone(),
            key: key.to_owned(),
        };
        let response = connection
            .client
            .get(connection.key_url("", ""))
            .send()
            .await
            .map_err(transport_failure)?;
        // Check the vault's tenant over its trusted TLS connection before sending either an
        // access token or any key material. An unauthenticated GET requires no read grant.
        if response.status() != StatusCode::UNAUTHORIZED {
            checked(response)?;
            return Err(Report::new(Unavailability::AccessDenied));
        }
        if !response
            .headers()
            .get_all(header::WWW_AUTHENTICATE)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .any(|value| vault_challenge(value, vault.tenant))
        {
            return Err(Report::new(Unavailability::AccessDenied));
        }
        Ok(connection)
    }

    fn key_url(&self, version: &str, operation: &str) -> Url {
        let mut url = self.endpoint.clone();
        let mut path = format!("/keys/{}", self.key);
        if !version.is_empty() {
            path.push('/');
            path.push_str(version);
        }
        if !operation.is_empty() {
            path.push('/');
            path.push_str(operation);
        }
        url.set_path(&path);
        url.query_pairs_mut()
            .append_pair("api-version", API_VERSION);
        url
    }

    async fn send(&self, request: RequestBuilder) -> VaultResult<Response> {
        // The SDK's credential failures may include response values. Keep them as opaque causes.
        let token = self
            .credentials
            .get_token(&[SCOPE], None)
            .await
            .map_err(|source| Report::new(Unavailability::AccessDenied).attach(source))?;
        request
            .bearer_auth(token.token.secret())
            .send()
            .await
            .map_err(transport_failure)
    }

    async fn crypt(
        &self,
        kid: &AzureKeyId,
        operation: &str,
        bytes: &[u8],
    ) -> Result<Zeroizing<Vec<u8>>, AuthorityError> {
        let value = Zeroizing::new(URL_SAFE_NO_PAD.encode(bytes));
        let payload = KeyOperation {
            alg: AzureAlgorithm::RsaOaep256.into(),
            value: value.as_str(),
        };
        // The base64url text needs no escaping. Reserve for it and the fixed JSON fields so
        // serializing a secret cannot leave a copy in an earlier allocation.
        let envelope_bytes = br#"{"alg":"RSA-OAEP-256","value":""}"#.len();
        let mut encoded = Zeroizing::new(Vec::with_capacity(value.len() + envelope_bytes));
        if let Err(source) = serde_json::to_writer(&mut *encoded, &payload) {
            return Err(Report::new(AuthorityError::Unavailable {
                class: Unavailability::InvalidMaterial,
            })
            .attach(source));
        }
        drop(value);
        let response = self
            .send(
                self.client
                    .post(self.key_url(&kid.version, operation))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Bytes::from_owner(encoded)),
            )
            .await
            .map_err(wrapping_failure)?;
        if operation == "unwrapkey" && response.status() == StatusCode::BAD_REQUEST {
            return Err(Report::new(AuthorityError::DidNotOpen));
        }
        let response = checked(response).map_err(wrapping_failure)?;
        let reply = read_json(response).await.map_err(wrapping_failure)?;
        decode_operation(&reply, kid).map_err(wrapping_failure)
    }
}

fn transport_failure(source: reqwest::Error) -> Report<Unavailability> {
    Report::new(source.without_url()).change_context(Unavailability::SourceUnreachable)
}

fn checked(response: Response) -> VaultResult<Response> {
    let status = response.status();
    let class = match status {
        StatusCode::OK => return Ok(response),
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => Unavailability::AccessDenied,
        StatusCode::NOT_FOUND | StatusCode::GONE => Unavailability::NotConfigured,
        status if status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS => {
            Unavailability::SourceUnreachable
        }
        _ => Unavailability::InvalidMaterial,
    };
    Err(Report::new(class).attach(status))
}

fn vault_challenge(value: &str, tenant: Uuid) -> bool {
    let Some((scheme, parameters)) = value.split_once(' ') else {
        return false;
    };
    if !scheme.eq_ignore_ascii_case("Bearer") {
        return false;
    }
    let mut authorization = None;
    let mut resource = None;
    let mut scope = None;
    for pair in parameters.split(',') {
        let Some((name, value)) = pair.trim().split_once('=') else {
            return false;
        };
        let Some(value) = value
            .trim()
            .strip_prefix('"')
            .and_then(|text| text.strip_suffix('"'))
        else {
            return false;
        };
        match name.trim() {
            "authorization" if authorization.replace(value).is_none() => {}
            "resource" if resource.replace(value).is_none() => {}
            "scope" if scope.replace(value).is_none() => {}
            _ => return false,
        }
    }
    let Some(authority) = authorization.and_then(|text| Url::parse(text).ok()) else {
        return false;
    };
    clean_https(&authority)
        && authority.port().is_none()
        && matches!(
            authority.host_str(),
            Some("login.microsoftonline.com" | "login.windows.net")
        )
        && authority
            .path()
            .strip_prefix('/')
            .and_then(|path| Uuid::parse_str(path).ok())
            == Some(tenant)
        && (resource.is_some() || scope.is_some())
        && resource.is_none_or(|value| matches!(value, AUDIENCE | "https://vault.azure.net/"))
        && scope.is_none_or(|value| value == SCOPE)
}

async fn read_json(mut response: Response) -> VaultResult<Zeroizing<Vec<u8>>> {
    let mut bytes = Zeroizing::new(Vec::with_capacity(MAX_RESPONSE_BYTES));
    while let Some(chunk) = response.chunk().await.map_err(transport_failure)? {
        if bytes
            .len()
            .checked_add(chunk.len())
            .is_none_or(|length| length > MAX_RESPONSE_BYTES)
        {
            return Err(Report::new(Unavailability::InvalidMaterial));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

#[derive(Deserialize)]
struct KeyBundle<'a> {
    #[serde(borrow)]
    key: KeyMaterial<'a>,
}

#[derive(Deserialize)]
struct KeyMaterial<'a> {
    kid: &'a str,
    kty: &'a str,
}

#[derive(Serialize)]
struct KeyOperation<'a> {
    alg: &'static str,
    value: &'a str,
}

#[derive(Deserialize)]
struct KeyOperationResult<'a> {
    kid: &'a str,
    value: &'a str,
    alg: Option<&'a str>,
}

fn decode_operation(json: &[u8], kid: &AzureKeyId) -> VaultResult<Zeroizing<Vec<u8>>> {
    // Decoder errors are opaque so a refused response cannot quote any key material.
    let output: KeyOperationResult<'_> = serde_json::from_slice(json)
        .map_err(|source| Report::new(Unavailability::InvalidMaterial).attach(source))?;
    let algorithm = <&'static str>::from(AzureAlgorithm::RsaOaep256);
    if output.kid != kid.as_str() || output.alg.is_some_and(|alg| alg != algorithm) {
        return Err(Report::new(Unavailability::InvalidMaterial));
    }
    let mut decoded = Zeroizing::new(Vec::with_capacity(output.value.len()));
    URL_SAFE_NO_PAD
        .decode_vec(output.value, &mut decoded)
        .map_err(|source| Report::new(Unavailability::InvalidMaterial).attach(source))?;
    Ok(decoded)
}

/// One configured authority resolved to the exact version for this operation.
pub struct AzureAuthority {
    connection: VaultConnection,
    provider: Name,
    key: Name,
    tenant: Uuid,
    kid: AzureKeyId,
}

fn wrapping_failure(report: Report<Unavailability>) -> Report<AuthorityError> {
    let class = *report.current_context();
    report.change_context(AuthorityError::Unavailable { class })
}

impl WrappingAuthority for AzureAuthority {
    fn record(&self) -> AuthorityRecord {
        AuthorityRecord::AzureKeyVault {
            provider: self.provider.clone(),
            key: self.key.clone(),
            tenant: self.tenant,
            kid: self.kid.clone(),
            algorithm: AzureAlgorithm::RsaOaep256,
        }
    }

    async fn wrap(
        &self,
        secret: &SecretBytes<SECRET_LEN>,
        _association: &Association,
    ) -> Result<WrappedSecret, AuthorityError> {
        let wrapped = self
            .connection
            .crypt(&self.kid, "wrapkey", secret.expose())
            .await?;
        if !matches!(wrapped.len(), 256 | 384 | 512) {
            return Err(wrapping_failure(Report::new(
                Unavailability::InvalidMaterial,
            )));
        }
        WrappedSecret::new(wrapped.to_vec()).change_context(AuthorityError::Unavailable {
            class: Unavailability::InvalidMaterial,
        })
    }

    async fn unwrap(
        &self,
        wrapped: &WrappedSecret,
        _association: &Association,
    ) -> Result<SecretBytes<SECRET_LEN>, AuthorityError> {
        let bytes = wrapped.as_bytes();
        if !matches!(bytes.len(), 256 | 384 | 512) {
            return Err(Report::new(AuthorityError::MalformedWrappedSecret {
                length: bytes.len(),
            }));
        }
        let secret = self.connection.crypt(&self.kid, "unwrapkey", bytes).await?;
        let decoded = <&[u8; SECRET_LEN]>::try_from(secret.as_slice()).change_context(
            AuthorityError::Unavailable {
                class: Unavailability::InvalidMaterial,
            },
        )?;
        Ok(SecretBytes::copy_from(decoded))
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
mod tests;
