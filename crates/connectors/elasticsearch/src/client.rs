//! Authenticated Elasticsearch HTTP operations within the connector's configured origin.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Offline mounted credentials, the secured transport, request places, bounded
//!   response reads, and the receipt time used to interpret a server's Retry-After date.
//! - **Depends on.** Declared configuration, host HTTP and memory services, and reqwest.
//! - **Must not know.** How a document is encoded or how the host settles a lost write.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "uses the host's outward HTTP boundary")
)]
#![cfg_attr(
    nervix_lint,
    nervix::host_services(
        dns,
        executor,
        pool,
        tls_policy,
        reason = "uses the named client's admitted HTTPS transport, resolution, and trust policy"
    )
)]

use std::{fs, io::Read as _, path::Path};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use error_stack::{Report, ResultExt as _};
use http::{HeaderValue, StatusCode, header};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    BackoffHint, ClientConfigReader, ClientPlaces, ClientResourceMounts, ConfiguredDeadline,
    EmitterHost, EmitterOpenError, HttpClientConfig, OfflineClientConfigError, PooledClientLease,
    ResolvedClientConfig, TlsFile, physical_time::actual_utc_now,
};
use nervix_connector_elasticsearch_declarations::{
    API_KEY_FILE, BEARER_TOKEN_FILE, CONNECT_TIMEOUT, ENDPOINT, ElasticsearchDeclarations,
    MAX_CA_FILE_BYTES, MAX_CREDENTIAL_FILE_BYTES, PASSWORD_FILE, TIMEOUT, TLS_CA, USERNAME,
};
use nervix_execution::{BudgetedBuffer, DataKind};
use reqwest::{Method, RequestBuilder};
use thiserror::Error;
use url::Url;
use zeroize::Zeroizing;

use super::upload::UploadProgress;

const CONNECTOR: &str = "ELASTICSEARCH";

#[derive(Debug, Error)]
pub(super) enum ExchangeError {
    #[error("an Elasticsearch request failed during connection setup")]
    Connection,
    #[error("the Elasticsearch request exceeded its configured deadline")]
    Deadline,
    #[error("an Elasticsearch request or reply was interrupted")]
    Transport,
    #[error("the Elasticsearch reply exceeded its memory or size limit")]
    ResponseSize,
    #[error("Elasticsearch returned HTTP {status}")]
    Status { status: StatusCode },
}

impl ExchangeError {
    fn transport(error: &reqwest::Error) -> Self {
        if error.is_timeout() {
            Self::Deadline
        } else if error.is_connect() {
            Self::Connection
        } else {
            Self::Transport
        }
    }
}

pub(super) struct Exchange {
    pub(super) offered: usize,
    pub(super) result: error_stack::Result<Reply, ExchangeError>,
}

pub(super) struct Reply {
    pub(super) status: StatusCode,
    pub(super) interrupted: Option<Report<ExchangeError>>,
    pub(super) backoff: Option<BackoffHint>,
}

#[derive(Debug, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "classifies the syntax of a confidential credential without retaining its bytes"
    )
)]
enum CredentialSyntax {
    #[error("choose exactly one Elasticsearch credential")]
    Choice,
    #[error("the credential file must contain UTF-8 text")]
    FileText,
    #[error("the key file must contain standard base64")]
    Encoding,
    #[error("the encoded credential must contain a UTF-8 API key ID and secret")]
    Identity,
    #[error("the username must be nonempty and contain neither a colon nor a control character")]
    Username,
    #[error("the password file must contain one nonempty line without control characters")]
    Password,
    #[error("the bearer token file must contain one nonempty line of visible ASCII")]
    Token,
}

fn read_credential_file(
    mounts: Option<&ClientResourceMounts>,
    key: &'static str,
    value: &str,
) -> error_stack::Result<Zeroizing<Vec<u8>>, OfflineClientConfigError> {
    let invalid = || OfflineClientConfigError::key(key);
    mounted(mounts, key, value)?;
    let path = Path::new(value);
    let metadata = fs::metadata(path).change_context_lazy(invalid)?;
    if !metadata.is_file() || metadata.len() > MAX_CREDENTIAL_FILE_BYTES {
        return Err(Report::new(invalid()));
    }
    let file = fs::File::open(path).change_context_lazy(invalid)?;
    let bound = MAX_CREDENTIAL_FILE_BYTES
        .checked_add(1)
        .assured("the validation sentinel fits");
    let mut bytes = Zeroizing::new(Vec::with_capacity(
        usize::try_from(bound).assured("the credential and sentinel fit"),
    ));
    file.take(bound)
        .read_to_end(&mut bytes)
        .change_context_lazy(invalid)?;
    let maximum = usize::try_from(MAX_CREDENTIAL_FILE_BYTES).assured("the file bound fits");
    if bytes.len() > maximum {
        return Err(Report::new(invalid()));
    }
    Ok(bytes)
}

fn credential_line<'a>(
    bytes: &'a [u8],
    key: &'static str,
) -> error_stack::Result<&'a str, OfflineClientConfigError> {
    let text = std::str::from_utf8(bytes)
        .map_err(|_| CredentialSyntax::FileText)
        .change_context_lazy(|| OfflineClientConfigError::key(key))?;
    Ok(match text.strip_suffix('\n') {
        Some(line) => line.strip_suffix('\r').unwrap_or(line),
        None => text,
    })
}

fn api_key_authorization(
    encoded: &str,
) -> error_stack::Result<HeaderValue, OfflineClientConfigError> {
    let invalid = || OfflineClientConfigError::key(API_KEY_FILE.name);
    let decoded = Zeroizing::new(
        STANDARD
            .decode(encoded)
            .map_err(|_| CredentialSyntax::Encoding)
            .change_context_lazy(invalid)?,
    );
    let identity = std::str::from_utf8(&decoded)
        .map_err(|_| CredentialSyntax::Identity)
        .change_context_lazy(invalid)?;
    let Some((id, secret)) = identity.split_once(':') else {
        return Err(Report::new(CredentialSyntax::Identity).change_context(invalid()));
    };
    if id.is_empty()
        || secret.is_empty()
        || !id
            .bytes()
            .chain(secret.bytes())
            .all(|byte| byte.is_ascii_graphic() && byte != b':')
    {
        return Err(Report::new(CredentialSyntax::Identity).change_context(invalid()));
    }
    let value = Zeroizing::new(format!("ApiKey {encoded}"));
    let mut header = HeaderValue::from_str(&value).change_context_lazy(invalid)?;
    header.set_sensitive(true);
    Ok(header)
}

enum Credential<'a> {
    ApiKey(HeaderValue),
    Basic {
        username: &'a str,
        password: Zeroizing<String>,
    },
    Bearer(Zeroizing<String>),
}

impl Credential<'_> {
    fn into_header(
        self,
        http: &reqwest::Client,
        origin: &Url,
    ) -> error_stack::Result<HeaderValue, OfflineClientConfigError> {
        // Build the authorization header with the HTTP client's request builder for this origin.
        let (request, key) = match self {
            Self::ApiKey(value) => return Ok(value),
            Self::Basic { username, password } => (
                http.head(origin.clone())
                    .basic_auth(username, Some(password.as_str())),
                PASSWORD_FILE.name,
            ),
            Self::Bearer(token) => (
                http.head(origin.clone()).bearer_auth(token.as_str()),
                BEARER_TOKEN_FILE.name,
            ),
        };
        let mut request = request
            .build()
            .change_context_lazy(|| OfflineClientConfigError::key(key))?;
        Ok(request
            .headers_mut()
            .remove(header::AUTHORIZATION)
            .assured("a checked credential encodes one authorization header"))
    }
}

fn basic_credential<'a>(
    username: &'a str,
    bytes: &[u8],
) -> error_stack::Result<Credential<'a>, OfflineClientConfigError> {
    let maximum = usize::try_from(MAX_CREDENTIAL_FILE_BYTES).assured("the credential bound fits");
    if username.is_empty()
        || username.len() > maximum
        || username.contains(':')
        || username.chars().any(char::is_control)
    {
        return Err(Report::new(CredentialSyntax::Username)
            .change_context(OfflineClientConfigError::key(USERNAME.name)));
    }
    let password = credential_line(bytes, PASSWORD_FILE.name)?;
    if password.is_empty() || password.chars().any(char::is_control) {
        return Err(Report::new(CredentialSyntax::Password)
            .change_context(OfflineClientConfigError::key(PASSWORD_FILE.name)));
    }
    Ok(Credential::Basic {
        username,
        password: Zeroizing::new(password.to_owned()),
    })
}

fn bearer_credential(
    bytes: &[u8],
) -> error_stack::Result<Credential<'static>, OfflineClientConfigError> {
    let token = credential_line(bytes, BEARER_TOKEN_FILE.name)?;
    let invalid = || OfflineClientConfigError::key(BEARER_TOKEN_FILE.name);
    if token.is_empty() || !token.bytes().all(|byte| byte.is_ascii_graphic()) {
        return Err(Report::new(CredentialSyntax::Token).change_context(invalid()));
    }
    Ok(Credential::Bearer(Zeroizing::new(token.to_owned())))
}

/// Validate and load the selected credential through the same path before commit and at open.
fn read_credential<'a>(
    reader: ClientConfigReader<'a>,
    mounts: Option<&ClientResourceMounts>,
) -> error_stack::Result<Credential<'a>, OfflineClientConfigError> {
    let api_key = reader.optional(&API_KEY_FILE);
    let username = reader.optional(&USERNAME);
    let password = reader.optional(&PASSWORD_FILE);
    let bearer = reader.optional(&BEARER_TOKEN_FILE);

    match (api_key, username, password, bearer) {
        (Some(path), None, None, None) => {
            let bytes = read_credential_file(mounts, API_KEY_FILE.name, path)?;
            let encoded = credential_line(&bytes, API_KEY_FILE.name)?;
            Ok(Credential::ApiKey(api_key_authorization(encoded)?))
        }
        (None, Some(username), Some(path), None) => {
            let bytes = read_credential_file(mounts, PASSWORD_FILE.name, path)?;
            basic_credential(username, &bytes)
        }
        (None, None, None, Some(path)) => {
            let bytes = read_credential_file(mounts, BEARER_TOKEN_FILE.name, path)?;
            bearer_credential(&bytes)
        }
        (None, Some(_), None, None) => Err(Report::new(OfflineClientConfigError::key(
            PASSWORD_FILE.name,
        ))),
        (None, None, Some(_), None) => {
            Err(Report::new(OfflineClientConfigError::key(USERNAME.name)))
        }
        _ => Err(Report::new(CredentialSyntax::Choice)
            .change_context(OfflineClientConfigError::Configuration)),
    }
}

fn mounted(
    mounts: Option<&ClientResourceMounts>,
    key: &'static str,
    value: &str,
) -> error_stack::Result<(), OfflineClientConfigError> {
    let invalid = || OfflineClientConfigError::key(key);
    let path = Path::new(value);
    if let Some(mounts) = mounts
        && mounts.contains_file(path).change_context_lazy(invalid)?
    {
        return Ok(());
    }
    Err(Report::new(invalid()).attach_printable("the file must be inside the declared mount"))
}

fn mounted_ca(
    mounts: Option<&ClientResourceMounts>,
    value: &str,
) -> error_stack::Result<(), OfflineClientConfigError> {
    mounted(mounts, TLS_CA.name, value)?;
    let invalid = || OfflineClientConfigError::key(TLS_CA.name);
    let metadata = fs::metadata(value).change_context_lazy(invalid)?;
    if metadata.len() > MAX_CA_FILE_BYTES {
        return Err(Report::new(invalid()).attach_printable("the mounted CA bundle exceeds 1 MiB"));
    }
    Ok(())
}

/// Read the files locally before a replacement is committed. No connection is made.
pub fn validate_client_configuration(
    config: &ResolvedClientConfig,
) -> error_stack::Result<(), OfflineClientConfigError> {
    let reader = ClientConfigReader::for_connector::<ElasticsearchDeclarations>(&config.entries);
    read_credential(reader, config.mounts.as_deref())?;
    if let Some(ca) = reader.optional(&TLS_CA) {
        mounted_ca(config.mounts.as_deref(), ca)?;
        TlsFile::read(ca.into(), "TLS CA certificate")
            .and_then(|file| file.required_certificates())
            .change_context_lazy(|| OfflineClientConfigError::key(TLS_CA.name))?;
    }
    Ok(())
}

pub(super) struct Client {
    http: reqwest::Client,
    origin: Url,
    authorization: HeaderValue,
    connect_deadline: ConfiguredDeadline,
    operation_deadline: ConfiguredDeadline,
    places: PooledClientLease<ClientPlaces>,
}

impl Client {
    pub(super) async fn open(
        config: ResolvedClientConfig,
        host: &EmitterHost,
    ) -> error_stack::Result<Self, EmitterOpenError> {
        let initialize = || EmitterOpenError::Initialize {
            connector: CONNECTOR,
        };
        let dns = host.dns().change_context_lazy(initialize)?;
        let tls = host.tls_policy();
        let places = host
            .client_places()
            .assured("an Elasticsearch client requires MAX REQUESTS");
        let executor = host.executor();
        let reader =
            ClientConfigReader::for_connector::<ElasticsearchDeclarations>(&config.entries);
        // A Basic header encodes both the username and the password. The CA file can overlap
        // its decoded certificate data.
        let credential_buffers = if reader.has(&PASSWORD_FILE) { 8 } else { 4 };
        let bytes = MAX_CREDENTIAL_FILE_BYTES * credential_buffers
            + u64::from(reader.optional(&TLS_CA).is_some()) * MAX_CA_FILE_BYTES * 3;
        let reservation = executor
            .reserve(DataKind::Emitting, bytes)
            .await
            .change_context_lazy(initialize)?;
        executor
            .run_blocking(reservation, move |_charge, cancellation| {
                cancellation.check().change_context_lazy(initialize)?;
                let invalid = || EmitterOpenError::InvalidConfiguration {
                    connector: CONNECTOR,
                };
                let reader =
                    ClientConfigReader::for_connector::<ElasticsearchDeclarations>(&config.entries);
                let endpoint = reader.required(&ENDPOINT).change_context_lazy(invalid)?;
                ENDPOINT.validate(endpoint).change_context_lazy(invalid)?;
                let origin = Url::parse(endpoint).change_context_lazy(invalid)?;
                let credential = read_credential(reader, config.mounts.as_deref())
                    .change_context_lazy(invalid)?;
                if let Some(ca) = reader.optional(&TLS_CA) {
                    mounted_ca(config.mounts.as_deref(), ca).change_context_lazy(invalid)?;
                }
                CONNECT_TIMEOUT
                    .validate(
                        reader
                            .required(&CONNECT_TIMEOUT)
                            .change_context_lazy(invalid)?,
                    )
                    .change_context_lazy(invalid)?;
                let connect_deadline =
                    ConfiguredDeadline::connect(reader).change_context_lazy(invalid)?;
                TIMEOUT
                    .validate(reader.required(&TIMEOUT).change_context_lazy(invalid)?)
                    .change_context_lazy(invalid)?;
                let operation_deadline = ConfiguredDeadline::timeout(reader)
                    .change_context_lazy(invalid)?
                    .assured("the emitter requires timeout_ms");
                let http = HttpClientConfig::new(reader, CONNECTOR, &dns, &tls)
                    .with_connect_deadline(connect_deadline)
                    .build()
                    .change_context_lazy(invalid)?;
                let authorization = credential
                    .into_header(&http, &origin)
                    .change_context_lazy(invalid)?;
                Ok(Self {
                    http,
                    origin,
                    authorization,
                    connect_deadline,
                    operation_deadline,
                    places,
                })
            })
            .await
            .change_context_lazy(initialize)?
    }

    pub(super) fn request(
        &self,
        method: Method,
        segments: &[&str],
        query: &[(&str, &str)],
    ) -> RequestBuilder {
        let mut url = self.origin.clone();
        url.path_segments_mut()
            .assured("a verified HTTPS origin has path segments")
            .pop_if_empty()
            .extend(segments);
        if !query.is_empty() {
            url.query_pairs_mut().extend_pairs(query);
        }
        self.http
            .request(method, url)
            .header(header::AUTHORIZATION, self.authorization.clone())
    }

    pub(super) async fn exchange(
        &self,
        request: RequestBuilder,
        buffer: &mut BudgetedBuffer,
        upload: &UploadProgress,
    ) -> Exchange {
        // The caller has already reserved reply storage under its completion budget.
        buffer.clear();
        let _place = self.places.checkout(self.places.client().acquire()).await;
        let response = request.send().await;
        let offered = upload.finish();
        let result = match response {
            Ok(response) => Ok(self.read_body(response, buffer).await),
            Err(error) => Err(self.transport_error(error)),
        };
        Exchange { offered, result }
    }

    fn transport_error(&self, error: reqwest::Error) -> Report<ExchangeError> {
        let context = ExchangeError::transport(&error);
        let elapsed = error.is_timeout().then(|| {
            if error.is_connect() {
                self.connect_deadline.elapsed("Elasticsearch connection")
            } else {
                self.operation_deadline.elapsed("Elasticsearch request")
            }
        });
        let error = Report::new(error.without_url());
        match elapsed {
            Some(elapsed) => error.change_context(elapsed).change_context(context),
            None => error.change_context(context),
        }
    }

    async fn read_body(
        &self,
        mut response: reqwest::Response,
        buffer: &mut BudgetedBuffer,
    ) -> Reply {
        let status = response.status();
        let backoff = BackoffHint::retry_after(response.headers(), actual_utc_now());
        let interrupted = loop {
            let chunk = match response.chunk().await {
                Ok(Some(chunk)) => chunk,
                Ok(None) => break None,
                Err(error) => break Some(self.transport_error(error)),
            };
            let remaining = usize::try_from(buffer.remaining_at_limit())
                .assured("declared response bounds fit the address space");
            let accepted = remaining.min(chunk.len());
            if let Err(error) = buffer.try_extend_from_slice(&chunk[..accepted]) {
                break Some(error.change_context(ExchangeError::ResponseSize));
            }
            if accepted != chunk.len() {
                break Some(Report::new(ExchangeError::ResponseSize));
            }
            nervix_primitives::task::consume_budget().await;
        };
        Reply {
            status,
            interrupted,
            backoff,
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "checks offline credentials and origin refusal")
)]
mod tests {
    use std::collections::BTreeMap;

    use nervix_models::ClientConfigEntry;
    use nervix_primitives::sync::Arc;

    use super::*;

    #[test]
    fn origin_validation_refuses_credentials_paths_normalization_and_alternate_authorities() {
        for accepted in [
            "https://localhost",
            "https://search.example.net:9243/",
            "https://[::1]:9200",
        ] {
            assert!(ENDPOINT.validate(accepted).is_ok(), "{accepted}");
        }
        for refused in [
            "http://search.example.net",
            "https://search.example.net:0/",
            "https://key@search.example.net",
            "https://@search.example.net",
            "https://search.example.net/index",
            "https://search.example.net/index/..",
            "https://search.example.net/?other=example.net",
            "https://search.example.net/#fragment",
            "https:///search.example.net",
        ] {
            assert!(ENDPOINT.validate(refused).is_err(), "{refused}");
        }
    }

    #[test]
    fn a_key_must_be_confined_to_its_mount_and_remains_absent_from_errors() {
        let outside = tempfile::tempdir().assured("the fixture has an unmounted directory");
        let host_file = outside.path().join("api_key");
        fs::write(&host_file, STANDARD.encode("example-id:example-secret"))
            .assured("write a synthetic key");
        let root = tempfile::tempdir().assured("the fixture has a mounted directory");
        let root_path = root.path().to_owned();
        let mounted_key = root.path().join("api_key");
        fs::write(&mounted_key, STANDARD.encode("example-id:example-secret"))
            .assured("write a synthetic key");
        let aliases = BTreeMap::from([("identity".to_owned(), root_path)]);
        let mounts = Arc::new(ClientResourceMounts::new(root, aliases));
        let for_path = |path: &Path| ResolvedClientConfig {
            mounts: Some(mounts.clone()),
            entries: vec![ClientConfigEntry {
                key: API_KEY_FILE.name.to_owned(),
                value: path.to_string_lossy().into_owned(),
            }],
        };
        validate_client_configuration(&for_path(&mounted_key))
            .assured("the mounted key validates without a service");
        assert!(validate_client_configuration(&for_path(&host_file)).is_err());
        #[cfg(unix)]
        {
            let escape = mounted_key.with_file_name("redirect-key");
            std::os::unix::fs::symlink(&host_file, &escape)
                .assured("the synthetic mount links to an outside file");
            assert!(validate_client_configuration(&for_path(&escape)).is_err());
        }
        for malformed in [
            b"unencoded-secret".to_vec(),
            STANDARD.encode(":example-secret").into_bytes(),
            STANDARD.encode("example-id:").into_bytes(),
            vec![
                b'x';
                usize::try_from(MAX_CREDENTIAL_FILE_BYTES).assured("a small test file fits") + 1
            ],
        ] {
            fs::write(&mounted_key, malformed).assured("write invalid synthetic fixture bytes");
            let error = validate_client_configuration(&for_path(&mounted_key))
                .expect_err("the mounted key is refused offline");
            let printed = format!("{error:?} {error:#}");
            assert!(!printed.contains("example-secret") && !printed.contains("unencoded-secret"));
        }
    }

    #[test]
    fn only_complete_credential_choices_can_read_the_configured_mount() {
        let outside = tempfile::tempdir().assured("the fixture has an unmounted directory");
        let root = tempfile::tempdir().assured("the fixture has a mounted directory");
        let root_path = root.path().to_owned();
        let inside = root.path().join("credential");
        let outside = outside.path().join("credential");
        for path in [&inside, &outside] {
            fs::write(path, STANDARD.encode("synthetic-id:synthetic-secret"))
                .assured("write a synthetic credential");
        }
        let mounts =
            ClientResourceMounts::new(root, BTreeMap::from([("identity".into(), root_path)]));
        let keys = [&API_KEY_FILE, &USERNAME, &PASSWORD_FILE, &BEARER_TOKEN_FILE];
        for selected in 0_u8..16 {
            for path in [&inside, &outside] {
                let entries: Vec<_> = keys
                    .iter()
                    .enumerate()
                    .filter(|(index, _)| selected & (1 << index) != 0)
                    .map(|(_, key)| ClientConfigEntry {
                        key: key.name.to_owned(),
                        value: if key.name == USERNAME.name {
                            "fixture-user".to_owned()
                        } else {
                            path.to_string_lossy().into_owned()
                        },
                    })
                    .collect();
                let reader =
                    ClientConfigReader::for_connector::<ElasticsearchDeclarations>(&entries);
                let result = read_credential(reader, Some(&mounts));
                assert_eq!(
                    result.is_ok(),
                    matches!(selected, 0b0001 | 0b0110 | 0b1000) && path == &inside,
                    "wrong disposition for selection {selected:04b}"
                );
            }
        }
    }

    #[test]
    fn basic_refuses_empty_delimited_or_overlong_usernames() {
        let oversized = "a".repeat(4097);
        for username in ["", "two:names", "a\nb", "a\u{0085}b", &oversized] {
            let error = basic_credential(username, b"synthetic-secret")
                .err()
                .assured("the invalid username cannot create an authorization header");
            assert!(matches!(
                error.current_context(),
                OfflineClientConfigError::InvalidKey { key } if key == USERNAME.name
            ));
        }
    }

    #[test]
    fn bolero_credential_headers_preserve_the_complete_identity() {
        bolero::check!()
            .with_iterations(128)
            .with_max_len(128)
            .for_each(|bytes: &[u8]| {
                let http = reqwest::Client::builder()
                    .no_proxy()
                    .build()
                    .assured("build the test request client");
                let origin =
                    Url::parse("https://search.example.net").assured("the test origin is HTTPS");
                let ending = match bytes.first().copied().unwrap_or(0) % 3 {
                    0 => "",
                    1 => "\n",
                    _ => "\r\n",
                };
                let suffix: String = bytes
                    .iter()
                    .map(|byte| char::from(b'a' + byte % 26))
                    .collect();
                let username = format!("élève {suffix}");
                let password = format!(" espace:秘密 {suffix} ");
                let bearer = format!("synthetic-{suffix}.42_~+/=");
                let api_key = STANDARD.encode(format!("synthetic-id:{suffix}-secret"));

                let header = basic_credential(&username, format!("{password}{ending}").as_bytes())
                    .assured("the complete UTF-8 identity is valid")
                    .into_header(&http, &origin)
                    .assured("encode the Basic credential into a request header");
                assert!(header.is_sensitive());
                let encoded = header
                    .as_bytes()
                    .strip_prefix(b"Basic ")
                    .assured("Basic scheme");
                assert_eq!(
                    STANDARD
                        .decode(encoded)
                        .assured("Basic credentials are base64"),
                    format!("{username}:{password}").as_bytes()
                );

                let header = bearer_credential(format!("{bearer}{ending}").as_bytes())
                    .assured("the complete visible token is valid")
                    .into_header(&http, &origin)
                    .assured("encode the bearer token into a request header");
                assert!(header.is_sensitive());
                assert_eq!(header.as_bytes(), format!("Bearer {bearer}").as_bytes());

                let file = format!("{api_key}{ending}");
                let encoded = credential_line(file.as_bytes(), API_KEY_FILE.name)
                    .assured("the file contains one line");
                let header =
                    api_key_authorization(encoded).assured("the complete API key is valid");
                assert!(header.is_sensitive());
                assert_eq!(header.as_bytes(), format!("ApiKey {api_key}").as_bytes());
            });
    }

    #[test]
    fn bolero_malformed_credential_files_never_become_headers() {
        bolero::check!()
            .with_iterations(128)
            .with_max_len(128)
            .for_each(|bytes: &[u8]| {
                let mut file = b"synthetic-secret".to_vec();
                let malformed = [b'\r', b'\n', b'\t', 0, 0x7f, 0xff];
                let kind = bytes.first().copied().unwrap_or(0);
                file.push(malformed[usize::from(kind) % malformed.len()]);
                file.extend(bytes.iter().map(|byte| b'a' + byte % 26));
                file.extend_from_slice(b"tail\r\n");
                for refusal in [
                    basic_credential("fixture-user", &file),
                    bearer_credential(&file),
                    basic_credential("fixture-user", b"\r\n"),
                    bearer_credential(b"\r\n"),
                    bearer_credential(b"Bearer synthetic-secret"),
                ] {
                    let error = refusal
                        .err()
                        .assured("a malformed credential never becomes a header");
                    assert!(!format!("{error:?} {error:#}").contains("synthetic-secret"));
                }
            });
    }
}
