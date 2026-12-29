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
    API_KEY_FILE, CONNECT_TIMEOUT, ENDPOINT, ElasticsearchDeclarations, MAX_API_KEY_FILE_BYTES,
    MAX_CA_FILE_BYTES, TIMEOUT, TLS_CA,
};
use nervix_execution::{BudgetedBuffer, DataKind};
use reqwest::{Method, RequestBuilder};
use thiserror::Error;
use url::Url;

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
enum KeySyntax {
    #[error("the key file must contain UTF-8 text")]
    FileText,
    #[error("the key file must contain standard base64")]
    Encoding,
    #[error("the encoded credential must contain a UTF-8 API key ID and secret")]
    Identity,
}

/// Parse the same credential in validation and at open. Errors never attach file contents or the
/// parser's rejected input. Only the header carries the encoded value.
fn authorization(path: &Path) -> error_stack::Result<HeaderValue, OfflineClientConfigError> {
    let invalid = || OfflineClientConfigError::key(API_KEY_FILE.name);
    let metadata = fs::metadata(path).change_context_lazy(invalid)?;
    if !metadata.is_file() || metadata.len() > MAX_API_KEY_FILE_BYTES {
        return Err(Report::new(invalid()));
    }
    let file = fs::File::open(path).change_context_lazy(invalid)?;
    let bound = MAX_API_KEY_FILE_BYTES
        .checked_add(1)
        .assured("the validation sentinel fits");
    let mut bytes = Vec::new();
    file.take(bound)
        .read_to_end(&mut bytes)
        .change_context_lazy(invalid)?;
    let maximum = usize::try_from(MAX_API_KEY_FILE_BYTES).assured("the key file bound fits");
    if bytes.len() > maximum {
        return Err(Report::new(invalid()));
    }
    let text = std::str::from_utf8(&bytes)
        .map_err(|_| KeySyntax::FileText)
        .change_context_lazy(invalid)?;
    let encoded = match text.strip_suffix('\n') {
        Some(line) => line.strip_suffix('\r').unwrap_or(line),
        None => text,
    };
    let decoded = STANDARD
        .decode(encoded)
        .map_err(|_| KeySyntax::Encoding)
        .change_context_lazy(invalid)?;
    let identity = std::str::from_utf8(&decoded)
        .map_err(|_| KeySyntax::Identity)
        .change_context_lazy(invalid)?;
    let Some((id, secret)) = identity.split_once(':') else {
        return Err(Report::new(KeySyntax::Identity).change_context(invalid()));
    };
    if id.is_empty()
        || secret.is_empty()
        || !id
            .bytes()
            .chain(secret.bytes())
            .all(|byte| byte.is_ascii_graphic() && byte != b':')
    {
        return Err(Report::new(KeySyntax::Identity).change_context(invalid()));
    }
    let mut header =
        HeaderValue::from_str(&format!("ApiKey {encoded}")).change_context_lazy(invalid)?;
    header.set_sensitive(true);
    Ok(header)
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
    let key = reader
        .required(&API_KEY_FILE)
        .change_context_lazy(|| OfflineClientConfigError::key(API_KEY_FILE.name))?;
    mounted(config.mounts.as_deref(), API_KEY_FILE.name, key)?;
    authorization(Path::new(key))?;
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
        // Reading and encoding the key can overlap its decoded text and header. When present,
        // the CA file overlaps its decoded certificate data during the builder's preparation.
        let bytes = MAX_API_KEY_FILE_BYTES * 4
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
                let key = reader
                    .required(&API_KEY_FILE)
                    .change_context_lazy(invalid)?;
                mounted(config.mounts.as_deref(), API_KEY_FILE.name, key)
                    .change_context_lazy(invalid)?;
                let authorization = authorization(Path::new(key)).change_context_lazy(invalid)?;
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
                usize::try_from(MAX_API_KEY_FILE_BYTES).assured("a small test file fits") + 1
            ],
        ] {
            fs::write(&mounted_key, malformed).assured("write invalid synthetic fixture bytes");
            let error = validate_client_configuration(&for_path(&mounted_key))
                .expect_err("the mounted key is refused offline");
            let printed = format!("{error:?} {error:#}");
            assert!(!printed.contains("example-secret") && !printed.contains("unencoded-secret"));
        }
    }
}
