//! Outside the layer order: the Elasticsearch test dependency.
//!
//! - **Owns.** Local service startup, verified HTTPS origin, synthetic credentials, readiness
//!   checks, and the lifetime of scoped test indices, data streams, templates and credentials.
//! - **Depends on.** Testcontainers, the shared fixture lifecycle, AWS-LC randomness and the
//!   public Elasticsearch HTTP APIs.
//! - **Must not know.** Nervix connector plans, graph construction or runtime behavior.

pub mod peer;

use std::{
    fmt, fs,
    future::Future,
    io,
    net::{Ipv4Addr, SocketAddr},
    path::PathBuf,
    time::Duration,
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use meticulous::ResultExt as _;
use nervix_primitives::{
    sync::{Arc, CancellationToken, DropGuard, Mutex, StdArc},
    task::{JoinHandle, TaskTracker, consume_budget, spawn},
    time::{sleep, timeout},
};
use nervix_recovery::Discarded as _;
use reqwest::{Client, Method, RequestBuilder, StatusCode, Url};
use serde::Deserialize;
use serde_json::{Value, json};
use tempfile::NamedTempFile;
use testcontainers::{
    ContainerRequest, CopyTargetOptions, GenericImage, ImageExt, bollard::models::HostConfig,
    core::IntoContainerPort,
};

use crate::{
    ContainerMode, ContainerReadiness, DependencyEnvironment, RunningContainer, STARTUP_TIMEOUT,
    mapped_port, workspace_root,
};

pub const ADDR: &str = "elasticsearch_addr";

const HOST_DNS: &str = "localhost";
const HOST_IP: &str = "127.0.0.1";
const HTTP_PORT: u16 = 9200;
const MEMORY_LIMIT_BYTES: i64 = 1024 * 1024 * 1024;
const SERVER_ROLE: &str = "elasticsearch";
const NETWORK_ROLE: &str = "elasticsearch-network";
const CONTAINER_ROLES: [&str; 2] = [SERVER_ROLE, NETWORK_ROLE];
const IMAGE_PINS: &str = include_str!("../../../docker/elasticsearch/images.json");
const CONFIGURATION_FILES: &[&[u8]] = &[include_bytes!("elasticsearch.rs"), IMAGE_PINS.as_bytes()];
const PROBE_INTERVAL: Duration = Duration::from_millis(500);
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
const ADMIN_USER: &str = "elastic";

pub(crate) fn configuration_files(role: &str) -> &'static [&'static [u8]] {
    if CONTAINER_ROLES.contains(&role) {
        return CONFIGURATION_FILES;
    }
    &[]
}

#[derive(Deserialize)]
struct ImagePins {
    server: ImagePin,
}

#[derive(Deserialize)]
struct ImagePin {
    repository: String,
    tag: String,
    digest: String,
}

impl ImagePin {
    fn request(&self) -> ContainerRequest<GenericImage> {
        GenericImage::new(&self.repository, &self.tag).with_digest(&self.digest)
    }
}

/// An opaque secret value whose formatting never exposes the underlying credential.
#[derive(Clone, PartialEq, Eq)]
pub struct SecretValue(String);

impl SecretValue {
    fn new(value: String) -> Self {
        Self(value)
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }

    pub fn write_to(&self, mut destination: impl io::Write) -> io::Result<()> {
        destination.write_all(self.as_str().as_bytes())
    }
}

impl fmt::Debug for SecretValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

/// A scoped Elasticsearch API key created for a test role. Its encoded secret is never logged.
#[derive(Clone)]
pub struct ApiKey {
    id: String,
    encoded: SecretValue,
}

impl ApiKey {
    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn to_auth(&self) -> Auth {
        Auth::ApiKey(self.encoded.clone())
    }

    /// Writes the encoded key to a destination owned by the test, such as a mounted file.
    pub fn write_encoded(&self, mut destination: impl io::Write) -> io::Result<()> {
        destination.write_all(self.encoded.as_str().as_bytes())
    }

    pub(crate) fn encoded(&self) -> &SecretValue {
        &self.encoded
    }
}

impl fmt::Debug for ApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ApiKey")
            .field("id", &self.id)
            .field("encoded", &self.encoded)
            .finish()
    }
}

/// A native user limited to the targets and operations of one test role.
#[derive(Debug)]
pub struct ScopedUser {
    username: String,
    password: SecretValue,
}

impl ScopedUser {
    pub fn username(&self) -> &str {
        &self.username
    }

    pub fn password(&self) -> &SecretValue {
        &self.password
    }

    pub fn to_auth(&self) -> Auth {
        Auth::Basic {
            username: self.username.clone(),
            password: self.password.clone(),
        }
    }

    fn fresh_password() -> SecretValue {
        SecretValue::new(format!(
            " value:{} for local tests ",
            uuid::Uuid::now_v7().simple()
        ))
    }
}

/// Credentials accepted by an independent Elasticsearch HTTP client.
#[derive(Clone, Debug)]
pub enum Auth {
    Basic {
        username: String,
        password: SecretValue,
    },
    ApiKey(SecretValue),
    Bearer(SecretValue),
    None,
}

impl Auth {
    fn apply(&self, builder: RequestBuilder) -> RequestBuilder {
        match self {
            Self::Basic { username, password } => {
                builder.basic_auth(username, Some(password.as_str()))
            }
            Self::ApiKey(encoded) => {
                builder.header("authorization", format!("ApiKey {}", encoded.as_str()))
            }
            Self::Bearer(token) => builder.bearer_auth(token.as_str()),
            Self::None => builder,
        }
    }
}

impl DependencyEnvironment {
    pub async fn start_elasticsearch(&mut self) -> io::Result<()> {
        if self.elasticsearch.is_some() {
            return Ok(());
        }
        self.start_elasticsearch_with_budget(STARTUP_TIMEOUT).await
    }

    /// Starts the Elasticsearch fixture under an explicit budget, removing any newly started
    /// ephemeral container if readiness does not complete in time.
    pub async fn start_elasticsearch_with_budget(&mut self, budget: Duration) -> io::Result<()> {
        if self.elasticsearch.is_some() {
            return Ok(());
        }
        let pins: ImagePins = serde_json::from_str(IMAGE_PINS).map_err(io::Error::other)?;
        let tls = self.ensure_tls()?.clone();
        let admin_password =
            load_or_generate_admin_password(self.mode, &self.configuration_hash(SERVER_ROLE))?;
        let network = format!("{}-isolated", self.network_name(NETWORK_ROLE));
        let container = timeout(
            budget,
            self.start_container_with_readiness(
                SERVER_ROLE,
                ContainerReadiness::MappedTcp(HTTP_PORT.tcp()),
                "Elasticsearch",
                || {
                    pins.server
                        .request()
                        .with_network((network.as_str(), [SERVER_ROLE]))
                        .with_mapped_port(0, HTTP_PORT.tcp())
                        .with_host_config_modifier(configure_elasticsearch_host)
                        .with_env_var("discovery.type", "single-node")
                        .with_env_var("xpack.license.self_generated.type", "basic")
                        .with_env_var("xpack.security.enabled", "true")
                        .with_env_var("xpack.security.autoconfiguration.enabled", "false")
                        .with_env_var("xpack.security.http.ssl.enabled", "true")
                        .with_env_var(
                            "xpack.security.http.ssl.certificate",
                            "/usr/share/elasticsearch/config/certs/node.pem",
                        )
                        .with_env_var(
                            "xpack.security.http.ssl.key",
                            "/usr/share/elasticsearch/config/certs/node-key.pem",
                        )
                        .with_env_var(
                            "xpack.security.http.ssl.certificate_authorities",
                            "/usr/share/elasticsearch/config/certs/ca.pem",
                        )
                        .with_env_var("xpack.security.transport.ssl.enabled", "false")
                        .with_env_var("xpack.ml.enabled", "false")
                        .with_env_var("ingest.geoip.downloader.enabled", "false")
                        .with_env_var("ELASTIC_PASSWORD", admin_password.as_str())
                        .with_env_var("ES_JAVA_OPTS", "-Xms512m -Xmx512m")
                        .with_copy_to(
                            CopyTargetOptions::new("/usr/share/elasticsearch/config/certs/ca.pem")
                                .with_mode(0o644),
                            tls.ca_pem.clone(),
                        )
                        .with_copy_to(
                            CopyTargetOptions::new(
                                "/usr/share/elasticsearch/config/certs/node.pem",
                            )
                            .with_mode(0o644),
                            tls.node_pem.clone(),
                        )
                        .with_copy_to(
                            CopyTargetOptions::new(
                                "/usr/share/elasticsearch/config/certs/node-key.pem",
                            )
                            .with_mode(0o640),
                            tls.node_key_pem.clone(),
                        )
                        .with_startup_timeout(budget)
                },
            ),
        )
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                "Elasticsearch container startup budget expired before port mapping",
            )
        })??;

        let running = RunningContainer::Generic(container);
        let setup = async {
            let http_port = match &running {
                RunningContainer::Generic(container) => {
                    mapped_port(container, HTTP_PORT, "Elasticsearch HTTPS endpoint").await?
                }
                _ => {
                    return Err(io::Error::other(
                        "unexpected container variant for Elasticsearch",
                    ));
                }
            };
            let fixture = Fixture::new(http_port, tls.ca_pem.clone(), admin_password)?;
            fixture.wait_until_ready(budget).await?;
            Ok::<_, io::Error>(fixture)
        }
        .await;

        let fixture = match setup {
            Ok(fixture) => fixture,
            Err(error) => {
                if !self.mode.is_reusable() {
                    running.stop_and_remove().await.discarded(
                        "the startup failure is returned after cleaning up the ephemeral container",
                    );
                }
                return Err(error);
            }
        };

        self.endpoints
            .insert(ADDR, fixture.origin.as_str().to_owned());
        self.containers.push(running);
        self.elasticsearch = Some(fixture);
        Ok(())
    }

    pub fn elasticsearch(&self) -> io::Result<&Fixture> {
        self.elasticsearch.as_ref().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotConnected,
                "start the Elasticsearch fixture first",
            )
        })
    }
}

fn configure_elasticsearch_host(config: &mut HostConfig) {
    config.memory = Some(MEMORY_LIMIT_BYTES);
    if let Some(bindings) = &mut config.port_bindings {
        for group in bindings.values_mut().flatten() {
            for binding in group {
                binding.host_ip = Some(HOST_IP.to_owned());
            }
        }
    }
}

fn generate_synthetic_secret() -> SecretValue {
    let bytes = nervix_crypto::random::bytes::<24>();
    SecretValue::new(URL_SAFE_NO_PAD.encode(bytes))
}

fn load_or_generate_admin_password(
    mode: ContainerMode,
    config_hash: &str,
) -> io::Result<SecretValue> {
    if !mode.is_reusable() {
        return Ok(generate_synthetic_secret());
    }
    let directory = reusable_password_dir(config_hash);
    fs::create_dir_all(&directory)?;
    let path = directory.join("admin-password");
    if path.exists() {
        let content = fs::read_to_string(&path)?;
        let trimmed = content.trim();
        if !trimmed.is_empty() {
            return Ok(SecretValue::new(trimmed.to_owned()));
        }
    }
    let secret = generate_synthetic_secret();
    let mut temp = NamedTempFile::new_in(&directory)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        fs::set_permissions(temp.path(), fs::Permissions::from_mode(0o600))?;
    }
    io::Write::write_all(&mut temp, secret.as_str().as_bytes())?;
    match temp.persist_noclobber(&path) {
        Ok(_) => Ok(secret),
        Err(_) if path.exists() => {
            let content = fs::read_to_string(&path)?;
            Ok(SecretValue::new(content.trim().to_owned()))
        }
        Err(persist_error) => Err(persist_error.error),
    }
}

fn reusable_password_dir(config_hash: &str) -> PathBuf {
    workspace_root()
        .join(".nervix-deps")
        .join("testcontainers")
        .join("elasticsearch")
        .join(config_hash)
}

/// The local Elasticsearch fixture published by the dependency environment. Every scope provisions
/// its own isolated resources and removes them on normal exit, error, or cancellation.
#[derive(Clone, Debug)]
pub struct Fixture {
    origin: Url,
    port: u16,
    authority: Vec<u8>,
    admin: RestClient,
    cleanups: TaskTracker,
    cleanup_error: Arc<Mutex<Option<StdArc<io::Error>>>>,
}

impl Fixture {
    fn new(port: u16, authority: Vec<u8>, admin_password: SecretValue) -> io::Result<Self> {
        let origin = Url::parse(&format!("https://{HOST_DNS}:{port}")).map_err(io::Error::other)?;
        let admin = RestClient::new(
            origin.clone(),
            port,
            &authority,
            Auth::Basic {
                username: ADMIN_USER.to_owned(),
                password: admin_password,
            },
        )?;
        Ok(Self {
            origin,
            port,
            authority,
            admin,
            cleanups: TaskTracker::new(),
            cleanup_error: Arc::new(Mutex::new(None)),
        })
    }

    pub fn origin(&self) -> &Url {
        &self.origin
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    pub fn authority(&self) -> &[u8] {
        &self.authority
    }

    /// Creates an independent client authenticating with a scoped API key.
    pub fn client_with_api_key(&self, key: &ApiKey) -> io::Result<RestClient> {
        RestClient::new(
            self.origin.clone(),
            self.port,
            &self.authority,
            Auth::ApiKey(key.encoded().clone()),
        )
    }

    /// Creates an independent client authenticating with explicit credentials against an arbitrary
    /// local HTTPS origin (for example, the fixture's controlled fault proxy).
    pub fn client_for_origin(
        origin: Url,
        loopback_port: u16,
        authority: &[u8],
        auth: Auth,
    ) -> io::Result<RestClient> {
        RestClient::new(origin, loopback_port, authority, auth)
    }

    /// Creates an independent unauthenticated client against the fixture's verified origin.
    pub fn anonymous_client(&self) -> io::Result<RestClient> {
        RestClient::new(self.origin.clone(), self.port, &self.authority, Auth::None)
    }

    /// Creates an independent fixture-administrator client for observations that require admin
    /// privileges (for example, inspecting backing indices of a data stream).
    pub fn admin_client(&self) -> io::Result<RestClient> {
        Ok(self.admin.clone())
    }

    async fn wait_until_ready(&self, budget: Duration) -> io::Result<()> {
        let last_status = Arc::new(Mutex::new(String::from("no probe completed yet")));
        let probe_status = last_status.clone();
        let result = timeout(budget, async move {
            loop {
                consume_budget().await;
                match self.probe_once().await {
                    Ok(()) => return Ok(()),
                    Err(error) => {
                        *probe_status.lock().await = error.to_string();
                        sleep(PROBE_INTERVAL).await;
                    }
                }
            }
        })
        .await;
        match result {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(error),
            Err(_) => {
                let detail = last_status.lock().await.clone();
                Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("Elasticsearch readiness budget expired: {detail}"),
                ))
            }
        }
    }

    async fn probe_once(&self) -> io::Result<()> {
        let root = probe_json(&self.admin, &[], "authenticated root").await?;
        let health = probe_json(&self.admin, &["_cluster", "health"], "cluster health").await?;
        let license = probe_json(&self.admin, &["_license"], "license").await?;
        verify_readiness(&root, &health, &license)
    }

    /// Opens an isolated scope that can live across scenario steps. Dropping it starts cleanup,
    /// and closing it waits for cleanup and returns its result.
    pub fn open_scope(&self) -> OpenScope {
        let prefix = format!("scope_{}", uuid::Uuid::now_v7().simple());
        let resources = Arc::new(Mutex::new(ScopeResources::default()));
        let scope = Scope {
            prefix,
            admin: self.admin.clone(),
            resources: resources.clone(),
        };
        let cleanup_admin = self.admin.clone();
        let cleanup_resources = resources;
        let released = CancellationToken::new();
        let release = released.clone().drop_guard();
        let cleanup_error = self.cleanup_error.clone();
        let cleanup = spawn(self.cleanups.track_future(async move {
            released.cancelled().await;
            let removed = cleanup_scope(&cleanup_admin, &cleanup_resources)
                .await
                .map_err(StdArc::new);
            if let Err(error) = &removed {
                let mut first_error = cleanup_error.lock().await;
                if first_error.is_none() {
                    *first_error = Some(error.clone());
                }
            }
            removed
        }));
        OpenScope {
            scope,
            release,
            cleanup,
        }
    }

    /// Runs a test closure inside an isolated resource scope. Every index, data stream, template
    /// and API key provisioned through the [`Scope`] is removed when the scope finishes, fails, or
    /// is cancelled.
    pub async fn with_scope<T, Run, Work>(&self, run: Run) -> io::Result<T>
    where
        Run: FnOnce(Scope) -> Work,
        Work: Future<Output = io::Result<T>>,
    {
        let opened = self.open_scope();
        let result = run(opened.scope().clone()).await;
        let removed = opened.close().await;
        match (result, removed) {
            (Ok(value), Ok(())) => Ok(value),
            (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
            (Err(operation), Err(cleanup_err)) => Err(io::Error::other(format!(
                "Elasticsearch scope failed ({operation}) and its resources could not be removed \
                 ({cleanup_err})"
            ))),
        }
    }

    pub(crate) async fn finish(self) -> io::Result<()> {
        self.cleanups.close();
        self.cleanups.wait().await;
        match self.cleanup_error.lock().await.take() {
            Some(error) => Err(io::Error::other(error)),
            None => Ok(()),
        }
    }
}

/// The lifetime of one isolated Elasticsearch test scope.
#[derive(Debug)]
pub struct OpenScope {
    scope: Scope,
    release: DropGuard,
    cleanup: JoinHandle<Result<(), StdArc<io::Error>>>,
}

impl OpenScope {
    pub fn scope(&self) -> &Scope {
        &self.scope
    }

    pub async fn close(self) -> io::Result<()> {
        drop(self.release);
        self.cleanup
            .await
            .assured("the fixture lifecycle task owns scope cleanup until it completes")
            .map_err(io::Error::other)
    }
}

#[derive(Default)]
struct ScopeResources {
    api_key_ids: Vec<String>,
    access_tokens: Vec<SecretValue>,
    users: Vec<String>,
    roles: Vec<String>,
    data_streams: Vec<String>,
    index_templates: Vec<String>,
    indices: Vec<String>,
}

/// Fixture-owned setup and teardown handle for one scenario attempt.
#[derive(Clone)]
pub struct Scope {
    prefix: String,
    admin: RestClient,
    resources: Arc<Mutex<ScopeResources>>,
}

impl fmt::Debug for Scope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Scope")
            .field("prefix", &self.prefix)
            .finish()
    }
}

impl Scope {
    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    pub fn index_name(&self, suffix: &str) -> String {
        format!("{}-{suffix}", self.prefix)
    }

    pub fn data_stream_name(&self, suffix: &str) -> String {
        format!("{}-ds-{suffix}", self.prefix)
    }

    pub fn template_name(&self, suffix: &str) -> String {
        format!("{}-tmpl-{suffix}", self.prefix)
    }

    /// Provisions an ordinary index with one primary, zero replicas, strict mapping, and stored
    /// `_source`. Additional index settings (such as `"refresh_interval": "-1"`) may be supplied
    /// in `extra_settings`.
    pub async fn create_index(
        &self,
        name: &str,
        extra_settings: Value,
        properties: Value,
    ) -> io::Result<()> {
        self.resources.lock().await.indices.push(name.to_owned());
        let mut settings = serde_json::Map::new();
        settings.insert("number_of_shards".to_owned(), json!(1));
        settings.insert("number_of_replicas".to_owned(), json!(0));
        if let Value::Object(extra) = extra_settings {
            for (key, value) in extra {
                settings.insert(key, value);
            }
        }
        let body = json!({
            "settings": Value::Object(settings),
            "mappings": {
                "dynamic": "strict",
                "_source": { "enabled": true },
                "properties": properties,
            }
        });
        let response = self
            .admin
            .request(Method::PUT, &[name])
            .json(&body)
            .send()
            .await
            .map_err(sanitize_transport_error)?;
        ensure_success(response, "create Elasticsearch index").await?;
        Ok(())
    }

    /// Refreshes an index explicitly during test setup or observation.
    pub async fn refresh(&self, target: &str) -> io::Result<()> {
        let response = self
            .admin
            .request(Method::POST, &[target, "_refresh"])
            .send()
            .await
            .map_err(sanitize_transport_error)?;
        ensure_success(response, "refresh Elasticsearch target").await?;
        Ok(())
    }

    /// Provisions an index template with a `date_nanos` `@timestamp`, strict mapping, stored
    /// `_source`, one primary and zero replicas, then creates the matching standard data stream.
    pub async fn create_data_stream(
        &self,
        stream_name: &str,
        template_name: &str,
        extra_properties: Value,
    ) -> io::Result<()> {
        {
            let mut resources = self.resources.lock().await;
            resources.index_templates.push(template_name.to_owned());
            resources.data_streams.push(stream_name.to_owned());
        }
        let mut properties = serde_json::Map::new();
        properties.insert("@timestamp".to_owned(), json!({ "type": "date_nanos" }));
        if let Value::Object(extra) = extra_properties {
            for (key, value) in extra {
                properties.insert(key, value);
            }
        }
        let template_body = json!({
            "index_patterns": [stream_name],
            "data_stream": {},
            "priority": 500,
            "template": {
                "settings": {
                    "number_of_shards": 1,
                    "number_of_replicas": 0,
                },
                "mappings": {
                    "dynamic": "strict",
                    "_source": { "enabled": true },
                    "properties": Value::Object(properties),
                }
            }
        });
        let template_reply = self
            .admin
            .request(Method::PUT, &["_index_template", template_name])
            .json(&template_body)
            .send()
            .await
            .map_err(sanitize_transport_error)?;
        ensure_success(template_reply, "create Elasticsearch data stream template").await?;

        let stream_reply = self
            .admin
            .request(Method::PUT, &["_data_stream", stream_name])
            .send()
            .await
            .map_err(sanitize_transport_error)?;
        ensure_success(stream_reply, "create Elasticsearch data stream").await?;
        Ok(())
    }

    /// Triggers an explicit data stream rollover through the fixture administrator.
    pub async fn rollover_data_stream(&self, stream_name: &str) -> io::Result<Value> {
        let response = self
            .admin
            .request(Method::POST, &[stream_name, "_rollover"])
            .send()
            .await
            .map_err(sanitize_transport_error)?;
        ensure_json_success(response, "roll over Elasticsearch data stream").await
    }

    /// Reads data stream metadata (including its backing indices) through the fixture administrator.
    pub async fn describe_data_stream(&self, stream_name: &str) -> io::Result<Value> {
        let response = self
            .admin
            .request(Method::GET, &["_data_stream", stream_name])
            .send()
            .await
            .map_err(sanitize_transport_error)?;
        ensure_json_success(response, "describe Elasticsearch data stream").await
    }

    /// Changes the number of replicas through the fixture administrator.
    pub async fn set_index_replicas(&self, index: &str, replicas: u32) -> io::Result<()> {
        let response = self
            .admin
            .request(Method::PUT, &[index, "_settings"])
            .json(&json!({"index.number_of_replicas": replicas}))
            .send()
            .await
            .map_err(sanitize_transport_error)?;
        ensure_success(response, "set the Elasticsearch number of replicas").await?;
        Ok(())
    }

    /// Creates a scoped writer API key limited strictly to `create_doc` and `view_index_metadata`
    /// on the named targets.
    pub async fn create_writer_api_key(&self, targets: &[&str]) -> io::Result<ApiKey> {
        self.create_scoped_api_key("writer", targets, &["create_doc", "view_index_metadata"])
            .await
    }

    /// Creates a scoped reader API key limited strictly to `read` and `view_index_metadata` on the
    /// named targets.
    pub async fn create_reader_api_key(&self, targets: &[&str]) -> io::Result<ApiKey> {
        self.create_scoped_api_key("reader", targets, &["read", "view_index_metadata"])
            .await
    }

    /// Provision a native user with the same index grants as a fixture writer API key.
    pub async fn create_writer_user(&self, targets: &[&str]) -> io::Result<ScopedUser> {
        self.create_scoped_user("writer", targets, &["create_doc", "view_index_metadata"])
            .await
    }

    /// Provision a native user that can read its targets and their metadata.
    pub async fn create_reader_user(&self, targets: &[&str]) -> io::Result<ScopedUser> {
        self.create_scoped_user("reader", targets, &["read", "view_index_metadata"])
            .await
    }

    async fn create_scoped_user(
        &self,
        use_name: &str,
        targets: &[&str],
        privileges: &[&str],
    ) -> io::Result<ScopedUser> {
        let username = format!(
            "{}-{use_name}-{}",
            self.prefix,
            uuid::Uuid::now_v7().simple()
        );
        let password = ScopedUser::fresh_password();
        {
            let mut resources = self.resources.lock().await;
            resources.roles.push(username.clone());
            resources.users.push(username.clone());
        }
        let role = self
            .admin
            .request(Method::PUT, &["_security", "role", &username])
            .json(&json!({"indices": [{"names": targets, "privileges": privileges}]}))
            .send()
            .await
            .map_err(sanitize_transport_error)?;
        ensure_success(role, "create scoped Elasticsearch role").await?;
        let user = self
            .admin
            .request(Method::PUT, &["_security", "user", &username])
            .json(&json!({"password": password.as_str(), "roles": [&username]}))
            .send()
            .await
            .map_err(sanitize_transport_error)?;
        ensure_success(user, "create scoped Elasticsearch user").await?;
        Ok(ScopedUser { username, password })
    }

    /// Replace the password on the same test user.
    pub async fn rotate_password(&self, user: &mut ScopedUser) -> io::Result<()> {
        let replacement = ScopedUser::fresh_password();
        let response = self
            .admin
            .request(
                Method::POST,
                &["_security", "user", user.username(), "_password"],
            )
            .json(&json!({"password": replacement.as_str()}))
            .send()
            .await
            .map_err(sanitize_transport_error)?;
        ensure_success(response, "change scoped Elasticsearch password").await?;
        user.password = replacement;
        Ok(())
    }

    /// Issue an access token as the fixture operator for a restricted native user.
    pub async fn issue_bearer_token(&self, user: &ScopedUser) -> io::Result<SecretValue> {
        let response = self
            .admin
            .request(Method::POST, &["_security", "oauth2", "token"])
            .json(&json!({
                "grant_type": "password",
                "username": user.username(),
                "password": user.password().as_str(),
            }))
            .send()
            .await
            .map_err(sanitize_transport_error)?;
        let payload = ensure_json_success(response, "issue scoped Elasticsearch token").await?;
        let token = match payload["access_token"].as_str() {
            Some(token) if !token.is_empty() => SecretValue::new(token.to_owned()),
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "missing access token",
                ));
            }
        };
        self.resources
            .lock()
            .await
            .access_tokens
            .push(token.clone());
        Ok(token)
    }

    pub async fn invalidate_bearer_token(&self, token: &SecretValue) -> io::Result<()> {
        invalidate_token(&self.admin, token).await
    }

    async fn create_scoped_api_key(
        &self,
        role_label: &str,
        targets: &[&str],
        privileges: &[&str],
    ) -> io::Result<ApiKey> {
        let key_name = format!(
            "{}-{role_label}-{}",
            self.prefix,
            uuid::Uuid::now_v7().simple()
        );
        let body = json!({
            "name": key_name,
            "role_descriptors": {
                role_label: {
                    "cluster": [],
                    "indices": [{
                        "names": targets,
                        "privileges": privileges,
                    }]
                }
            }
        });
        let response = self
            .admin
            .request(Method::POST, &["_security", "api_key"])
            .json(&body)
            .send()
            .await
            .map_err(sanitize_transport_error)?;
        let payload = ensure_json_success(response, "create scoped Elasticsearch API key").await?;
        let id = payload["id"]
            .as_str()
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "API key response missing id")
            })?
            .to_owned();
        let encoded = payload["encoded"]
            .as_str()
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "API key response missing encoded secret",
                )
            })?
            .to_owned();
        self.resources.lock().await.api_key_ids.push(id.clone());
        Ok(ApiKey {
            id,
            encoded: SecretValue::new(encoded),
        })
    }
}

async fn cleanup_scope(
    admin: &RestClient,
    resources: &Arc<Mutex<ScopeResources>>,
) -> io::Result<()> {
    let snapshot = {
        let mut guard = resources.lock().await;
        std::mem::take(&mut *guard)
    };
    let mut errors = Vec::new();
    for token in snapshot.access_tokens {
        if let Err(error) = invalidate_token(admin, &token).await {
            errors.push(error.to_string());
        }
    }
    for user in snapshot.users {
        if let Err(error) = delete_if_present(admin, &["_security", "user", &user]).await {
            errors.push(format!("delete scoped Elasticsearch user {user}: {error}"));
        }
    }
    for role in snapshot.roles {
        if let Err(error) = delete_if_present(admin, &["_security", "role", &role]).await {
            errors.push(format!("delete scoped Elasticsearch role {role}: {error}"));
        }
    }
    if !snapshot.api_key_ids.is_empty() {
        let response = admin
            .request(Method::DELETE, &["_security", "api_key"])
            .json(&json!({ "ids": snapshot.api_key_ids }))
            .send()
            .await;
        match response {
            Ok(reply) if reply.status().is_success() || reply.status() == StatusCode::NOT_FOUND => {
            }
            Ok(reply) => errors.push(format!("revoke API keys: HTTP {}", reply.status())),
            Err(error) => errors.push(format!(
                "revoke API keys: {}",
                sanitize_transport_error(error)
            )),
        }
    }
    for stream in snapshot.data_streams.into_iter().rev() {
        if let Err(error) = delete_if_present(admin, &["_data_stream", &stream]).await {
            errors.push(format!("delete data stream {stream}: {error}"));
        }
    }
    for template in snapshot.index_templates.into_iter().rev() {
        if let Err(error) = delete_if_present(admin, &["_index_template", &template]).await {
            errors.push(format!("delete index template {template}: {error}"));
        }
    }
    for index in snapshot.indices.into_iter().rev() {
        if let Err(error) = delete_if_present(admin, &[&index]).await {
            errors.push(format!("delete index {index}: {error}"));
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(io::Error::other(errors.join("; ")))
    }
}

async fn invalidate_token(admin: &RestClient, token: &SecretValue) -> io::Result<()> {
    let response = admin
        .request(Method::DELETE, &["_security", "oauth2", "token"])
        .json(&json!({"token": token.as_str()}))
        .send()
        .await
        .map_err(sanitize_transport_error)?;
    let payload = ensure_json_success(response, "invalidate scoped Elasticsearch token").await?;
    if payload["error_count"].as_u64() == Some(0) {
        Ok(())
    } else {
        Err(io::Error::other(
            "Elasticsearch did not confirm token invalidation",
        ))
    }
}

async fn delete_if_present(admin: &RestClient, path: &[&str]) -> io::Result<()> {
    let response = admin
        .request(Method::DELETE, path)
        .send()
        .await
        .map_err(sanitize_transport_error)?;
    if response.status() == StatusCode::NOT_FOUND || response.status().is_success() {
        return Ok(());
    }
    Err(io::Error::other(format!("HTTP {}", response.status())))
}

/// An independent HTTP client speaking verified HTTPS to an Elasticsearch origin or fault proxy.
#[derive(Clone)]
pub struct RestClient {
    origin: Url,
    client: Client,
    auth: Auth,
}

impl fmt::Debug for RestClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RestClient")
            .field("origin", &self.origin.as_str())
            .field("auth", &self.auth)
            .finish()
    }
}

impl RestClient {
    fn new(origin: Url, loopback_port: u16, authority: &[u8], auth: Auth) -> io::Result<Self> {
        let certificate = reqwest::Certificate::from_pem(authority).map_err(io::Error::other)?;
        let mut builder = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .tls_certs_only([certificate])
            .timeout(REQUEST_TIMEOUT);
        if let Some(host) = origin.host_str()
            && host.parse::<std::net::IpAddr>().is_err()
        {
            builder = builder.resolve(host, SocketAddr::from((Ipv4Addr::LOCALHOST, loopback_port)));
        }
        let client = builder.build().map_err(io::Error::other)?;
        Ok(Self {
            origin,
            client,
            auth,
        })
    }

    pub fn request(&self, method: Method, path: &[&str]) -> RequestBuilder {
        let mut url = self.origin.clone();
        if !path.is_empty() {
            url.path_segments_mut()
                .assured("the local HTTPS origin supports path segments")
                .extend(path.iter().copied());
        }
        self.auth.apply(self.client.request(method, url))
    }

    /// Sends a newline-delimited JSON body (for `_bulk` or `_msearch`) and returns the raw HTTP
    /// status and parsed JSON reply.
    pub async fn post_ndjson(
        &self,
        path: &[&str],
        lines: &[Value],
    ) -> io::Result<(StatusCode, Value)> {
        let body = encode_ndjson(lines)?;
        let response = self
            .request(Method::POST, path)
            .header("content-type", "application/x-ndjson")
            .body(body)
            .send()
            .await
            .map_err(sanitize_transport_error)?;
        let status = response.status();
        let value: Value = response.json().await.map_err(sanitize_transport_error)?;
        Ok((status, value))
    }
}

/// Formats JSON values as Elasticsearch newline-delimited JSON (each line followed by `\n`).
pub fn encode_ndjson(lines: &[Value]) -> io::Result<Vec<u8>> {
    let mut output = Vec::new();
    for line in lines {
        serde_json::to_writer(&mut output, line).map_err(io::Error::other)?;
        output.push(b'\n');
    }
    Ok(output)
}

async fn probe_json(client: &RestClient, path: &[&str], stage: &str) -> io::Result<Value> {
    let response = client
        .request(Method::GET, path)
        .send()
        .await
        .map_err(|error| {
            io::Error::other(format!(
                "{stage} transport error: {}",
                sanitize_transport_error(error)
            ))
        })?;
    let status = response.status();
    if !status.is_success() {
        return Err(io::Error::other(format!("{stage} returned HTTP {status}")));
    }
    response.json::<Value>().await.map_err(|error| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{stage} invalid JSON: {}", sanitize_transport_error(error)),
        )
    })
}

async fn ensure_success(response: reqwest::Response, operation: &str) -> io::Result<()> {
    let status = response.status();
    if status.is_success() {
        return Ok(());
    }
    let body = response.text().await.unwrap_or_default();
    Err(io::Error::other(format!(
        "{operation} failed with HTTP {status}: {}",
        truncate_diagnostic(&body)
    )))
}

async fn ensure_json_success(response: reqwest::Response, operation: &str) -> io::Result<Value> {
    let status = response.status();
    let body = response.text().await.map_err(sanitize_transport_error)?;
    if !status.is_success() {
        return Err(io::Error::other(format!(
            "{operation} failed with HTTP {status}: {}",
            truncate_diagnostic(&body)
        )));
    }
    serde_json::from_str(&body).map_err(io::Error::other)
}

fn sanitize_transport_error(error: reqwest::Error) -> io::Error {
    let kind = if error.is_timeout() {
        io::ErrorKind::TimedOut
    } else if error.is_connect() {
        io::ErrorKind::ConnectionRefused
    } else {
        io::ErrorKind::Other
    };
    io::Error::new(kind, error.without_url().to_string())
}

fn truncate_diagnostic(body: &str) -> String {
    const LIMIT: usize = 512;
    if body.len() <= LIMIT {
        body.to_owned()
    } else {
        let mut end = LIMIT;
        while !body.is_char_boundary(end) {
            end -= 1;
        }
        format!("{}...", &body[..end])
    }
}

/// Validates all three readiness gates required before publishing the local Elasticsearch fixture:
/// a real authenticated root answer, available primary shards, and an active Basic license.
pub fn verify_readiness(root: &Value, health: &Value, license: &Value) -> io::Result<()> {
    let cluster_name = root["cluster_name"].as_str().unwrap_or("");
    let version = root["version"]["number"].as_str().unwrap_or("");
    if cluster_name.is_empty() || version.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "authenticated root response missing cluster_name or version",
        ));
    }
    let status = health["status"].as_str().unwrap_or("missing");
    let nodes = health["number_of_nodes"].as_u64().unwrap_or(0);
    let active_primary = health["active_primary_shards"].as_u64().unwrap_or(0);
    let initializing = health["initializing_shards"].as_u64().unwrap_or(1);
    if !matches!(status, "green" | "yellow")
        || nodes == 0
        || active_primary == 0
        || initializing > 0
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "cluster health not ready (status={status}, nodes={nodes}, \
                 active_primary_shards={active_primary}, initializing_shards={initializing})"
            ),
        ));
    }
    let license_status = license["license"]["status"].as_str().unwrap_or("missing");
    let license_type = license["license"]["type"].as_str().unwrap_or("missing");
    if license_status != "active" || license_type != "basic" {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("license not ready (status={license_status}, type={license_type})"),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use meticulous::ResultExt as _;
    use serde_json::json;

    use super::{
        ApiKey, Auth, IMAGE_PINS, ImagePins, SecretValue, generate_synthetic_secret,
        verify_readiness,
    };

    #[test]
    fn elasticsearch_image_is_pinned_by_digest() {
        let pins: ImagePins =
            serde_json::from_str(IMAGE_PINS).assured("the fixture pins are checked-in JSON");
        assert_eq!(pins.server.tag, "9.6.0");
        assert!(pins.server.digest.starts_with("sha256:"));
        assert_eq!(
            pins.server.request().descriptor(),
            format!("{}@{}", pins.server.repository, pins.server.digest)
        );
    }

    #[test]
    fn elasticsearch_readiness_requires_auth_primary_shards_and_active_basic_license() {
        let ok_root = json!({ "cluster_name": "docker-cluster", "version": { "number": "9.6.0" } });
        let ok_health = json!({
            "status": "green",
            "number_of_nodes": 1,
            "active_primary_shards": 2,
            "initializing_shards": 0
        });
        let yellow_health = json!({
            "status": "yellow",
            "number_of_nodes": 1,
            "active_primary_shards": 2,
            "initializing_shards": 0
        });
        let ok_license = json!({ "license": { "status": "active", "type": "basic" } });

        verify_readiness(&ok_root, &ok_health, &ok_license)
            .assured("green health with active basic license is ready");
        verify_readiness(&ok_root, &yellow_health, &ok_license)
            .assured("yellow health with all primary shards active is ready");

        assert!(verify_readiness(&json!({}), &ok_health, &ok_license).is_err());
        assert!(
            verify_readiness(
                &ok_root,
                &json!({
                    "status": "red",
                    "number_of_nodes": 1,
                    "active_primary_shards": 1,
                    "initializing_shards": 0
                }),
                &ok_license
            )
            .is_err()
        );
        assert!(
            verify_readiness(
                &ok_root,
                &json!({
                    "status": "green",
                    "number_of_nodes": 1,
                    "active_primary_shards": 0,
                    "initializing_shards": 0
                }),
                &ok_license
            )
            .is_err()
        );
        assert!(
            verify_readiness(
                &ok_root,
                &json!({
                    "status": "green",
                    "number_of_nodes": 1,
                    "active_primary_shards": 2,
                    "initializing_shards": 1
                }),
                &ok_license
            )
            .is_err()
        );
        assert!(
            verify_readiness(
                &ok_root,
                &ok_health,
                &json!({ "license": { "status": "inactive", "type": "basic" } })
            )
            .is_err()
        );
        assert!(
            verify_readiness(
                &ok_root,
                &ok_health,
                &json!({ "license": { "status": "active", "type": "trial" } })
            )
            .is_err()
        );
    }

    #[test]
    fn synthetic_credentials_stay_unique_and_redacted_in_debug() {
        let first = generate_synthetic_secret();
        let second = generate_synthetic_secret();
        assert_ne!(first, second);
        assert!(!first.as_str().is_empty());

        let key = ApiKey {
            id: "key-id-1".to_owned(),
            encoded: SecretValue::new("super-secret-api-key-value".to_owned()),
        };
        let auth = Auth::Basic {
            username: "elastic".to_owned(),
            password: SecretValue::new("super-secret-password".to_owned()),
        };
        let key_debug = format!("{key:?}");
        let auth_debug = format!("{auth:?}");
        assert!(!key_debug.contains("super-secret-api-key-value"));
        assert!(key_debug.contains("<redacted>"));
        assert!(!auth_debug.contains("super-secret-password"));
        assert!(auth_debug.contains("<redacted>"));
    }

    #[test]
    fn scope_resource_names_stay_lowercase_and_isolated_by_prefix() {
        let left_prefix = format!("scope_{}", uuid::Uuid::now_v7().simple());
        let right_prefix = format!("scope_{}", uuid::Uuid::now_v7().simple());
        assert_ne!(left_prefix, right_prefix);
        for prefix in [&left_prefix, &right_prefix] {
            assert_eq!(prefix.as_str(), prefix.to_lowercase());
            let idx = format!("{prefix}-items");
            let stream = format!("{prefix}-ds-events");
            let tmpl = format!("{prefix}-tmpl-events");
            assert!(idx.starts_with(prefix));
            assert!(stream.starts_with(prefix));
            assert!(tmpl.starts_with(prefix));
        }
        assert_ne!(
            format!("{left_prefix}-items"),
            format!("{right_prefix}-items")
        );
    }
}
