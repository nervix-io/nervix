//! Outside the layer order: the BigQuery test dependency.
//!
//! - **Owns.** Local service startup, verified endpoints and the lifetime of test datasets.
//! - **Depends on.** Testcontainers, the shared fixture lifecycle and the public BigQuery APIs.
//! - **Must not know.** Nervix connector plans, graph construction or runtime behavior.

pub mod ended_connection;
pub mod google_front;
pub mod peer;

use std::{future::Future, io, time::Duration};

use googleapis_tonic_google_cloud_bigquery_storage_v1::google::cloud::bigquery::storage::v1::{
    GetWriteStreamRequest, big_query_write_client::BigQueryWriteClient, write_stream,
};
use meticulous::ResultExt as _;
use nervix_primitives::{
    sync::{Arc, CancellationToken, Mutex, StdArc, oneshot},
    task::{TaskTracker, consume_budget, spawn},
    time::{sleep, timeout},
};
use nervix_recovery::NoReceiver as _;
use reqwest::{Client, Method, RequestBuilder, StatusCode, Url};
use serde::Deserialize;
use serde_json::{Value, json};
use testcontainers::{
    ContainerRequest, CopyTargetOptions, GenericImage, ImageExt, bollard::models::HostConfig,
    core::IntoContainerPort,
};
use tonic::{
    Request,
    transport::{Certificate, Channel, ClientTlsConfig, Endpoint},
};

use crate::{
    ContainerReadiness, DependencyEnvironment, RunningContainer, STARTUP_TIMEOUT, mapped_port,
};

pub const REST_ADDR: &str = "bigquery_rest_addr";
pub const WRITE_ADDR: &str = "bigquery_write_addr";
pub const PROJECT: &str = "nervix-test";
pub const LOCATION: &str = "US";
pub const TOKEN: &str = "nervix-test-bigquery";

const HOST: &str = "127.0.0.1";
const REST_PORT: u16 = 9050;
const WRITE_PORT: u16 = 9060;
const EMULATOR_ROLE: &str = "bigquery-emulator";
const PROXY_ROLE: &str = "bigquery-tls";
const NETWORK_ROLE: &str = "bigquery-network";
const CONTAINER_ROLES: [&str; 3] = [EMULATOR_ROLE, PROXY_ROLE, NETWORK_ROLE];
const IMAGE_PINS: &str = include_str!("../../../docker/bigquery/images.json");
const NGINX_CONFIG: &[u8] = include_bytes!("../../../docker/bigquery/nginx.conf");
const CONFIGURATION_FILES: &[&[u8]] = &[
    include_bytes!("bigquery.rs"),
    IMAGE_PINS.as_bytes(),
    NGINX_CONFIG,
];
/// The emulator's database file, and how its transactions take turns. The emulator serves an append
/// beside its other requests, and by default the two can each hold what the other waits for, after
/// which nothing gets an answer again. With `_txlock` a transaction takes its turn when it begins.
/// The emulator adds a shared cache to this name, which brings that wait back, so the last
/// parameter swallows the addition.
const DATABASE: &str = "/tmp/nervix-test.db?_txlock=immediate&unused=";
const PROBE_INTERVAL: Duration = Duration::from_millis(250);
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

pub(crate) fn configuration_files(role: &str) -> &'static [&'static [u8]] {
    if CONTAINER_ROLES.contains(&role) {
        return CONFIGURATION_FILES;
    }
    &[]
}

#[derive(Deserialize)]
struct ImagePins {
    emulator: ImagePin,
    proxy: ImagePin,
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

impl DependencyEnvironment {
    pub async fn start_bigquery(&mut self) -> io::Result<()> {
        if self.bigquery.is_some() {
            return Ok(());
        }
        timeout(STARTUP_TIMEOUT, self.start_bigquery_stack())
            .await
            .map_err(|_| {
                io::Error::new(io::ErrorKind::TimedOut, "BigQuery fixture startup budget")
            })?
    }

    pub fn bigquery(&self) -> io::Result<&Fixture> {
        self.bigquery.as_ref().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotConnected,
                "start the BigQuery fixture first",
            )
        })
    }

    async fn start_bigquery_stack(&mut self) -> io::Result<()> {
        let pins: ImagePins = serde_json::from_str(IMAGE_PINS).map_err(io::Error::other)?;
        let tls = self.ensure_tls()?.clone();
        let network = format!("{}-isolated", self.network_name(NETWORK_ROLE));
        let emulator = self
            .start_container_with_readiness(
                EMULATOR_ROLE,
                ContainerReadiness::Running,
                "BigQuery emulator",
                || {
                    pins.emulator
                        .request()
                        .with_network((network.as_str(), [EMULATOR_ROLE]))
                        .with_cmd(["--project", PROJECT, "--database", DATABASE])
                        .with_startup_timeout(STARTUP_TIMEOUT)
                },
            )
            .await?;
        let proxy = self
            .start_container(PROXY_ROLE, REST_PORT.tcp(), "BigQuery TLS proxy", || {
                pins.proxy
                    .request()
                    .with_network(network.as_str())
                    .with_mapped_port(0, REST_PORT.tcp())
                    .with_mapped_port(0, WRITE_PORT.tcp())
                    .with_host_config_modifier(bind_proxy_to_loopback)
                    .with_copy_to("/etc/nginx/conf.d/default.conf", NGINX_CONFIG.to_vec())
                    .with_copy_to("/etc/nginx/certs/node.pem", tls.node_pem.clone())
                    .with_copy_to(
                        CopyTargetOptions::new("/etc/nginx/certs/node-key.pem").with_mode(0o600),
                        tls.node_key_pem.clone(),
                    )
                    .with_startup_timeout(STARTUP_TIMEOUT)
            })
            .await?;
        let rest_port = mapped_port(&proxy, REST_PORT, "BigQuery REST TLS endpoint").await?;
        let write_port =
            mapped_port(&proxy, WRITE_PORT, "BigQuery Storage Write TLS endpoint").await?;
        let fixture = Fixture::new(rest_port, write_port, tls.ca_pem.clone())?;
        fixture.wait_for_rest().await?;
        self.endpoints
            .insert(REST_ADDR, fixture.rest_origin.as_str().to_owned());
        self.endpoints
            .insert(WRITE_ADDR, fixture.write_origin.as_str().to_owned());
        self.containers.extend([
            RunningContainer::Generic(emulator),
            RunningContainer::Generic(proxy),
        ]);
        self.bigquery = Some(fixture);
        Ok(())
    }
}

fn bind_proxy_to_loopback(config: &mut HostConfig) {
    if let Some(bindings) = &mut config.port_bindings {
        for group in bindings.values_mut().flatten() {
            for binding in group {
                binding.host_ip = Some(HOST.to_owned());
            }
        }
    }
}

/// The local service published by the dependency environment. Every scope provisions its own
/// dataset and is removed before the environment stops or returns its containers for reuse.
#[derive(Debug)]
pub struct Fixture {
    rest_origin: Url,
    write_origin: Url,
    authority: Vec<u8>,
    control: RestClient,
    cleanups: TaskTracker,
    cleanup_error: Arc<Mutex<Option<StdArc<io::Error>>>>,
}

impl Fixture {
    fn new(rest_port: u16, write_port: u16, authority: Vec<u8>) -> io::Result<Self> {
        let rest_origin =
            Url::parse(&format!("https://{HOST}:{rest_port}")).map_err(io::Error::other)?;
        let write_origin =
            Url::parse(&format!("https://{HOST}:{write_port}")).map_err(io::Error::other)?;
        let control = RestClient::new(rest_origin.clone(), &authority)?;
        Ok(Self {
            rest_origin,
            write_origin,
            authority,
            control,
            cleanups: TaskTracker::new(),
            cleanup_error: Arc::new(Mutex::new(None)),
        })
    }

    async fn wait_for_rest(&self) -> io::Result<()> {
        loop {
            consume_budget().await;
            let check = self.control.probe().await;
            match check {
                Ok(()) => return Ok(()),
                Err(error) if error.kind() == io::ErrorKind::InvalidData => return Err(error),
                Err(_) => sleep(PROBE_INTERVAL).await,
            }
        }
    }

    /// Creates a client independently of the fixture's setup client.
    pub fn rest(&self) -> io::Result<RestClient> {
        RestClient::new(self.rest_origin.clone(), &self.authority)
    }

    pub fn write_origin(&self) -> &Url {
        &self.write_origin
    }

    pub fn authority(&self) -> &[u8] {
        &self.authority
    }

    pub async fn writer(&self) -> io::Result<BigQueryWriteClient<Channel>> {
        let channel = self
            .write_endpoint()?
            .connect()
            .await
            .map_err(io::Error::other)?;
        Ok(BigQueryWriteClient::new(channel))
    }

    fn write_endpoint(&self) -> io::Result<Endpoint> {
        let endpoint = Endpoint::from_shared(self.write_origin.as_str().to_owned())
            .map_err(io::Error::other)?
            .tls_config(
                ClientTlsConfig::new().ca_certificate(Certificate::from_pem(&self.authority)),
            )
            .map_err(io::Error::other)?
            .connect_timeout(REQUEST_TIMEOUT)
            .timeout(REQUEST_TIMEOUT);
        Ok(endpoint)
    }

    /// The image initializes a table's default stream on lookup. Keep that operation in setup so
    /// clients can exercise the public default-stream write contract independently.
    pub async fn prepare_default_stream(
        &self,
        dataset: &str,
        table: &str,
    ) -> io::Result<PreparedDefaultStream> {
        let prefix = format!("projects/{PROJECT}/datasets/{dataset}/tables/{table}/streams/");
        let name = format!("{prefix}_default");
        let mut request = Request::new(GetWriteStreamRequest {
            name: name.clone(),
            ..GetWriteStreamRequest::default()
        });
        authorize(&mut request);
        let stream = self
            .writer()
            .await?
            .get_write_stream(request)
            .await
            .map_err(io::Error::other)?
            .into_inner();
        if stream.name.strip_prefix(&prefix).is_none_or(str::is_empty)
            || stream.r#type != i32::from(write_stream::Type::Committed)
            || stream.table_schema.is_none()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "BigQuery did not return a committed write stream with the prepared table schema",
            ));
        }
        Ok(PreparedDefaultStream {
            name,
            lookup_name: stream.name,
        })
    }

    pub async fn with_dataset<T, Run, Work>(&self, run: Run) -> io::Result<T>
    where
        Run: FnOnce(String) -> Work,
        Work: Future<Output = io::Result<T>>,
    {
        let dataset = format!("scope_{}", uuid::Uuid::now_v7().simple());
        let name = dataset.clone();
        let control = self.control.clone();
        let released = CancellationToken::new();
        let scope = released.clone().drop_guard();
        let cleanup_error = self.cleanup_error.clone();
        let (ready, receive) = oneshot::channel();
        let (cleaned, completion) = oneshot::channel();
        let cleanup = spawn(self.cleanups.track_future(async move {
            ready
                .send(control.create_dataset(&name).await)
                .means_peer_left("BigQuery dataset scope ended during setup");
            released.cancelled().await;
            let removed = control.delete_dataset(&name).await.map_err(StdArc::new);
            if let Err(error) = &removed {
                let mut first_error = cleanup_error.lock().await;
                if first_error.is_none() {
                    *first_error = Some(error.clone());
                }
            }
            cleaned
                .send(removed)
                .means_peer_left("BigQuery dataset scope ended during cleanup");
        }));
        let result = match receive
            .await
            .assured("the fixture lifecycle task always reports dataset setup")
        {
            Ok(()) => run(dataset).await,
            Err(error) => Err(error),
        };
        drop(scope);
        let removed = completion
            .await
            .assured("the fixture lifecycle task always reports dataset cleanup")
            .map_err(io::Error::other);
        cleanup
            .await
            .assured("the fixture lifecycle task owns cleanup until it completes");
        match (result, removed) {
            (Ok(value), Ok(())) => Ok(value),
            (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
            (Err(operation), Err(cleanup)) => Err(io::Error::other(format!(
                "BigQuery scope failed ({operation}) and its dataset could not be removed \
                 ({cleanup})"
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

/// The append resource and the raw stream name returned by the pinned image during setup.
pub struct PreparedDefaultStream {
    pub name: String,
    pub lookup_name: String,
}

pub fn authorize<T>(request: &mut Request<T>) {
    request.metadata_mut().insert(
        "authorization",
        format!("Bearer {TOKEN}")
            .parse()
            .assured("the synthetic bearer value is ASCII"),
    );
}

/// A test-only client rooted at the local project with synthetic authorization.
#[derive(Clone, Debug)]
pub struct RestClient {
    origin: Url,
    client: Client,
}

impl RestClient {
    fn new(origin: Url, authority: &[u8]) -> io::Result<Self> {
        let certificate = reqwest::Certificate::from_pem(authority).map_err(io::Error::other)?;
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .tls_certs_only([certificate])
            .timeout(REQUEST_TIMEOUT)
            .build()
            .map_err(io::Error::other)?;
        Ok(Self { origin, client })
    }

    pub fn request(&self, method: Method, path: &[&str]) -> RequestBuilder {
        let mut url = self.origin.clone();
        url.path_segments_mut()
            .assured("the local HTTPS origin supports path segments")
            .extend(["bigquery", "v2", "projects", PROJECT])
            .extend(path.iter().copied());
        self.client.request(method, url).bearer_auth(TOKEN)
    }

    async fn probe(&self) -> io::Result<()> {
        self.request(Method::GET, &["datasets"])
            .send()
            .await
            .map_err(io::Error::other)?
            .error_for_status()
            .map_err(io::Error::other)?;
        let reply: Value = self
            .request(Method::POST, &["queries"])
            .json(
                &json!({"query": "SELECT 1 AS ready", "useLegacySql": false, "location": LOCATION}),
            )
            .send()
            .await
            .map_err(io::Error::other)?
            .error_for_status()
            .map_err(io::Error::other)?
            .json()
            .await
            .map_err(io::Error::other)?;
        verify_readiness(&reply)
    }

    async fn create_dataset(&self, name: &str) -> io::Result<()> {
        self.request(Method::POST, &["datasets"])
            .json(&json!({"datasetReference": {"projectId": PROJECT, "datasetId": name}, "location": LOCATION}))
            .send().await.map_err(io::Error::other)?
            .error_for_status().map_err(io::Error::other)?;
        Ok(())
    }

    async fn delete_dataset(&self, name: &str) -> io::Result<()> {
        let reply = self
            .request(Method::DELETE, &["datasets", name])
            .query(&[("deleteContents", true)])
            .send()
            .await
            .map_err(io::Error::other)?;
        if reply.status() != StatusCode::NOT_FOUND {
            reply.error_for_status().map_err(io::Error::other)?;
        }
        Ok(())
    }
}

fn verify_readiness(reply: &Value) -> io::Result<()> {
    if reply["jobComplete"] == true && reply["rows"] == json!([{"f":[{"v":"1"}]}]) {
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidData,
        "BigQuery readiness did not return one completed row with value 1",
    ))
}

#[cfg(test)]
mod tests {
    use meticulous::ResultExt as _;
    use serde_json::json;

    use super::{IMAGE_PINS, ImagePins, verify_readiness};

    #[test]
    fn bigquery_images_are_pinned_by_digest() {
        let images: ImagePins =
            serde_json::from_str(IMAGE_PINS).assured("the fixture pins are checked-in JSON");
        for image in [images.emulator, images.proxy] {
            assert!(image.digest.starts_with("sha256:"));
            assert_eq!(
                image.request().descriptor(),
                format!("{}@{}", image.repository, image.digest)
            );
        }
    }

    #[test]
    fn bigquery_readiness_requires_the_completed_probe_value() {
        verify_readiness(&json!({"jobComplete":true,"rows":[{"f":[{"v":"1"}]}]}))
            .assured("the readiness query returned 1");
        for reply in [
            json!({"jobComplete":false,"rows":[{"f":[{"v":"1"}]}]}),
            json!({"jobComplete":true,"rows":[{"f":[{"v":"2"}]}]}),
            json!({"jobComplete":true,"rows":[{"f":[{"v":"1"}]},{"f":[{"v":"1"}]}]}),
        ] {
            assert!(verify_readiness(&reply).is_err());
        }
    }
}
