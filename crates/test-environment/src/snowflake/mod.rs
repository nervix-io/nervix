//! Outside the layer order: local Snowflake SQL API v2 test service (pinned Fakesnow behind a
//! verified nginx TLS front) and independent scripted HTTPS peer.
//!
//! - **Owns.** The pinned Fakesnow and nginx TLS images, unbuffered proxy configuration, lazy
//!   `DependencyEnvironment::start_snowflake`, authenticated `SELECT 1` readiness, isolated
//!   per-run database/schema scopes, public SQL API v2 test client, owned encodings, scripted
//!   HTTPS peer and the recording front the product reaches the service through.
//! - **Depends on.** The test environment's container lifecycle, test CA materials, Testcontainers,
//!   `reqwest`, `hyper`, `tokio-rustls` and `nervix-primitives`.
//! - **Must not know.** Nervix Snowflake connector plans, graph construction or live Snowflake
//!   accounts.

pub mod client;
pub mod encoding;
pub mod front;
pub mod readiness;
pub mod scope;
pub mod scripted;

use std::{fmt, io, path::PathBuf};

pub use client::{
    BindingValue, CancelResponse, ColumnMetaData, CompleteRowSet, CompletedStatement,
    ExecutionOptions, PartitionInfo, PartitionPage, ResultSetMetaData, RunningStatement,
    SnowflakeClient, SnowflakeClientError, SqlApiFailure, StatementOutcome, StatementRequest,
    StructuredArrayExpectation, StructuredFieldMetaData, validate_exact_decimal_json_array,
    validate_local_https_origin, validate_structured_array_metadata,
};
pub use encoding::{
    SnowflakeEncodingError, SnowflakeIdentifier, SnowflakeTimestampNanos, timestamp_from_unix_parts,
};
use error_stack::Result as StackResult;
pub use front::{
    FrontAnswer, FrontRequest, InsertIntervention, SnowflakeFront, SnowflakeOperation,
    SyntheticRsaKeyPair, VerifiedKeyPairJwt, generate_synthetic_rsa_key_pair,
};
pub use readiness::SnowflakeReadiness;
pub use scope::SnowflakeScope;
pub use scripted::{
    CapturedRequest, ScriptedReply, ScriptedSnowflakeServer, generate_scripted_tls,
};
use testcontainers::{
    CopyTargetOptions, GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
};

use crate::{
    ContainerReadiness, DependencyEnvironment, REUSABLE_READY_TIMEOUT, RunningContainer,
    SNOWFLAKE_ADDR, STARTUP_TIMEOUT, dependency_configuration_hash, mapped_port,
};

/// Pinned Fakesnow image repository.
pub const FAKESNOW_IMAGE: &str = "ghcr.io/tekumara/fakesnow";
/// Pinned Fakesnow release version.
pub const FAKESNOW_VERSION: &str = "0.15.0";
/// Tested manifest digest for Fakesnow 0.15.0.
pub const FAKESNOW_DIGEST: &str =
    "sha256:e7eae30673b1d7090a4525f329ac367f973e9d6a8c9e028acc50bff5e6594ddb";
/// Tag+digest string passed to `GenericImage::new`.
pub const FAKESNOW_TAG: &str =
    "0.15.0@sha256:e7eae30673b1d7090a4525f329ac367f973e9d6a8c9e028acc50bff5e6594ddb";
/// Full registry-qualified digest reference for Fakesnow 0.15.0.
pub const FAKESNOW_REFERENCE: &str =
    "ghcr.io/tekumara/fakesnow@sha256:\
     e7eae30673b1d7090a4525f329ac367f973e9d6a8c9e028acc50bff5e6594ddb";
/// Internal HTTP port Fakesnow listens on inside the private container network.
pub const FAKESNOW_PORT: u16 = 64616;

/// Pinned nginx TLS front image repository.
pub const NGINX_TLS_IMAGE: &str = "docker.io/library/nginx";
/// Pinned nginx TLS front tag+digest string passed to `GenericImage::new`.
pub const NGINX_TLS_TAG: &str =
    "1.27-alpine@sha256:65645c7bb6a0661892a8b03b89d0743208a18dd2f3f17a54ef4b76fb8e2f2a10";
/// Full registry-qualified digest reference for the pinned nginx TLS front.
pub const NGINX_TLS_REFERENCE: &str =
    "docker.io/library/nginx@sha256:\
     65645c7bb6a0661892a8b03b89d0743208a18dd2f3f17a54ef4b76fb8e2f2a10";
/// Internal TLS port the nginx front listens on before dynamic host port mapping.
pub const NGINX_TLS_PORT: u16 = 8443;

/// Synthetic bearer token used by the local Snowflake fixture and contract suite.
pub const SYNTHETIC_BEARER_TOKEN: &str = "nervix-test-snowflake-synthetic-token";

const CONFIGURATION_FILES: &[&[u8]] = &[
    include_bytes!("client.rs"),
    include_bytes!("encoding.rs"),
    include_bytes!("mod.rs"),
    include_bytes!("readiness.rs"),
    include_bytes!("scope.rs"),
];

/// Source files that contribute to the reusable container configuration hash for Snowflake roles
/// only, keeping unrelated connector container hashes unchanged.
pub(crate) fn configuration_files(role: &str) -> &'static [&'static [u8]] {
    if role == "snowflake" || role == "snowflake-tls" || role == "snowflake-stack" {
        CONFIGURATION_FILES
    } else {
        &[]
    }
}

/// Whether captured diagnostic bytes contain the synthetic fixture credential.
#[must_use]
pub fn contains_secret(bytes: &[u8]) -> bool {
    let needle = SYNTHETIC_BEARER_TOKEN.as_bytes();
    bytes.windows(needle.len()).any(|window| window == needle)
}

/// Configuration fingerprint for the Snowflake fixture role, incorporating the crate's
/// `DEPENDENCY_CONFIGURATION_FILES` including these Snowflake source modules.
#[must_use]
pub fn configuration_identity() -> String {
    dependency_configuration_hash("snowflake-tls")
}

/// Build the nginx TLS front configuration forwarding unbuffered HTTP/1.1 traffic to Fakesnow on
/// the private container network without rewriting or stripping request parameters.
#[must_use]
pub fn nginx_proxy_config(fakesnow_container_name: &str) -> String {
    format!(
        "server {{\n\
         \x20\x20listen {NGINX_TLS_PORT} ssl;\n\
         \x20\x20server_name localhost *.nervix.test;\n\
         \x20\x20ssl_certificate /etc/nginx/certs/node.pem;\n\
         \x20\x20ssl_certificate_key /etc/nginx/certs/node-key.pem;\n\
         \x20\x20client_max_body_size 0;\n\
         \x20\x20location / {{\n\
         \x20\x20\x20\x20proxy_pass http://{fakesnow_container_name}:{FAKESNOW_PORT};\n\
         \x20\x20\x20\x20proxy_http_version 1.1;\n\
         \x20\x20\x20\x20proxy_buffering off;\n\
         \x20\x20\x20\x20proxy_request_buffering off;\n\
         \x20\x20\x20\x20proxy_set_header Host $http_host;\n\
         \x20\x20\x20\x20proxy_set_header X-Forwarded-Proto https;\n\
         \x20\x20}}\n\
         }}\n"
    )
}

/// Connection handle for a running local Snowflake SQL API v2 HTTPS test service.
#[derive(Clone)]
pub struct SnowflakeService {
    origin: String,
    ca_file: PathBuf,
    ca_pem: Vec<u8>,
}

impl fmt::Debug for SnowflakeService {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SnowflakeService")
            .field("origin", &self.origin)
            .field("ca_file", &self.ca_file)
            .finish()
    }
}

impl SnowflakeService {
    /// Explicit local HTTPS origin (`https://localhost:<port>`).
    #[must_use]
    pub fn origin(&self) -> &str {
        &self.origin
    }

    /// Path to the test CA PEM file trusting this service's leaf certificate.
    #[must_use]
    pub fn ca_file(&self) -> &PathBuf {
        &self.ca_file
    }

    /// Raw test CA PEM bytes trusting this service's leaf certificate.
    #[must_use]
    pub fn ca_pem(&self) -> &[u8] {
        &self.ca_pem
    }

    /// Synthetic bearer token accepted by this local fixture.
    #[must_use]
    pub fn synthetic_token(&self) -> &'static str {
        SYNTHETIC_BEARER_TOKEN
    }

    /// Construct a verified HTTPS SQL API v2 test client pointing at this service.
    pub fn client(&self) -> StackResult<SnowflakeClient, SnowflakeClientError> {
        SnowflakeClient::new(&self.origin, &self.ca_pem, SYNTHETIC_BEARER_TOKEN)
    }

    /// Provision an isolated database and schema for `(run, attempt)` on this service.
    pub async fn create_scope(
        &self,
        run: &str,
        attempt: u32,
    ) -> StackResult<SnowflakeScope, SnowflakeClientError> {
        let client = self.client()?;
        SnowflakeScope::create(client, run, attempt).await
    }
}

impl DependencyEnvironment {
    /// Start the local Snowflake SQL API v2 fixture (pinned Fakesnow on a private network behind
    /// the pinned verified nginx TLS front) lazily and verify readiness via authenticated HTTPS
    /// `SELECT 1`.
    pub async fn start_snowflake(&mut self) -> io::Result<SnowflakeService> {
        if !self.mark_starting("snowflake").await? {
            let tls = self.ensure_tls()?.clone();
            let origin = self.endpoints.get(SNOWFLAKE_ADDR)?.to_string();
            return Ok(SnowflakeService {
                origin,
                ca_file: tls.ca_path,
                ca_pem: tls.ca_pem,
            });
        }

        let tls = self.ensure_tls()?.clone();
        let network = self.network_name("snowflake-stack");
        let fakesnow_name = self.container_name("snowflake");

        // Fakesnow stays on the private container network without exposing port 64616 on the
        // host; every caller reaches it over verified HTTPS through the nginx TLS front.
        let fakesnow = self
            .start_container_with_readiness(
                "snowflake",
                ContainerReadiness::Running,
                "Snowflake Fakesnow emulator",
                || {
                    GenericImage::new(FAKESNOW_IMAGE, FAKESNOW_TAG)
                        .with_container_name(&fakesnow_name)
                        .with_network(&network)
                        .with_startup_timeout(STARTUP_TIMEOUT)
                },
            )
            .await?;

        let proxy_config = nginx_proxy_config(&fakesnow_name);
        let proxy = self
            .start_container(
                "snowflake-tls",
                NGINX_TLS_PORT.tcp(),
                "Snowflake TLS proxy",
                || {
                    GenericImage::new(NGINX_TLS_IMAGE, NGINX_TLS_TAG)
                        .with_exposed_port(NGINX_TLS_PORT.tcp())
                        .with_wait_for(WaitFor::message_on_either_std("start worker processes"))
                        .with_network(&network)
                        .with_copy_to(
                            "/etc/nginx/conf.d/default.conf",
                            proxy_config.clone().into_bytes(),
                        )
                        .with_copy_to("/etc/nginx/certs/ca.pem", tls.ca_pem.clone())
                        .with_copy_to("/etc/nginx/certs/node.pem", tls.node_pem.clone())
                        .with_copy_to(
                            CopyTargetOptions::new("/etc/nginx/certs/node-key.pem")
                                .with_mode(0o600),
                            tls.node_key_pem.clone(),
                        )
                        .with_startup_timeout(STARTUP_TIMEOUT)
                },
            )
            .await?;

        let tls_port = mapped_port(&proxy, NGINX_TLS_PORT, "Snowflake TLS proxy").await?;
        let origin = format!("https://localhost:{tls_port}");

        // Push both containers before readiness verification so teardown always cleans them up
        // even if readiness fails.
        self.containers.push(RunningContainer::Generic(fakesnow));
        self.containers.push(RunningContainer::Generic(proxy));

        SnowflakeReadiness::new(origin.clone(), tls.ca_pem.clone(), SYNTHETIC_BEARER_TOKEN)
            .wait(REUSABLE_READY_TIMEOUT)
            .await?;

        self.endpoints.insert(SNOWFLAKE_ADDR, origin.clone());
        Ok(SnowflakeService {
            origin,
            ca_file: tls.ca_path,
            ca_pem: tls.ca_pem,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use http::StatusCode;

    use super::{
        FAKESNOW_DIGEST, FAKESNOW_REFERENCE, NGINX_TLS_REFERENCE, SYNTHETIC_BEARER_TOKEN,
        ScriptedReply, ScriptedSnowflakeServer, SnowflakeReadiness, configuration_identity,
        contains_secret, generate_scripted_tls, nginx_proxy_config,
    };

    #[test]
    fn configuration_identity_and_image_pins_are_deterministic_and_digest_pinned() {
        let first = configuration_identity();
        let second = configuration_identity();
        assert_eq!(first, second);
        assert_eq!(first.len(), 64);
        assert!(FAKESNOW_REFERENCE.ends_with(FAKESNOW_DIGEST));
        assert!(NGINX_TLS_REFERENCE.contains("@sha256:"));
    }

    #[test]
    fn nginx_proxy_config_disables_buffering_and_forwards_parameters_unchanged() {
        let config = nginx_proxy_config("nervix-snowflake-test");
        assert!(config.contains("listen 8443 ssl;"));
        assert!(config.contains("proxy_pass http://nervix-snowflake-test:64616;"));
        assert!(config.contains("proxy_buffering off;"));
        assert!(config.contains("proxy_request_buffering off;"));
        assert!(config.contains("proxy_http_version 1.1;"));
        assert!(!config.contains("sub_filter"));
    }

    #[test]
    fn secret_detector_recognizes_synthetic_token() {
        assert!(contains_secret(
            format!("Authorization: Bearer {SYNTHETIC_BEARER_TOKEN}").as_bytes()
        ));
        assert!(!contains_secret(b"Snowflake HTTPS readiness check failed"));
    }

    #[nervix_primitives::test]
    async fn readiness_succeeds_only_on_authenticated_select_1_returning_1() {
        let peer = ScriptedSnowflakeServer::start(vec![
            ScriptedReply::json(
                StatusCode::SERVICE_UNAVAILABLE,
                serde_json::json!({"code": "503", "message": "warming up"}),
            ),
            ScriptedReply::json(
                StatusCode::OK,
                serde_json::json!({
                    "code": "090001",
                    "sqlState": "00000",
                    "message": "Statement executed successfully.",
                    "statementHandle": "wrong-value",
                    "resultSetMetaData": {
                        "format": "jsonv2",
                        "numRows": 1,
                        "rowType": [{"name": "1", "type": "fixed", "nullable": true}],
                        "partitionInfo": [{"rowCount": 1}]
                    },
                    "data": [["2"]]
                }),
            ),
            ScriptedReply::json(
                StatusCode::OK,
                serde_json::json!({
                    "code": "090001",
                    "sqlState": "00000",
                    "message": "Statement executed successfully.",
                    "statementHandle": "ready-handle",
                    "resultSetMetaData": {
                        "format": "jsonv2",
                        "numRows": 1,
                        "rowType": [{"name": "1", "type": "fixed", "nullable": true}],
                        "partitionInfo": [{"rowCount": 1}]
                    },
                    "data": [["1"]]
                }),
            ),
        ])
        .await
        .expect("scripted peer should start");

        SnowflakeReadiness::new(
            peer.origin(),
            peer.ca_pem().to_vec(),
            SYNTHETIC_BEARER_TOKEN,
        )
        .wait(Duration::from_secs(10))
        .await
        .expect("readiness should succeed on the third response");

        let captured = peer.captured_requests();
        assert_eq!(captured.len(), 3);
        assert!(captured.iter().all(|req| req.has_authorization));
        assert!(captured.iter().all(|req| req.path == "/api/v2/statements"));
    }

    #[nervix_primitives::test]
    async fn readiness_fails_visibly_on_bad_trust_without_leaking_token() {
        let peer = ScriptedSnowflakeServer::start(vec![])
            .await
            .expect("scripted peer should start");
        let (untrusted_ca_pem, _) = generate_scripted_tls().expect("second CA should generate");

        let error =
            SnowflakeReadiness::new(peer.origin(), untrusted_ca_pem, SYNTHETIC_BEARER_TOKEN)
                .wait(Duration::from_millis(700))
                .await
                .expect_err("untrusted CA must fail readiness");

        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
        let text = error.to_string();
        assert!(
            !contains_secret(text.as_bytes()),
            "diagnostic leaked secret"
        );
        assert!(text.contains("SELECT 1"), "{text}");
    }
}
