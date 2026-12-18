//! An isolated Azure Key Vault emulator and a fixture for the Azure managed identity endpoint.
//!
//! Outside the layer order: a test harness.
//! - **Owns.** The pinned vault, its TLS front, provisioned keys and permissions for synthetic callers.
//! - **Depends on.** The test environment's containers and certificates, and an HTTP client for setup.
//! - **Must not know.** Nervix provisioning internals, cluster sessions or live Azure credentials.

use std::{io, path::PathBuf, time::Duration};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use reqwest::{Client, Method};
use serde_json::Value;
use testcontainers::{
    GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
};
use uuid::Uuid;

use crate::{ContainerReadiness, DependencyEnvironment, KAFKA_KEYSTORE_PASSWORD, STARTUP_TIMEOUT};

pub const TENANT: &str = "cdf37f86-f193-4da3-9a9d-24ea52da81c0";
pub const PROVISION: &str = "nv-azure-provision";
pub const OPEN: &str = "nv-azure-open";
const API_VERSION: &str = "7.4";

/// Whether captured test output contains a fixture token or managed-identity header value.
pub fn contains_credential(bytes: &[u8]) -> bool {
    [
        token("fixture-setup"),
        token("fixture-provision"),
        token("fixture-open"),
        PROVISION.to_owned(),
        OPEN.to_owned(),
    ]
    .iter()
    .any(|credential| {
        bytes
            .windows(credential.len())
            .any(|part| part == credential.as_bytes())
    })
}

/// The endpoints and trust material of a running fixture.
#[derive(Clone, Debug)]
pub struct AzureKeyVault {
    pub endpoint: String,
    pub identity_endpoint: String,
    pub ca_file: PathBuf,
    setup: Client,
}

impl AzureKeyVault {
    /// Provision an RSA key whose only cryptographic operations are wrap and unwrap.
    pub async fn create_key(&self) -> io::Result<String> {
        let name = format!("metadata-{}", Uuid::now_v7().simple());
        self.rotate(&name).await?;
        Ok(name)
    }

    /// A new version of the same pre-provisioned key.
    pub async fn rotate(&self, name: &str) -> io::Result<()> {
        self.request(
            Method::POST,
            &format!("/keys/{name}/create"),
            Some(serde_json::json!({
                "kty": "RSA",
                "key_size": 3072,
                "key_ops": ["wrapKey", "unwrapKey"],
            })),
        )
        .await?;
        Ok(())
    }

    /// Delete a scenario-owned key so a reusable emulator does not accumulate test keys.
    pub async fn remove_key(&self, name: &str) -> io::Result<()> {
        self.request(Method::DELETE, &format!("/keys/{name}"), None)
            .await?;
        self.request(Method::DELETE, &format!("/deletedkeys/{name}"), None)
            .await?;
        Ok(())
    }

    async fn request(&self, method: Method, path: &str, body: Option<Value>) -> io::Result<()> {
        let mut request = self
            .setup
            .request(
                method,
                format!("{}{path}?api-version={API_VERSION}", self.endpoint),
            )
            .bearer_auth(token("fixture-setup"));
        if let Some(body) = body {
            request = request.json(&body);
        }
        request
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(io::Error::other)?;
        Ok(())
    }
}

impl DependencyEnvironment {
    /// Start the pinned emulator lazily. The ordinary environment owns container teardown and
    /// reusable-mode naming. Scenarios explicitly provision their own keys.
    pub async fn start_azure_key_vault(&mut self) -> io::Result<AzureKeyVault> {
        let tls = self.ensure_tls()?.clone();
        let network = self.network_name("azure-key-vault-stack");
        let vault_name = self.container_name("azure-key-vault");
        self.start_generic(
            "azure-key-vault",
            "Azure Key Vault emulator",
            ContainerReadiness::MappedTcp(4997.tcp()),
            &[4997.tcp()],
            || {
                GenericImage::new(
                    "jamesgoulddev/azure-keyvault-emulator",
                    "3.1.5@sha256:0c4edcd9fa9bc183da2ff5aec63c472527395a1cc9611a6446d72a0ad0da970b",
                )
                .with_exposed_port(4997.tcp())
                .with_wait_for(WaitFor::message_on_either_std("Now listening on:"))
                .with_container_name(&vault_name)
                .with_network(&network)
                .with_env_var("AZURE_TENANT_ID", TENANT)
                .with_env_var(
                    "ASPNETCORE_Kestrel__Certificates__Default__Path",
                    "/emulator.pfx",
                )
                .with_env_var(
                    "ASPNETCORE_Kestrel__Certificates__Default__Password",
                    KAFKA_KEYSTORE_PASSWORD,
                )
                .with_copy_to("/emulator.pfx", tls.kafka_keystore.clone())
                .with_startup_timeout(STARTUP_TIMEOUT)
            },
        )
        .await?;
        let proxy = self
            .start_generic(
                "azure-key-vault-front",
                "Azure Key Vault fixture front",
                ContainerReadiness::MappedTcp(8443.tcp()),
                &[8443.tcp(), 8080.tcp()],
                || {
                    GenericImage::new("nginx", "1.27-alpine")
                        .with_exposed_port(8443.tcp())
                        .with_exposed_port(8080.tcp())
                        .with_wait_for(WaitFor::message_on_either_std("start worker processes"))
                        .with_network(&network)
                        .with_copy_to(
                            "/etc/nginx/conf.d/default.conf",
                            front_config(&vault_name).into_bytes(),
                        )
                        .with_copy_to("/etc/nginx/node.pem", tls.node_pem.clone())
                        .with_copy_to("/etc/nginx/node-key.pem", tls.node_key_pem.clone())
                        .with_copy_to("/etc/nginx/ca.pem", tls.ca_pem.clone())
                        .with_startup_timeout(STARTUP_TIMEOUT)
                },
            )
            .await?;
        let port = |port: u16| {
            proxy
                .host_port(port.tcp())
                .ok_or_else(|| io::Error::other("the Azure fixture did not map a required port"))
        };
        let setup = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .tls_certs_only(
                [reqwest::Certificate::from_pem(&tls.ca_pem).map_err(io::Error::other)?],
            )
            .timeout(Duration::from_secs(10))
            .build()
            .map_err(io::Error::other)?;
        Ok(AzureKeyVault {
            endpoint: format!("https://localhost:{}", port(8443)?),
            identity_endpoint: format!("http://127.0.0.1:{}/identity", port(8080)?),
            ca_file: tls.ca_path,
            setup,
        })
    }
}

fn token(subject: &str) -> String {
    // The emulator recognizes a JWT envelope. These tokens are used only on the isolated fixture
    // and the front admits only the three exact tokens below.
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256","typ":"JWT"}"#);
    let payload = URL_SAFE_NO_PAD.encode(
        serde_json::json!({
            "aud": "https://vault.azure.net",
            "sub": subject,
            "tid": TENANT,
            "exp": 4_102_444_800_u64,
        })
        .to_string(),
    );
    format!("{header}.{payload}.Zml4dHVyZQ")
}

fn front_config(vault: &str) -> String {
    let setup = token("fixture-setup");
    let provision = token("fixture-provision");
    let open = token("fixture-open");
    format!(
        r#"
map_hash_bucket_size 512;
map $http_authorization $role {{
    default refused;
    "" challenge;
    "Bearer {setup}" setup;
    "Bearer {provision}" provision;
    "Bearer {open}" open;
}}
map "$role:$request_method:$uri" $allowed {{
    default 0;
    ~^setup: 1;
    ~^provision:GET:/keys/ 1;
    ~^provision:POST:/keys/[^/]+/[^/]+/(wrapkey|unwrapkey)$ 1;
    ~^open:POST:/keys/[^/]+/[^/]+/unwrapkey$ 1;
}}
server {{
    listen 8443 ssl;
    ssl_certificate /etc/nginx/node.pem;
    ssl_certificate_key /etc/nginx/node-key.pem;
    access_log off;
    error_page 418 = @challenge;
    location @challenge {{
        add_header WWW-Authenticate 'Bearer authorization="https://login.microsoftonline.com/{TENANT}", scope="https://vault.azure.net/.default", resource="https://vault.azure.net"' always;
        return 401;
    }}
    location / {{
        if ($role = challenge) {{ return 418; }}
        if ($allowed = 0) {{ return 403; }}
        proxy_set_header Host $http_host;
        proxy_ssl_server_name on;
        proxy_ssl_name localhost;
        proxy_ssl_verify on;
        proxy_ssl_trusted_certificate /etc/nginx/ca.pem;
        proxy_pass https://{vault}:4997;
    }}
}}
server {{
    listen 8080;
    access_log off;
    location = /identity {{
        default_type application/json;
        if ($arg_resource != "https%3A%2F%2Fvault.azure.net") {{ return 400; }}
        if ($http_x_identity_header = "{PROVISION}") {{
            return 200 '{{"access_token":"{provision}","expires_on":"4102444800","token_type":"Bearer","resource":"https://vault.azure.net"}}';
        }}
        if ($http_x_identity_header = "{OPEN}") {{
            return 200 '{{"access_token":"{open}","expires_on":"4102444800","token_type":"Bearer","resource":"https://vault.azure.net"}}';
        }}
        return 403;
    }}
}}
"#
    )
}
