//! A HashiCorp Vault server for the storage keys scenarios: the qualified image in development
//! mode, with a TLS listener that presents the scenario certificate authority's certificate for
//! `localhost`, and the setup requests a scenario provisions its Transit mounts, keys, policies and
//! tokens with.
//!
//! Outside the layer order: a test harness.
//! - **Owns.** The pinned Vault image, its TLS listener, the root token of its development server,
//!   and the setup and observation requests a scenario makes with that token.
//! - **Depends on.** The test environment's containers and certificates, and Reqwest for setup.
//! - **Must not know.** Nervix. A scenario provisions every mount, key, policy and token it uses;
//!   Nervix creates none.
//!
//! Development mode keeps Vault's state in memory, initialized and unsealed, which qualifies
//! neither production authentication nor high availability; the epic's real-service qualification
//! covers those. Each scenario works in Transit mounts of its own, so scenarios running together
//! never share a key, a policy or a token.

use std::io;

use reqwest::{Client, Method, StatusCode, Url};
use serde_json::{Value, json};

use crate::DependencyEndpoints;

/// The qualified Vault image: version 2.2.2 at the digest the epic records.
pub(crate) const IMAGE: &str = "hashicorp/vault";
pub(crate) const TAG: &str =
    "2.2.2@sha256:dfa48c2fa2b0099ccb47681ec5c4804bf5aec9d6879ecfee07ad4b92a5427ad6";

/// The development server's own listener, plain HTTP, which only setup uses.
pub(crate) const ADMIN_PORT: u16 = 8200;
/// The TLS listener a scenario points Nervix at.
pub(crate) const TLS_PORT: u16 = 8300;

/// The root token of the development server.
pub(crate) const ROOT_TOKEN: &str = "nervix-scenarios-vault-root";

/// The listener configuration added to the development server's own: TLS on [`TLS_PORT`] with the
/// scenario certificate for `localhost`.
pub(crate) const LISTENER: &[u8] = br#"{
  "listener": [
    {
      "tcp": {
        "address": "0.0.0.0:8300",
        "tls_cert_file": "/vault/tls/node.pem",
        "tls_key_file": "/vault/tls/node-key.pem"
      }
    }
  ]
}
"#;

/// The key type every scenario key has, the one Nervix supports.
const KEY_TYPE: &str = "aes256-gcm96";

/// How long a token a scenario issues stays valid.
const TOKEN_TTL: &str = "1h";

/// Setup and observation of the scenario Vault with its root token.
#[derive(Clone)]
pub struct VaultAdmin {
    admin: Url,
    client: Client,
}

impl std::fmt::Debug for VaultAdmin {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("VaultAdmin")
            .field("admin", &self.admin.as_str())
            .finish_non_exhaustive()
    }
}

fn setup_error(operation: &str, detail: impl std::fmt::Display) -> io::Error {
    io::Error::other(format!("Vault setup failed to {operation}: {detail}"))
}

impl VaultAdmin {
    /// The admin of the running Vault the endpoints name.
    pub fn new(endpoints: &DependencyEndpoints) -> io::Result<Self> {
        let admin = endpoints.get(crate::VAULT_ADMIN_ADDR)?;
        let admin = Url::parse(admin).map_err(|error| setup_error("read its address", error))?;
        Ok(Self {
            admin,
            client: Client::new(),
        })
    }

    fn url(&self, segments: &[&str]) -> io::Result<Url> {
        let mut url = self.admin.clone();
        url.path_segments_mut()
            .map_err(|()| setup_error("address a path", "the admin address has no path"))?
            .clear()
            .push("v1")
            .extend(segments);
        Ok(url)
    }

    /// Send one root-token request and return Vault's answer, failing unless its status is one
    /// of `accepted`.
    async fn call(
        &self,
        method: Method,
        segments: &[&str],
        body: Option<Value>,
        accepted: &[StatusCode],
    ) -> io::Result<(StatusCode, Value)> {
        let operation = segments.join("/");
        let mut request = self
            .client
            .request(method, self.url(segments)?)
            .header("X-Vault-Token", ROOT_TOKEN);
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request
            .send()
            .await
            .map_err(|error| setup_error(&operation, error))?;
        let status = response.status();
        let text = response
            .text()
            .await
            .map_err(|error| setup_error(&operation, error))?;
        if !accepted.contains(&status) {
            return Err(setup_error(&operation, format!("status {status}: {text}")));
        }
        let answer = if text.is_empty() {
            Value::Null
        } else {
            serde_json::from_str(&text).map_err(|error| setup_error(&operation, error))?
        };
        Ok((status, answer))
    }

    /// Enable a Transit engine at `mount`.
    pub async fn enable_transit(&self, mount: &str) -> io::Result<()> {
        self.call(
            Method::POST,
            &["sys", "mounts", mount],
            Some(json!({"type": "transit"})),
            &[StatusCode::OK, StatusCode::NO_CONTENT],
        )
        .await?;
        Ok(())
    }

    /// Disable the Transit engine at `mount`, which deletes its keys.
    pub async fn disable_transit(&self, mount: &str) -> io::Result<()> {
        self.call(
            Method::DELETE,
            &["sys", "mounts", mount],
            None,
            &[StatusCode::OK, StatusCode::NO_CONTENT],
        )
        .await?;
        Ok(())
    }

    /// Create key `key` of mount `mount`, of the type Nervix supports, which may later be deleted.
    pub async fn create_key(&self, mount: &str, key: &str) -> io::Result<()> {
        self.call(
            Method::POST,
            &[mount, "keys", key],
            Some(json!({"type": KEY_TYPE})),
            &[StatusCode::OK, StatusCode::NO_CONTENT],
        )
        .await?;
        self.call(
            Method::POST,
            &[mount, "keys", key, "config"],
            Some(json!({"deletion_allowed": true})),
            &[StatusCode::OK, StatusCode::NO_CONTENT],
        )
        .await?;
        Ok(())
    }

    /// Delete key `key` of mount `mount` and create a new key of the same name, with other material.
    pub async fn replace_key(&self, mount: &str, key: &str) -> io::Result<()> {
        self.call(
            Method::DELETE,
            &[mount, "keys", key],
            None,
            &[StatusCode::OK, StatusCode::NO_CONTENT],
        )
        .await?;
        self.create_key(mount, key).await
    }

    /// Give key `key` of mount `mount` a new version, which wraps from then on.
    pub async fn rotate_key(&self, mount: &str, key: &str) -> io::Result<()> {
        self.call(
            Method::POST,
            &[mount, "keys", key, "rotate"],
            None,
            &[StatusCode::OK, StatusCode::NO_CONTENT],
        )
        .await?;
        Ok(())
    }

    /// Let key `key` of mount `mount` open only what its version `version` or a later one wrapped.
    pub async fn set_min_decryption_version(
        &self,
        mount: &str,
        key: &str,
        version: u64,
    ) -> io::Result<()> {
        self.call(
            Method::POST,
            &[mount, "keys", key, "config"],
            Some(json!({"min_decryption_version": version})),
            &[StatusCode::OK, StatusCode::NO_CONTENT],
        )
        .await?;
        Ok(())
    }

    /// Whether mount `mount` has a key `key`.
    pub async fn key_exists(&self, mount: &str, key: &str) -> io::Result<bool> {
        let (status, _) = self
            .call(
                Method::GET,
                &[mount, "keys", key],
                None,
                &[StatusCode::OK, StatusCode::NOT_FOUND],
            )
            .await?;
        Ok(status == StatusCode::OK)
    }

    /// Write policy `name`, which grants `update`, and nothing else, on each path of `paths`.
    pub async fn write_policy(&self, name: &str, paths: &[String]) -> io::Result<()> {
        let mut rules = serde_json::Map::new();
        for path in paths {
            rules.insert(path.clone(), json!({"capabilities": ["update"]}));
        }
        let policy = json!({"path": rules}).to_string();
        self.call(
            Method::PUT,
            &["sys", "policies", "acl", name],
            Some(json!({"policy": policy})),
            &[StatusCode::OK, StatusCode::NO_CONTENT],
        )
        .await?;
        Ok(())
    }

    /// Delete policy `name`.
    pub async fn delete_policy(&self, name: &str) -> io::Result<()> {
        self.call(
            Method::DELETE,
            &["sys", "policies", "acl", name],
            None,
            &[StatusCode::OK, StatusCode::NO_CONTENT],
        )
        .await?;
        Ok(())
    }

    /// Issue a renewable token that carries policy `policy` and no other.
    pub async fn create_token(&self, policy: &str) -> io::Result<String> {
        let (_, answer) = self
            .call(
                Method::POST,
                &["auth", "token", "create"],
                Some(json!({
                    "policies": [policy],
                    "no_default_policy": true,
                    "renewable": true,
                    "ttl": TOKEN_TTL,
                })),
                &[StatusCode::OK],
            )
            .await?;
        match answer.pointer("/auth/client_token") {
            Some(Value::String(token)) => Ok(token.clone()),
            _ => Err(setup_error("issue a token", "the answer carries no token")),
        }
    }

    /// Revoke `token`.
    pub async fn revoke_token(&self, token: &str) -> io::Result<()> {
        self.call(
            Method::POST,
            &["auth", "token", "revoke"],
            Some(json!({"token": token})),
            &[StatusCode::OK, StatusCode::NO_CONTENT],
        )
        .await?;
        Ok(())
    }
}
