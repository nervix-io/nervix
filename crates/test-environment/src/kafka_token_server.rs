//! Outside the layer order: the token server the suite's Kafka broker trusts for OAUTHBEARER.
//!
//! - **Owns.** A mock OAuth 2.0 authorization server that signs every token with one fixed key, the
//!   HTTPS front that admits a client to its token endpoint only with the secret a scenario gave
//!   it, the key set and the audience the broker's OAUTH listener verifies tokens with, and their
//!   endpoints.
//! - **Depends on.** The environment's container lifecycle, readiness probe and TLS material, and
//!   Testcontainers.
//! - **Must not know.** Nervix, its Kafka client declarations, or how the broker starts beyond the
//!   key set and audience it is given.

use std::{io, time::Duration};

use testcontainers::{
    CopyTargetOptions, GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
};

use crate::{
    ContainerReadiness, DependencyEnvironment, KAFKA_TOKEN_SCOPE, KAFKA_TOKEN_URL,
    KAFKA_UNEXPLAINED_TOKEN_URL, RunningContainer, STARTUP_TIMEOUT, execute_in, mapped_port,
};

/// The issuer the token server signs the broker's tokens as, one spelling for each use below.
macro_rules! issuer {
    () => {
        "kafka"
    };
}

/// The audience the broker's OAUTH listener expects in a token. The token server writes it into a
/// token for a client that asks for the scope of the same name.
pub(super) const AUDIENCE: &str = "nervix-kafka";

/// The issuer's name, which the token server also gives its signing key as the key's identifier.
const ISSUER: &str = issuer!();
/// The token endpoint, which issues a token only to an admitted client.
const TOKEN_PATH: &str = concat!("/", issuer!(), "/token");
/// The issuer's public key set, which every client may read.
const KEY_SET_PATH: &str = concat!("/", issuer!(), "/jwks");
/// A second token endpoint for the same clients, whose refusal gives no reason. It issues an
/// admitted client the token [`TOKEN_PATH`] would, and answers any other client with
/// [`UNEXPLAINED_REFUSAL`].
const UNEXPLAINED_TOKEN_PATH: &str = concat!("/", issuer!(), "/unexplained/token");
/// The body of each refusal at [`UNEXPLAINED_TOKEN_PATH`]. Its first byte ends its text, so a client
/// that reads the body as the refusal's reason reads an empty one.
const UNEXPLAINED_REFUSAL: &[u8] = b"\0refused";
/// Where the front keeps [`UNEXPLAINED_REFUSAL`].
const UNEXPLAINED_REFUSAL_PATH: &str = "/etc/nginx/kafka-token-unexplained-refusal";

/// The coordinates of the P-256 key the token server signs every token with, in a JSON Web Key's
/// base64url form. The key protects nothing outside the suite's own containers.
const SIGNING_KEY_X: &str = "XSG9GSpyabkk_jBpfbOdBh13ljfj0y3ulmnVMbOxwsM";
const SIGNING_KEY_Y: &str = "5SmuFqNewVgbMttD-k047PAQWs0V3tqjxWhAyAwhptE";
const SIGNING_KEY_D: &str = "LCr0J8zde2vqPo4zJI2ZpkX82byQTpQZGQkDKs-ct5s";

/// The clients the front admits, in nginx's `auth_basic_user_file` form. nginx reads the file on
/// every request, so a client a scenario admits signs in at once.
const ADMITTED_CLIENTS_PATH: &str = "/etc/nginx/kafka-token-clients";

/// The public half of the signing key as the key set the broker reads, with the identifier the
/// token server writes into each token it signs.
pub(super) fn broker_key_set() -> Vec<u8> {
    serde_json::json!({ "keys": [public_key()] })
        .to_string()
        .into_bytes()
}

fn public_key() -> serde_json::Value {
    serde_json::json!({
        "kty": "EC",
        "crv": "P-256",
        "kid": ISSUER,
        "alg": "ES256",
        "use": "sig",
        "x": SIGNING_KEY_X,
        "y": SIGNING_KEY_Y,
    })
}

/// The token server's configuration: no login page, and every token signed with the fixed key. The
/// server takes the key as a JSON Web Key in a string, and gives it to the first issuer asked for a
/// key, which the readiness probe makes [`ISSUER`].
fn issuer_configuration() -> String {
    let signing_key = serde_json::json!({
        "kty": "EC",
        "crv": "P-256",
        "x": SIGNING_KEY_X,
        "y": SIGNING_KEY_Y,
        "d": SIGNING_KEY_D,
    });
    serde_json::json!({
        "interactiveLogin": false,
        "tokenProvider": {
            "keyProvider": {
                "algorithm": "ES256",
                "initialKeys": signing_key.to_string(),
            },
        },
    })
    .to_string()
}

impl DependencyEnvironment {
    /// The token server whose tokens the OAUTH listener at [`crate::KAFKA_OAUTH_ADDR`] accepts:
    /// its token endpoints at [`KAFKA_TOKEN_URL`] and [`KAFKA_UNEXPLAINED_TOKEN_URL`] answer over
    /// HTTPS with the scenario certificate authority's certificate for `localhost`, and issue a
    /// token only to a client admitted with [`Self::admit_kafka_token_client`]. The second refuses
    /// any other client without a reason. The broker verifies tokens with a key set it was given
    /// when it started, so it never needs this server, and only a scenario that signs in with a
    /// token starts it.
    pub async fn start_kafka_token_server(&mut self) -> io::Result<()> {
        if !self.mark_starting("kafka-token-server").await? {
            return Ok(());
        }
        let tls = self.ensure_tls()?.clone();
        let network = self.network_name("kafka-token-stack");
        let issuer_name = self.container_name("kafka-token-issuer");
        let configuration = issuer_configuration();
        // The probe reads the key set first, so the issuer takes the fixed key before any token.
        let issuer = self
            .start_container_with_readiness(
                "kafka-token-issuer",
                ContainerReadiness::Http {
                    port: 8080.tcp(),
                    path: KEY_SET_PATH,
                    bearer_token: None,
                },
                "Kafka token issuer",
                || {
                    GenericImage::new("ghcr.io/navikt/mock-oauth2-server", "8.0.0")
                        .with_exposed_port(8080.tcp())
                        .with_container_name(&issuer_name)
                        .with_network(&network)
                        .with_env_var("JSON_CONFIG", configuration.clone())
                        .with_startup_timeout(STARTUP_TIMEOUT)
                },
            )
            .await?;

        // The mock issues a token to any client, so the front authenticates each one as RFC 6749
        // `client_secret_basic` before its token request reaches the mock. Only the two token
        // endpoints and the key set are served. The second token endpoint passes an admitted
        // client's request to the mock's own token endpoint, and answers a refused one with the
        // unexplained refusal's body under the refusal's own status.
        let gate_configuration = format!(
            "server {{\n  listen 8443 ssl;\n  server_name localhost;\n  ssl_certificate \
             /etc/nginx/certs/node.pem;\n  ssl_certificate_key /etc/nginx/certs/node-key.pem;\n  \
             location = {TOKEN_PATH} {{\n    auth_basic \"Kafka token clients\";\n    \
             auth_basic_user_file {ADMITTED_CLIENTS_PATH};\n    proxy_pass \
             http://{issuer_name}:8080;\n    proxy_set_header Host $http_host;\n  }}\n  location \
             = {UNEXPLAINED_TOKEN_PATH} {{\n    auth_basic \"Kafka token clients\";\n    \
             auth_basic_user_file {ADMITTED_CLIENTS_PATH};\n    error_page 401 \
             /unexplained-refusal;\n    proxy_pass http://{issuer_name}:8080{TOKEN_PATH};\n    \
             proxy_set_header Host $http_host;\n  }}\n  location = /unexplained-refusal {{\n    \
             internal;\n    default_type application/octet-stream;\n    alias \
             {UNEXPLAINED_REFUSAL_PATH};\n  }}\n  location = {KEY_SET_PATH} {{\n    proxy_pass \
             http://{issuer_name}:8080;\n    proxy_set_header Host $http_host;\n  }}\n}}\n"
        );
        let gate = self
            .start_container("kafka-token-gate", 8443.tcp(), "Kafka token gate", || {
                GenericImage::new("nginx", "1.27-alpine")
                    .with_exposed_port(8443.tcp())
                    .with_wait_for(WaitFor::message_on_either_std("start worker processes"))
                    .with_network(&network)
                    .with_copy_to(
                        "/etc/nginx/conf.d/default.conf",
                        gate_configuration.clone().into_bytes(),
                    )
                    .with_copy_to(
                        CopyTargetOptions::new(ADMITTED_CLIENTS_PATH).with_mode(0o644),
                        Vec::new(),
                    )
                    .with_copy_to(
                        CopyTargetOptions::new(UNEXPLAINED_REFUSAL_PATH).with_mode(0o644),
                        UNEXPLAINED_REFUSAL.to_vec(),
                    )
                    .with_copy_to("/etc/nginx/certs/node.pem", tls.node_pem.clone())
                    .with_copy_to(
                        CopyTargetOptions::new("/etc/nginx/certs/node-key.pem").with_mode(0o600),
                        tls.node_key_pem.clone(),
                    )
                    .with_startup_timeout(STARTUP_TIMEOUT)
            })
            .await?;
        let gate_port = mapped_port(&gate, 8443, "Kafka token gate").await?;
        verify_signing_key(&tls.ca_pem, gate_port).await?;
        self.endpoints.insert(
            KAFKA_TOKEN_URL,
            format!("https://localhost:{gate_port}{TOKEN_PATH}"),
        );
        self.endpoints.insert(
            KAFKA_UNEXPLAINED_TOKEN_URL,
            format!("https://localhost:{gate_port}{UNEXPLAINED_TOKEN_PATH}"),
        );
        self.endpoints
            .insert(KAFKA_TOKEN_SCOPE, AUDIENCE.to_string());
        self.containers.push(RunningContainer::Generic(issuer));
        self.containers.push(RunningContainer::KafkaTokenGate(gate));
        Ok(())
    }

    /// Admits `client` to the token endpoints at [`KAFKA_TOKEN_URL`] and
    /// [`KAFKA_UNEXPLAINED_TOKEN_URL`] with `secret`, as an operator registers a confidential
    /// client: each endpoint issues a token to a request that authenticates as `client` with
    /// `secret` and refuses every other secret.
    pub async fn admit_kafka_token_client(&self, client: &str, secret: &str) -> io::Result<()> {
        // A line of the file names one client, then its secret after the first ':'.
        if client.is_empty()
            || client.contains([':', '\n', '\r'])
            || secret.is_empty()
            || secret.contains(['\n', '\r'])
        {
            return Err(io::Error::other(format!(
                "a Kafka token client needs a name without ':' and a secret, each on one line; \
                 found client {client:?}"
            )));
        }
        let gate = self
            .containers
            .iter()
            .find_map(RunningContainer::kafka_token_gate)
            .ok_or_else(|| {
                io::Error::other(
                    "the Kafka token server is not running; add 'Given the Kafka token server is \
                     running'",
                )
            })?;
        // The line travels as an argument, so no shell reads the client's name or secret.
        execute_in(
            gate,
            "Kafka token client admission",
            vec![
                "sh".to_string(),
                "-c".to_string(),
                format!("printf '%s\\n' \"$1\" >> {ADMITTED_CLIENTS_PATH}"),
                "sh".to_string(),
                format!("{client}:{{PLAIN}}{secret}"),
            ],
        )
        .await?;
        Ok(())
    }
}

/// Checks, through the front a client uses, that the issuer signs with the key the broker was
/// given. A token signed with any other key would be refused by the broker, and every token
/// scenario would fail as if Nervix had sent a wrong credential.
async fn verify_signing_key(ca_pem: &[u8], gate_port: u16) -> io::Result<()> {
    let certificate_authority = reqwest::Certificate::from_pem(ca_pem).map_err(io::Error::other)?;
    let client = reqwest::Client::builder()
        .no_proxy()
        .add_root_certificate(certificate_authority)
        .timeout(Duration::from_secs(5))
        .build()
        .map_err(io::Error::other)?;
    let response = client
        .get(format!("https://localhost:{gate_port}{KEY_SET_PATH}"))
        .send()
        .await
        .map_err(io::Error::other)?;
    let key_set: serde_json::Value = response
        .error_for_status()
        .map_err(io::Error::other)?
        .json()
        .await
        .map_err(io::Error::other)?;
    let expected = public_key();
    let signs_with_the_broker_key = key_set
        .get("keys")
        .and_then(|keys| keys.as_array())
        .is_some_and(|keys| {
            keys.iter().any(|key| {
                ["kid", "x", "y"]
                    .into_iter()
                    .all(|member| key.get(member) == expected.get(member))
            })
        });
    if signs_with_the_broker_key {
        return Ok(());
    }
    Err(io::Error::other(format!(
        "the Kafka token issuer serves another key than the broker verifies tokens with: {key_set}"
    )))
}

#[cfg(test)]
mod tests {
    use super::{
        AUDIENCE, ISSUER, KEY_SET_PATH, TOKEN_PATH, UNEXPLAINED_REFUSAL, UNEXPLAINED_TOKEN_PATH,
        broker_key_set, issuer_configuration,
    };
    use crate::{ContainerMode, DependencyEnvironment};

    #[test]
    fn the_issuer_signs_with_the_private_half_of_the_key_the_broker_verifies_with() {
        let key_set: serde_json::Value =
            serde_json::from_slice(&broker_key_set()).expect("the broker's key set is JSON");
        let [broker_key] = key_set["keys"]
            .as_array()
            .expect("a key set holds a list of keys")
            .as_slice()
        else {
            panic!("the broker verifies with exactly one key: {key_set}");
        };
        let configuration: serde_json::Value = serde_json::from_str(&issuer_configuration())
            .expect("the issuer's configuration is JSON");
        let key_provider = &configuration["tokenProvider"]["keyProvider"];
        let signing_key: serde_json::Value = serde_json::from_str(
            key_provider["initialKeys"]
                .as_str()
                .expect("the issuer takes its key as a JSON string"),
        )
        .expect("the issuer's key is JSON");

        assert_eq!(key_provider["algorithm"], "ES256");
        assert_eq!(broker_key["alg"], "ES256");
        assert_eq!(broker_key["kid"], ISSUER);
        for member in ["kty", "crv", "x", "y"] {
            assert_eq!(broker_key[member], signing_key[member], "{member}");
        }
        assert!(signing_key["d"].is_string());
        assert!(broker_key.get("d").is_none());
        assert_eq!(configuration["interactiveLogin"], false);
    }

    #[test]
    fn the_token_server_serves_its_endpoints_as_the_issuer_the_key_names() {
        assert_eq!(TOKEN_PATH, format!("/{ISSUER}/token"));
        assert_eq!(
            UNEXPLAINED_TOKEN_PATH,
            format!("/{ISSUER}/unexplained/token")
        );
        assert_eq!(KEY_SET_PATH, format!("/{ISSUER}/jwks"));
        assert!(!AUDIENCE.is_empty());
    }

    #[test]
    fn an_unexplained_refusal_has_a_body_whose_text_is_empty() {
        let [first, rest @ ..] = UNEXPLAINED_REFUSAL else {
            panic!("the refusal has a body");
        };
        assert_eq!(*first, 0, "the body's first byte ends its text");
        assert!(!rest.is_empty(), "the body is more than its empty text");
    }

    #[nervix_primitives::test]
    async fn a_client_is_admitted_only_as_one_line_of_the_clients_file_to_a_running_token_server() {
        let environment = DependencyEnvironment::new("kafka-token-unit", ContainerMode::Ephemeral);
        for (client, secret) in [
            ("", "secret"),
            ("reader:other", "secret"),
            ("reader\nother", "secret"),
            ("reader\rother", "secret"),
            ("reader", ""),
            ("reader", "secret\nintruder:{PLAIN}secret"),
            ("reader", "secret\r"),
        ] {
            let refusal = environment
                .admit_kafka_token_client(client, secret)
                .await
                .expect_err("a client that is not one line of the clients file is refused");
            assert!(
                refusal.to_string().contains("needs a name without ':'"),
                "{refusal}"
            );
            assert!(!refusal.to_string().contains("intruder"), "{refusal}");
        }

        let not_running = environment
            .admit_kafka_token_client("reader", "secret")
            .await
            .expect_err("no token server runs");
        assert!(
            not_running
                .to_string()
                .contains("'Given the Kafka token server is running'"),
            "{not_running}"
        );
    }
}
