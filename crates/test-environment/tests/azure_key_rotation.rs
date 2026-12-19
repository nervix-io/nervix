//! Outside the layer order: regression coverage of key rotation in the Azure Key Vault dependency.
//!
//! - **Owns.** A fresh vault, one key and the version a caller reads after each rotation of it.
//! - **Depends on.** The dependency environment and the HTTP APIs of the fixture's managed identity
//!   and vault.
//! - **Must not know.** Nervix provisioning, wrapped documents or how the fixture gets a version
//!   served.

use std::{io, time::Duration};

use nervix_primitives::task::JoinSet;
use nervix_test_environment::{
    ContainerMode, DependencyEnvironment,
    azure_key_vault::{AzureKeyVault, PROVISION},
};
use reqwest::{Client, RequestBuilder};
use serde_json::Value;

/// How many rotations the test starts together. The vault dates a version to the second its request
/// starts in, so these versions share one, however long a machine takes to create them.
const ROTATIONS: usize = 2;

/// A caller that may read a key and wrap with it, as Nervix may when it protects a document.
struct ProvisioningCaller {
    client: Client,
    vault: String,
    token: String,
}

impl ProvisioningCaller {
    async fn sign_in(vault: &AzureKeyVault) -> io::Result<Self> {
        let authority = std::fs::read(&vault.ca_file)?;
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .tls_certs_only([reqwest::Certificate::from_pem(&authority).map_err(io::Error::other)?])
            .timeout(Duration::from_secs(10))
            .build()
            .map_err(io::Error::other)?;
        let identity = format!(
            "{}?resource=https%3A%2F%2Fvault.azure.net",
            vault.identity_endpoint
        );
        let answer = answer_to(client.get(identity).header("X-IDENTITY-HEADER", PROVISION)).await?;
        let Some(token) = answer["access_token"].as_str() else {
            return Err(io::Error::other(
                "the managed identity answered without a token",
            ));
        };
        Ok(Self {
            client,
            vault: vault.endpoint.clone(),
            token: token.to_owned(),
        })
    }

    /// The version the vault answers with when a caller names the key alone.
    async fn current_version(&self, key: &str) -> io::Result<String> {
        let url = format!("{}/keys/{key}?api-version=7.4", self.vault);
        let answer = answer_to(self.client.get(url).bearer_auth(&self.token)).await?;
        let Some(version) = answer["key"]["kid"].as_str() else {
            return Err(io::Error::other("the vault answered without a key version"));
        };
        Ok(version.to_owned())
    }
}

async fn answer_to(request: RequestBuilder) -> io::Result<Value> {
    let response = request.send().await.map_err(io::Error::other)?;
    let response = response.error_for_status().map_err(io::Error::other)?;
    response.json().await.map_err(io::Error::other)
}

#[nervix_primitives::test]
async fn a_rotation_returns_once_the_vault_answers_with_its_version() {
    // The fixture's front finds the vault by its container name, and a DNS label has at most 63
    // bytes, so the scope stays short.
    let mut environment = DependencyEnvironment::new(
        format!("az{}", uuid::Uuid::now_v7().simple()),
        ContainerMode::Ephemeral,
    );
    let observation = async {
        let vault = environment.start_azure_key_vault().await?;
        let caller = ProvisioningCaller::sign_in(&vault).await?;
        let key = vault.create_key().await?;
        let mut rotations = JoinSet::new();
        for _ in 0..ROTATIONS {
            let vault = vault.clone();
            let key = key.clone();
            rotations.spawn(async move { vault.rotate(&key).await });
        }
        let mut last = None;
        while let Some(rotation) = rotations.join_next().await {
            last = Some(rotation.map_err(io::Error::other)??);
        }
        Ok::<_, io::Error>((last, caller.current_version(&key).await?))
    }
    .await;
    let cleanup = environment.shutdown().await;
    let (last, answered) =
        observation.expect("the vault should start, rotate its key and answer reads");
    assert_eq!(
        last.as_ref(),
        Some(&answered),
        "every rotation returned, but the vault does not answer with the version of the last one"
    );
    cleanup.expect("the fresh vault environment should stop cleanly");
}
