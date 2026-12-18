//! Deterministic checks for the Azure provider's identity and service response boundaries.

use azure_core::http::{
    AsyncRawResponse, Body, HttpClient, Request, StatusCode as AzureStatus, headers::Headers,
};
use nervix_primitives::sync::atomic::{AtomicUsize, Ordering};

use super::*;

const TENANT: Uuid = Uuid::from_u128(0x12345678123440008000123456789abc);
const KEY_ID: &str = "https://vault.example.test/keys/metadata/abc123";

#[test]
fn a_key_identifier_belongs_to_exactly_the_configured_vault_and_key() {
    let endpoint = vault_endpoint("https://vault.example.test").unwrap();
    let kid = AzureKeyId::parse(KEY_ID).unwrap();
    assert_eq!(kid.as_str(), KEY_ID);
    assert!(kid.belongs_to(&endpoint, "metadata"));
    assert!(!kid.belongs_to(&endpoint, "metadata-other"));
    let other = vault_endpoint("https://vault.example.test:8443").unwrap();
    assert!(!kid.belongs_to(&other, "metadata"));
    for invalid in [
        "http://vault.example.test/keys/metadata/abc123",
        "https://other@vault.example.test/keys/metadata/abc123",
        "https://vault.example.test/keys/metadata/",
        "https://vault.example.test/keys/metadata/abc123/unwrapkey",
        "https://vault.example.test/keys/metadata/abc123?api-version=7.4",
        "https://vault.example.test/keys/metadata/%2e%2e",
    ] {
        assert!(AzureKeyId::parse(invalid).is_none(), "{invalid}");
    }
}

#[test]
fn an_azure_challenge_must_name_the_expected_tenant_and_key_vault_audience() {
    let challenge = format!(
        "Bearer authorization=\"https://login.windows.net/{TENANT}\", resource=\"{AUDIENCE}\", \
         scope=\"{SCOPE}\""
    );
    assert!(vault_challenge(&challenge, TENANT));
    assert!(!vault_challenge(&challenge, Uuid::nil()));
    assert!(!vault_challenge(
        &challenge.replace("login.windows.net", "login.windows.net.example.test"),
        TENANT,
    ));
    assert!(!vault_challenge(
        &challenge.replace(SCOPE, "https://management.azure.com/.default"),
        TENANT,
    ));
    assert!(!vault_challenge(
        &format!("{challenge}, resource=\"{AUDIENCE}\""),
        TENANT,
    ));
}

#[nervix_primitives::test]
async fn an_archive_cannot_direct_a_historical_lookup_to_another_vault() {
    use crate::{
        DocumentLimits,
        provisioning::{LookupError, ProvidersConfig},
    };

    let configuration = serde_json::json!({
        "scope": "deployment",
        "providers": {
            "site": {
                "kind": "azure_key_vault",
                "vault": "https://vault.example.test",
                "tenant": TENANT,
                "identity": {"kind": "managed_identity"},
                "keys": {"metadata": "metadata"}
            }
        }
    });
    let config = ProvidersConfig::parse(
        configuration.to_string().as_bytes(),
        &DocumentLimits {
            max_document_bytes: 4096,
            max_entries: 4,
        },
    )
    .unwrap();
    let outward = Outward::new(nervix_dns::DnsConfiguration {
        resolver_configuration: "/no-azure-fixture-resolver".into(),
        hosts_file: "/no-azure-fixture-hosts".into(),
        name_servers: nervix_dns::NameServers::ResolverConfiguration,
    });
    let provider = Name::new("site").unwrap();
    let key = Name::new("metadata").unwrap();
    let record = AuthorityRecord::AzureKeyVault {
        provider: provider.clone(),
        key: key.clone(),
        tenant: TENANT,
        kid: AzureKeyId::parse("https://untrusted.example.test/keys/metadata/abc123").unwrap(),
        algorithm: AzureAlgorithm::RsaOaep256,
    };
    let result = config
        .resolve_authority(&provider, &key, Some(&record), Some(&outward))
        .await;
    // The deliberately absent resolver configuration would return SourceUnreachable if lookup
    // started. The binding to a configured authority is checked first.
    assert!(
        matches!(result, Err(error) if *error.current_context() == LookupError::WrongAuthority)
    );
}

#[test]
fn an_operation_preserves_exact_bytes_and_refuses_an_unexpected_identity_or_algorithm() {
    let kid = AzureKeyId::parse(KEY_ID).unwrap();
    let original = [0, 255, 10, 0, 37, 18];
    let value = URL_SAFE_NO_PAD.encode(original);
    let reply = serde_json::json!({"kid": KEY_ID, "value": value});
    assert_eq!(
        decode_operation(reply.to_string().as_bytes(), &kid)
            .unwrap()
            .as_slice(),
        original
    );
    for (member, changed) in [
        (
            "kid",
            "https://vault.example.test/keys/metadata/another-version",
        ),
        ("kid", "https://another.example.test/keys/metadata/abc123"),
        ("alg", "RSA-OAEP"),
        ("value", "not a base64url string"),
    ] {
        let mut invalid = reply.clone();
        invalid[member] = serde_json::json!(changed);
        let report = decode_operation(invalid.to_string().as_bytes(), &kid).unwrap_err();
        assert_eq!(*report.current_context(), Unavailability::InvalidMaterial,);
        if member == "value" {
            assert!(report.contains::<base64::DecodeError>());
            assert!(!format!("{report:?}").contains(changed));
        }
    }
}

#[test]
fn bolero_azure_operation_responses_only_return_matching_key_bytes() {
    let kid = AzureKeyId::parse(KEY_ID).unwrap();
    bolero::check!()
        .with_type::<Vec<u8>>()
        .with_iterations(256)
        .with_max_len(4096)
        .for_each(|json| {
            let Ok(decoded) = decode_operation(json, &kid) else {
                return;
            };
            let independent: serde_json::Value = serde_json::from_slice(json).unwrap();
            assert_eq!(independent["kid"], KEY_ID);
            let algorithm = &independent["alg"];
            assert!(algorithm.is_null() || algorithm == "RSA-OAEP-256");
            assert_eq!(
                URL_SAFE_NO_PAD.encode(decoded.as_slice()),
                independent["value"].as_str().unwrap(),
            );
        });
}

#[derive(Debug, Default)]
struct WorkloadTokenEndpoint(AtomicUsize);

#[async_trait::async_trait]
impl HttpClient for WorkloadTokenEndpoint {
    async fn execute_request(&self, request: &Request) -> azure_core::Result<AsyncRawResponse> {
        assert_eq!(
            request.url().as_str(),
            format!("https://login.microsoftonline.com/{TENANT}/oauth2/v2.0/token")
        );
        let Body::Bytes(body) = request.body() else {
            panic!("a workload assertion exchange sends a form body");
        };
        let call = self.0.fetch_add(1, Ordering::Relaxed);
        let assertion = ["initial-projected-assertion", "renewed-projected-assertion"][call];
        let form = std::str::from_utf8(body).unwrap();
        assert!(
            form.split('&')
                .any(|field| field == format!("client_assertion={assertion}"))
        );
        assert!(form.contains("scope=https%3A%2F%2Fvault.azure.net%2F.default"));
        let token = format!("fixture-token-{call}");
        let json =
            serde_json::json!({"access_token": token, "token_type": "Bearer", "expires_in": 1});
        Ok(AsyncRawResponse::from_bytes(
            AzureStatus::Ok,
            Headers::new(),
            json.to_string(),
        ))
    }
}

#[nervix_primitives::test]
async fn workload_identity_exchanges_the_rotated_assertion_for_the_configured_tenant() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let vault = AzureVault {
        endpoint: vault_endpoint("https://vault.example.test").unwrap(),
        tenant: TENANT,
        ca_file: None,
        identity: AzureIdentity::WorkloadIdentity {
            client_id: Uuid::from_u128(2),
            token_file: Some(file.path().to_owned()),
        },
    };
    let endpoint = StdArc::new(WorkloadTokenEndpoint::default());
    let credential = vault.credentials(Transport::new(endpoint.clone())).unwrap();
    tokio::fs::write(file.path(), "initial-projected-assertion")
        .await
        .unwrap();
    let first = credential.get_token(&[SCOPE], None).await.unwrap();
    tokio::fs::write(file.path(), "renewed-projected-assertion")
        .await
        .unwrap();
    let second = credential.get_token(&[SCOPE], None).await.unwrap();
    assert_eq!(first.token.secret(), "fixture-token-0");
    assert_eq!(second.token.secret(), "fixture-token-1");
    assert_eq!(endpoint.0.load(Ordering::Relaxed), 2);
}

#[cfg(feature = "conformance")]
mod conformance {
    use azure_core::credentials::{AccessToken, TokenRequestOptions};
    use nervix_test_environment::{ContainerMode, DependencyEnvironment, azure_key_vault};

    use super::*;
    use crate::provisioning::conformance::{Fixture, run};

    #[derive(Debug)]
    struct FixtureToken(String);

    #[async_trait::async_trait]
    impl TokenCredential for FixtureToken {
        async fn get_token(
            &self,
            scopes: &[&str],
            _: Option<TokenRequestOptions<'_>>,
        ) -> azure_core::Result<AccessToken> {
            assert_eq!(scopes, [SCOPE]);
            let endpoint = format!("{}?resource=https%3A%2F%2Fvault.azure.net", self.0);
            let reply: serde_json::Value = Client::new()
                .get(endpoint)
                .header("X-IDENTITY-HEADER", azure_key_vault::PROVISION)
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            let expiry =
                azure_core::time::OffsetDateTime::from_unix_timestamp(4_102_444_800).unwrap();
            Ok(AccessToken::new(
                reply["access_token"].as_str().unwrap().to_owned(),
                expiry,
            ))
        }
    }

    struct AzureFixture {
        vault: AzureVault,
        outward: Outward,
        token: StdArc<FixtureToken>,
        first: String,
        second: String,
    }

    impl AzureFixture {
        async fn resolve(&self, key: &str) -> AzureAuthority {
            let connection =
                VaultConnection::new(&self.vault, key, self.token.clone(), &self.outward)
                    .await
                    .unwrap();
            self.vault
                .discover(
                    connection,
                    Name::new("site").unwrap(),
                    Name::new(key).unwrap(),
                    key,
                )
                .await
                .unwrap()
        }
    }

    impl Fixture for AzureFixture {
        type Authority = AzureAuthority;

        async fn authority(&self) -> Self::Authority {
            self.resolve(&self.first).await
        }

        async fn other_authority(&self) -> Self::Authority {
            self.resolve(&self.second).await
        }
    }

    #[nervix_primitives::test]
    async fn azure_vault_conforms() {
        let scope = format!("azure-{}", Uuid::now_v7().simple());
        let mut environment = DependencyEnvironment::new(scope, ContainerMode::Ephemeral);
        let service = environment.start_azure_key_vault().await.unwrap();
        let fixture = AzureFixture {
            vault: AzureVault {
                endpoint: vault_endpoint(&service.endpoint).unwrap(),
                tenant: Uuid::parse_str(azure_key_vault::TENANT).unwrap(),
                ca_file: Some(service.ca_file.clone()),
                identity: AzureIdentity::ManagedIdentity { client_id: None },
            },
            outward: Outward::new(nervix_dns::DnsConfiguration {
                resolver_configuration: nervix_dns::SYSTEM_RESOLVER_CONFIGURATION.into(),
                hosts_file: nervix_dns::SYSTEM_HOSTS_FILE.into(),
                name_servers: nervix_dns::NameServers::ResolverConfiguration,
            }),
            token: StdArc::new(FixtureToken(service.identity_endpoint.clone())),
            first: service.create_key().await.unwrap(),
            second: service.create_key().await.unwrap(),
        };
        let outcome = run(&fixture).await;
        environment.shutdown().await.unwrap();
        outcome.unwrap();
    }
}
