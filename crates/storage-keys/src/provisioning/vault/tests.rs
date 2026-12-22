use std::{os::unix::fs::PermissionsExt as _, path::PathBuf};

use base64::Engine as _;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_dns::{DnsConfiguration, DnsResolver, DnsSettings};
use nervix_tls::OutwardTlsPolicy;
use reqwest::{StatusCode, header::HeaderValue};
use rustls::RootCertStore;

use super::{
    transit::{
        MAX_ANSWER_BYTES, MAX_TOKEN_FILE_BYTES, Operation, TransitClient, TransitError,
        data_key_answer, decrypt_answer, encrypt_answer, read_token,
    },
    *,
};
use crate::{
    DocumentLimits,
    provisioning::{
        config::{ProviderDeclaration, ProvidersConfig, ProvidersConfigError, VaultRefusal},
        wrapped::{
            Association, AuthorityKind, AuthorityRecord, Binding, Member, VaultAlgorithm,
            WrappedMetadata, WrappedMetadataError,
        },
    },
};

const LIMITS: DocumentLimits = DocumentLimits {
    max_document_bytes: 1 << 20,
    max_entries: 1000,
};

fn name(text: &str) -> Name {
    Name::new(text).assured("the test's names follow the name rule")
}

fn path(text: &str) -> VaultPath {
    VaultPath::new(text).assured("the test's mounts are Vault paths")
}

fn namespace(text: &str) -> VaultNamespace {
    VaultNamespace::new(text).assured("the test's namespaces are Vault namespaces")
}

fn record(namespace: Option<&str>) -> AuthorityRecord {
    AuthorityRecord::Vault {
        provider: name("internal-vault"),
        key: name("ledger-a7"),
        namespace: namespace.map(self::namespace),
        mount: path("team/transit"),
        algorithm: VaultAlgorithm::Aes256Gcm96,
    }
}

fn path_refusal(text: &str) -> Option<VaultPathError> {
    match VaultPath::new(text) {
        Ok(_) => None,
        Err(report) => Some(*report.current_context()),
    }
}

#[test]
fn a_vault_path_is_slash_separated_segments_that_are_neither_empty_nor_dots() {
    for valid in [
        "transit",
        "team/transit",
        "a/b/c",
        "transit-prod_1",
        "tränsit",
    ] {
        assert_eq!(path_refusal(valid), None, "{valid:?} is a Vault path");
    }
    for (invalid, refusal) in [
        ("", VaultPathError::Name),
        ("/transit", VaultPathError::EmptySegment),
        ("transit/", VaultPathError::EmptySegment),
        ("team//transit", VaultPathError::EmptySegment),
        (".", VaultPathError::DotSegment),
        ("team/../transit", VaultPathError::DotSegment),
        ("tran\tsit", VaultPathError::Name),
    ] {
        assert_eq!(path_refusal(invalid), Some(refusal), "{invalid:?}");
    }
    assert_eq!(path_refusal(&"a".repeat(256)), Some(VaultPathError::Name));
}

#[test]
fn a_vault_namespace_is_a_vault_path_of_visible_ascii() {
    assert_eq!(namespace("finance/payments").as_str(), "finance/payments");
    for (invalid, refusal) in [
        ("finanzé", VaultNamespaceError::NotVisibleAscii),
        ("fin ance", VaultNamespaceError::NotVisibleAscii),
        ("finance/", VaultNamespaceError::Path),
    ] {
        let refused = VaultNamespace::new(invalid).expect_err("not a namespace");
        assert_eq!(*refused.current_context(), refusal, "{invalid:?}");
    }
}

fn address_refusal(text: &str) -> Option<VaultAddressError> {
    match VaultAddress::parse(text) {
        Ok(_) => None,
        Err(report) => Some(*report.current_context()),
    }
}

#[test]
fn a_vault_address_is_an_https_url_of_a_host_and_port_and_nothing_else() {
    for valid in [
        "https://vault.example:8200",
        "https://vault.example:8200/",
        "https://127.0.0.1:8200",
        "https://[::1]:8200",
        "https://vault.example",
    ] {
        assert_eq!(address_refusal(valid), None, "{valid:?} is a Vault address");
    }
    for (invalid, refusal) in [
        ("http://vault.example:8200", VaultAddressError::NotHttps),
        ("vault.example:8200", VaultAddressError::NotHttps),
        ("not a url", VaultAddressError::NotUrl),
        (
            "https://user:secret@vault.example:8200",
            VaultAddressError::UserInformation,
        ),
        ("https://vault.example:8200/v1", VaultAddressError::Path),
        ("https://vault.example:8200/?x=y", VaultAddressError::Query),
        (
            "https://vault.example:8200/#top",
            VaultAddressError::Fragment,
        ),
    ] {
        assert_eq!(address_refusal(invalid), Some(refusal), "{invalid:?}");
    }
}

fn vault_provider(members: serde_json::Value) -> Result<ProvidersConfig, ProvidersConfigError> {
    let mut provider = serde_json::json!({
        "kind": "vault",
        "address": "https://vault.example:8200",
        "mount": "transit",
        "token_file": "/run/vault-agent/token",
        "ca_file": "/etc/nervix/vault-ca.pem",
    });
    if let (Some(provider), Some(members)) = (provider.as_object_mut(), members.as_object()) {
        for (member, value) in members {
            match value {
                serde_json::Value::Null => provider.remove(member),
                value => provider.insert(member.clone(), value.clone()),
            };
        }
    }
    let text = serde_json::json!({"scope": "acme-prod", "providers": {"internal-vault": provider}});
    ProvidersConfig::parse(text.to_string().as_bytes(), &LIMITS)
}

fn vault_refusal(members: serde_json::Value) -> Option<VaultRefusal> {
    match vault_provider(members) {
        Ok(_) => None,
        Err(report) => match report.current_context() {
            ProvidersConfigError::InvalidVault { refusal, .. } => Some(*refusal),
            other => panic!("refused as {other:?}, not as an invalid Vault provider"),
        },
    }
}

#[test]
fn a_vault_provider_reads_back_its_address_namespace_mount_and_files() {
    let config = vault_provider(serde_json::json!({"namespace": "finance"}))
        .assured("a complete Vault provider is accepted");
    let declared = config
        .providers()
        .get(&name("internal-vault"))
        .verified("the provider was written");
    let ProviderDeclaration::Vault(vault) = declared else {
        panic!("a Vault provider is declared as {declared:?}");
    };
    assert_eq!(
        vault.address.as_url().as_str(),
        "https://vault.example:8200/"
    );
    assert_eq!(
        vault.namespace.as_ref().map(VaultNamespace::as_str),
        Some("finance")
    );
    assert_eq!(vault.mount.as_str(), "transit");
    assert_eq!(vault.token_file, PathBuf::from("/run/vault-agent/token"));
    assert_eq!(vault.ca_file, PathBuf::from("/etc/nervix/vault-ca.pem"));

    let without = vault_provider(serde_json::json!({})).assured("the namespace is optional");
    let Some(ProviderDeclaration::Vault(vault)) = without.providers().get(&name("internal-vault"))
    else {
        panic!("the provider is a Vault provider");
    };
    assert_eq!(vault.namespace, None);
}

#[test]
fn a_vault_provider_with_an_invalid_member_is_refused_by_what_is_wrong_and_quotes_no_address() {
    assert_eq!(
        vault_refusal(serde_json::json!({"address": "http://vault.example:8200"})),
        Some(VaultRefusal::Address(VaultAddressError::NotHttps))
    );
    assert_eq!(
        vault_refusal(serde_json::json!({"mount": "transit/"})),
        Some(VaultRefusal::Mount(VaultPathError::EmptySegment))
    );
    assert_eq!(
        vault_refusal(serde_json::json!({"namespace": "finanzé"})),
        Some(VaultRefusal::Namespace(
            VaultNamespaceError::NotVisibleAscii
        ))
    );
    assert_eq!(
        vault_refusal(serde_json::json!({"token_file": ""})),
        Some(VaultRefusal::EmptyTokenFile)
    );
    assert_eq!(
        vault_refusal(serde_json::json!({"ca_file": ""})),
        Some(VaultRefusal::EmptyCaFile)
    );
    let credential = vault_provider(serde_json::json!({
        "address": "https://operator:hunter2@vault.example:8200"
    }))
    .expect_err("an address with user information is refused");
    let rendered = format!("{credential:?}");
    assert!(!rendered.contains("hunter2"), "{rendered}");
}

#[test]
fn a_vault_provider_refuses_a_missing_mount_a_null_namespace_keys_and_unknown_members() {
    for members in [
        serde_json::json!({"mount": null}),
        serde_json::json!({"token_file": null}),
        serde_json::json!({"keys": {"primary": "ledger-a7"}}),
        serde_json::json!({"proxy": "https://proxy.example"}),
    ] {
        let refused = vault_provider(members.clone()).expect_err("an invalid provider");
        assert!(
            matches!(
                refused.current_context(),
                ProvidersConfigError::Syntax { .. }
            ),
            "{members} was refused as {:?}",
            refused.current_context()
        );
    }
    let text = serde_json::json!({"scope": "acme-prod", "providers": {"internal-vault": {
        "kind": "vault",
        "address": "https://vault.example:8200",
        "namespace": null,
        "mount": "transit",
        "token_file": "/run/vault-agent/token",
        "ca_file": "/etc/nervix/vault-ca.pem",
    }}});
    let refused = ProvidersConfig::parse(text.to_string().as_bytes(), &LIMITS)
        .expect_err("a namespace written as null is refused");
    assert!(matches!(
        refused.current_context(),
        ProvidersConfigError::Syntax { .. }
    ));
}

fn document(record: AuthorityRecord, wrapped: &[u8]) -> WrappedMetadata {
    WrappedMetadata::new(
        Association::new(name("acme-prod"), record),
        WrappedSecret::new(wrapped.to_vec()).assured("a wrapped secret within its bound"),
        Binding::from_bytes([7; 32]),
    )
}

#[test]
fn a_vault_document_names_its_mount_and_namespace_and_reads_back_exactly() {
    let ciphertext = b"vault:v3:9eIOmiG/qxvnqLjkFayLcq4ANiiPFnJMXIoecZXXzNcRonsIHEPaVP1Mw7ds";
    for namespace in [None, Some("finance")] {
        let original = document(record(namespace), ciphertext);
        let encoded = original.encode();
        let json: serde_json::Value =
            serde_json::from_slice(&encoded).assured("a document is JSON");
        assert_eq!(json["authority"]["kind"], "vault");
        assert_eq!(json["authority"]["mount"], "team/transit");
        assert_eq!(json["authority"]["algorithm"], "aes256-gcm96");
        match namespace {
            Some(namespace) => assert_eq!(json["authority"]["namespace"], namespace),
            None => assert!(json["authority"].get("namespace").is_none()),
        }
        let decoded = WrappedMetadata::parse(&encoded).assured("the document reads back");
        assert_eq!(decoded, original);
        assert_eq!(decoded.wrapped().as_bytes(), ciphertext);
    }
}

fn authority_refusal(authority: serde_json::Value) -> WrappedMetadataError {
    let text = serde_json::json!({
        "scope": "acme-prod",
        "authority": authority,
        "wrapped": base64::engine::general_purpose::STANDARD.encode(b"vault:v1:AAAA"),
        "binding": base64::engine::general_purpose::STANDARD.encode([7_u8; 32]),
    });
    WrappedMetadata::parse(text.to_string().as_bytes())
        .expect_err("the authority is refused")
        .current_context()
        .clone()
}

#[test]
fn a_document_authority_names_exactly_the_members_of_its_kind() {
    let vault = serde_json::json!({
        "kind": "vault", "provider": "internal-vault", "key": "ledger-a7",
        "algorithm": "aes256-gcm96",
    });
    assert!(matches!(
        authority_refusal(vault.clone()),
        WrappedMetadataError::MissingMember {
            kind: AuthorityKind::Vault,
            ..
        }
    ));
    for (name, value) in [
        ("tenant", "cdf37f86-f193-4da3-9a9d-24ea52da81c0"),
        (
            "kid",
            "https://contoso.vault.azure.net/keys/ledger/0123456789abcdef0123456789abcdef",
        ),
        (
            "key_arn",
            "arn:aws:kms:eu-central-1:111122223333:key/1234abcd-12ab-34cd-56ef-1234567890ab",
        ),
    ] {
        let mut with_foreign_member = vault.clone();
        with_foreign_member["mount"] = serde_json::json!("transit");
        with_foreign_member[name] = serde_json::json!(value);
        assert_eq!(
            authority_refusal(with_foreign_member),
            WrappedMetadataError::ForeignMember {
                kind: AuthorityKind::Vault,
            }
        );
    }
    let mut bad_mount = vault.clone();
    bad_mount["mount"] = serde_json::json!("team//transit");
    assert_eq!(
        authority_refusal(bad_mount),
        WrappedMetadataError::InvalidResource {
            kind: AuthorityKind::Vault,
            member: Member::Mount,
        }
    );
    let mut other_algorithm = vault;
    other_algorithm["mount"] = serde_json::json!("transit");
    other_algorithm["algorithm"] = serde_json::json!("chacha20-poly1305");
    assert!(matches!(
        authority_refusal(other_algorithm),
        WrappedMetadataError::UnsupportedAlgorithm {
            kind: AuthorityKind::Vault,
            ..
        }
    ));
    let local = serde_json::json!({
        "kind": "local", "provider": "site", "key": "primary", "algorithm": "aes-256-kw",
    });
    let aws_kms = serde_json::json!({
        "kind": "aws_kms", "provider": "site", "key": "primary", "algorithm": "symmetric-default",
        "key_arn": "arn:aws:kms:eu-central-1:111122223333:key/1234abcd-12ab-34cd-56ef-1234567890ab",
    });
    let google = serde_json::json!({
        "kind": "google_cloud_kms", "provider": "acme",
        "key": "projects/acme-prod/locations/europe-west3/keyRings/site/cryptoKeys/primary",
        "algorithm": "google-symmetric-encryption",
    });
    let azure = serde_json::json!({
        "kind": "azure_key_vault", "provider": "contoso", "key": "ledger", "algorithm": "RSA-OAEP-256",
        "tenant": "cdf37f86-f193-4da3-9a9d-24ea52da81c0",
        "kid": "https://contoso.vault.azure.net/keys/ledger/0123456789abcdef0123456789abcdef",
    });
    for (kind, authority) in [
        (AuthorityKind::Local, local),
        (AuthorityKind::AwsKms, aws_kms),
        (AuthorityKind::GoogleCloudKms, google),
        (AuthorityKind::AzureKeyVault, azure),
    ] {
        for name in ["namespace", "mount"] {
            let mut with_vault_member = authority.clone();
            with_vault_member[name] = serde_json::json!("transit");
            assert_eq!(
                authority_refusal(with_vault_member),
                WrappedMetadataError::ForeignMember { kind }
            );
        }
    }
}

#[test]
fn a_vault_document_names_no_key_version() {
    let text = serde_json::json!({
        "scope": "acme-prod",
        "authority": {
            "kind": "vault", "provider": "internal-vault", "key": "ledger-a7",
            "algorithm": "aes256-gcm96", "mount": "transit",
        },
        "wrapped": base64::engine::general_purpose::STANDARD.encode(b"vault:v1:AAAA"),
        "version": "1",
        "binding": base64::engine::general_purpose::STANDARD.encode([7_u8; 32]),
    });
    let refusal = WrappedMetadata::parse(text.to_string().as_bytes())
        .expect_err("Vault keeps its version inside the ciphertext, so a document names none")
        .current_context()
        .clone();
    assert_eq!(
        refusal,
        WrappedMetadataError::UnexpectedVersion {
            kind: AuthorityKind::Vault,
        }
    );
}

#[test]
fn a_vault_record_encodes_every_field_after_the_shared_prefix() {
    let mut expected = vec![2, 14];
    expected.extend_from_slice(b"internal-vault");
    expected.push(9);
    expected.extend_from_slice(b"ledger-a7");
    expected.push(1);
    let mut without = expected.clone();
    without.push(0);
    without.push(12);
    without.extend_from_slice(b"team/transit");
    assert_eq!(record(None).encoded(), without);
    let mut with = expected;
    with.push(1);
    with.push(7);
    with.extend_from_slice(b"finance");
    with.push(12);
    with.extend_from_slice(b"team/transit");
    assert_eq!(record(Some("finance")).encoded(), with);
}

#[test]
fn a_vault_record_names_its_mount_and_namespace() {
    assert_eq!(
        record(None).to_string(),
        r#"key "ledger-a7" of vault provider "internal-vault" at mount "team/transit""#
    );
    assert_eq!(
        record(Some("finance")).to_string(),
        r#"key "ledger-a7" of vault provider "internal-vault" at mount "team/transit" in namespace "finance""#
    );
}

async fn network() -> (DnsResolver, OutwardTlsPolicy) {
    let resolver = DnsResolver::load(DnsConfiguration::system(), DnsSettings::default())
        .await
        .assured("the host's resolver configuration loads");
    (resolver, OutwardTlsPolicy::default())
}

async fn client(namespace: Option<&str>) -> TransitClient {
    let address = VaultAddress::parse("https://vault.example:8200").assured("a valid address");
    let namespace = namespace.map(self::namespace);
    TransitClient::new(
        &address,
        namespace.as_ref(),
        PathBuf::from("/run/vault-agent/token"),
        RootCertStore::empty(),
        &network().await,
    )
    .assured("the client builds")
}

#[nervix_primitives::test]
async fn a_request_carries_its_operation_mount_and_key_in_the_path_and_its_token_in_a_secret_header()
 {
    let token = {
        let mut token = HeaderValue::from_static("hvs.test-token");
        token.set_sensitive(true);
        token
    };
    for namespace in [None, Some("finance/payments")] {
        let client = client(namespace).await;
        for (operation, path) in [
            (
                Operation::DataKey,
                "/v1/team/transit/datakey/plaintext/ledger%20a7",
            ),
            (Operation::Encrypt, "/v1/team/transit/encrypt/ledger%20a7"),
            (Operation::Decrypt, "/v1/team/transit/decrypt/ledger%20a7"),
        ] {
            let request = client
                .request(
                    operation,
                    &self::path("team/transit"),
                    &name("ledger a7"),
                    token.clone(),
                    reqwest::Body::from(r#"{"bits":256}"#),
                )
                .assured("the request builds");
            assert_eq!(request.method(), reqwest::Method::POST);
            assert_eq!(request.url().host_str(), Some("vault.example"));
            assert_eq!(request.url().port(), Some(8200));
            assert_eq!(request.url().path(), path);
            let headers = request.headers();
            let sent_token = headers.get("x-vault-token").verified("the token is sent");
            assert_eq!(sent_token, "hvs.test-token");
            assert!(sent_token.is_sensitive(), "the token is marked sensitive");
            assert_eq!(
                headers
                    .get("x-vault-namespace")
                    .map(|value| value.to_str().assured("ASCII")),
                namespace
            );
            assert_eq!(
                headers.get(reqwest::header::CONTENT_TYPE),
                Some(&HeaderValue::from_static("application/json"))
            );
            assert_eq!(
                request.body().and_then(reqwest::Body::as_bytes),
                Some(&br#"{"bits":256}"#[..])
            );
        }
    }
}

fn answer(data: serde_json::Value) -> Vec<u8> {
    serde_json::json!({
        "request_id": "fe210cad-0178-7cbe-0263-21100bace354",
        "lease_id": "",
        "renewable": false,
        "lease_duration": 0,
        "data": data,
        "wrap_info": null,
        "warnings": ["Endpoint ignored these unrecognized parameters: [nonsense]"],
        "auth": null,
        "mount_type": "transit",
    })
    .to_string()
    .into_bytes()
}

fn base64(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

#[test]
fn a_served_answer_gives_back_the_exact_secret_and_the_whole_ciphertext() {
    let secret = [0x5a_u8; 32];
    let ciphertext = "vault:v12:gBB04/EVyzX1iXWcR4HOuWz0a5+b0HnZB6wm2xnnY0hAHzuxf3hyYGtD";
    let generated = data_key_answer(
        StatusCode::OK,
        &answer(serde_json::json!({
            "plaintext": base64(&secret),
            "ciphertext": ciphertext,
            "key_version": 12,
        })),
    )
    .assured("a data key answer reads");
    assert_eq!(generated.secret.expose(), &secret);
    assert_eq!(generated.wrapped.as_bytes(), ciphertext.as_bytes());

    let wrapped = encrypt_answer(
        StatusCode::OK,
        &answer(serde_json::json!({"ciphertext": ciphertext, "key_version": 12})),
    )
    .assured("an encrypt answer reads");
    assert_eq!(wrapped.as_bytes(), ciphertext.as_bytes());

    let opened = decrypt_answer(
        StatusCode::OK,
        &answer(serde_json::json!({"plaintext": base64(&secret)})),
    )
    .assured("a decrypt answer reads");
    assert_eq!(opened.expose(), &secret);
}

fn refusal_of(status: StatusCode, body: &[u8]) -> (TransitError, String) {
    let report = decrypt_answer(status, body).expect_err("the answer is refused");
    (*report.current_context(), format!("{report:?}"))
}

#[test]
fn a_refused_answer_is_classified_by_its_status_and_keeps_vaults_words() {
    let body = br#"{"errors":["cipher: message authentication failed"]}"#;
    let report = decrypt_answer(StatusCode::BAD_REQUEST, body).expect_err("a refused answer");
    assert_eq!(
        *report.current_context(),
        TransitError::Refused {
            status: StatusCode::BAD_REQUEST
        }
    );
    let rendered = format!("{report:#}");
    assert!(
        rendered.ends_with(r#"Vault answered ["cipher: message authentication failed"]"#),
        "the operator reads Vault's own words at the end: {rendered}"
    );
    for (status, expected) in [
        (StatusCode::FORBIDDEN, TransitError::Denied),
        (StatusCode::NOT_FOUND, TransitError::NotFound),
        (
            StatusCode::TOO_MANY_REQUESTS,
            TransitError::Unavailable {
                status: StatusCode::TOO_MANY_REQUESTS,
            },
        ),
        (
            StatusCode::SERVICE_UNAVAILABLE,
            TransitError::Unavailable {
                status: StatusCode::SERVICE_UNAVAILABLE,
            },
        ),
        (
            StatusCode::TEMPORARY_REDIRECT,
            TransitError::Unexpected {
                status: StatusCode::TEMPORARY_REDIRECT,
            },
        ),
        (
            StatusCode::NO_CONTENT,
            TransitError::Unexpected {
                status: StatusCode::NO_CONTENT,
            },
        ),
    ] {
        assert_eq!(refusal_of(status, b"").0, expected, "{status}");
    }
}

#[test]
fn a_malformed_answer_is_refused_without_showing_its_plaintext() {
    let secret_text = base64(&[0x42; 32]);
    for body in [
        answer(serde_json::json!({"plaintext": 7})),
        answer(serde_json::json!({"plaintext": [secret_text.clone()]})),
        format!(r#"{{"data":{{"plaintext":"{secret_text}""#).into_bytes(),
        b"not json".to_vec(),
    ] {
        let (error, rendered) = refusal_of(StatusCode::OK, &body);
        assert_eq!(error, TransitError::Malformed);
        assert!(!rendered.contains(&secret_text), "{rendered}");
    }
    let short = answer(serde_json::json!({"plaintext": base64(&[0x42; 31])}));
    assert_eq!(
        refusal_of(StatusCode::OK, &short).0,
        TransitError::Plaintext
    );
    let not_base64 = answer(serde_json::json!({"plaintext": "zq7!x9#k2@w4^v8&p1"}));
    let (error, rendered) = refusal_of(StatusCode::OK, &not_base64);
    assert_eq!(error, TransitError::Plaintext);
    assert!(!rendered.contains("zq7!x9#k2@w4^v8&p1"), "{rendered}");
}

#[test]
fn a_ciphertext_outside_a_wrapped_secrets_bound_is_malformed() {
    for ciphertext in [String::new(), "v".repeat(8 * 1024 + 1)] {
        let refused = encrypt_answer(
            StatusCode::OK,
            &answer(serde_json::json!({"ciphertext": ciphertext})),
        )
        .expect_err("a ciphertext outside the bound is refused");
        assert_eq!(*refused.current_context(), TransitError::Malformed);
    }
    let largest = "v".repeat(8 * 1024);
    let wrapped = encrypt_answer(
        StatusCode::OK,
        &answer(serde_json::json!({"ciphertext": largest})),
    )
    .assured("the longest ciphertext a document holds is accepted");
    assert_eq!(wrapped.as_bytes().len(), 8 * 1024);
    assert!(usize::try_from(MAX_ANSWER_BYTES).assured("fits") > 2 * 8 * 1024);
}

fn token_class(result: Result<HeaderValue, TransitError>) -> Option<Unavailability> {
    match result {
        Ok(_) => None,
        Err(report) => match *report.current_context() {
            TransitError::Token { class } => Some(class),
            other => panic!("the token file was refused as {other:?}"),
        },
    }
}

#[nervix_primitives::test]
async fn a_token_file_gives_its_token_without_one_line_ending_and_marked_sensitive() {
    let directory = tempfile::tempdir().assured("a temporary directory");
    let file = directory.path().join("token");
    for (contents, token) in [
        ("hvs.CAESIJ\n", "hvs.CAESIJ"),
        ("hvs.CAESIJ\r\n", "hvs.CAESIJ"),
        ("hvs.CAESIJ", "hvs.CAESIJ"),
    ] {
        std::fs::write(&file, contents).assured("writable");
        let value = read_token(&file).await.assured("the token reads");
        assert_eq!(value, token);
        assert!(value.is_sensitive());
    }
    for contents in [
        String::new(),
        "\n".to_owned(),
        "hvs.a b\n".to_owned(),
        "hvs.\u{7f}".to_owned(),
    ] {
        std::fs::write(&file, &contents).assured("writable");
        assert_eq!(
            token_class(read_token(&file).await),
            Some(Unavailability::InvalidMaterial),
            "{contents:?}"
        );
    }
    std::fs::write(&file, "h".repeat(MAX_TOKEN_FILE_BYTES)).assured("writable");
    assert_eq!(token_class(read_token(&file).await), None);
    std::fs::write(&file, "h".repeat(MAX_TOKEN_FILE_BYTES + 1)).assured("writable");
    assert_eq!(
        token_class(read_token(&file).await),
        Some(Unavailability::InvalidMaterial)
    );
    assert_eq!(
        token_class(read_token(&directory.path().join("absent")).await),
        Some(Unavailability::SourceUnreachable)
    );
    assert_eq!(
        token_class(read_token(directory.path()).await),
        Some(Unavailability::SourceUnreachable),
        "a directory opens but does not read"
    );
    std::fs::write(&file, "hvs.CAESIJ").assured("writable");
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o000)).assured("chmod");
    if std::fs::read(&file).is_err() {
        assert_eq!(
            token_class(read_token(&file).await),
            Some(Unavailability::AccessDenied)
        );
    }
}

fn certificate_pem() -> String {
    let key = rcgen::KeyPair::generate().assured("the key generator has entropy");
    let mut authority =
        rcgen::CertificateParams::new(Vec::new()).assured("a certificate without names");
    authority.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    authority
        .self_signed(&key)
        .assured("an authority signs its own certificate")
        .pem()
}

fn declaration(ca_file: PathBuf) -> VaultDeclaration {
    VaultDeclaration {
        address: VaultAddress::parse("https://vault.example:8200").assured("a valid address"),
        namespace: None,
        mount: path("transit"),
        token_file: PathBuf::from("/run/vault-agent/token"),
        ca_file,
    }
}

fn setup_class(result: &Result<VaultAuthority, VaultSetupError>) -> Option<Unavailability> {
    match result {
        Ok(_) => None,
        Err(report) => match report.current_context() {
            VaultSetupError::Trust { class, .. } => Some(*class),
            other => panic!("the setup was refused as {other:?}"),
        },
    }
}

#[nervix_primitives::test]
async fn a_vault_key_trusts_only_the_pem_certificates_its_ca_file_holds() {
    let directory = tempfile::tempdir().assured("a temporary directory");
    let ca_file = directory.path().join("ca.pem");
    let outward = Outward::new(DnsConfiguration::system());
    std::fs::write(
        &ca_file,
        format!("{}{}", certificate_pem(), certificate_pem()),
    )
    .assured("writable");
    let prepared = VaultAuthority::prepare(
        name("internal-vault"),
        name("ledger-a7"),
        &declaration(ca_file.clone()),
        &outward,
    )
    .await;
    assert_eq!(setup_class(&prepared), None);
    let authority = prepared.assured("checked just above");
    assert_eq!(
        authority.record(),
        AuthorityRecord::Vault {
            provider: name("internal-vault"),
            key: name("ledger-a7"),
            namespace: None,
            mount: path("transit"),
            algorithm: VaultAlgorithm::Aes256Gcm96,
        }
    );
    let oversized = format!(
        "{}{}",
        certificate_pem(),
        "#".repeat(usize::try_from(MAX_CA_FILE_BYTES).assured("a mebibyte fits a usize"))
    );
    for contents in [
        "",
        "not a certificate\n",
        "-----BEGIN CERTIFICATE-----\n!!!!\n-----END CERTIFICATE-----\n",
        "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
        &oversized,
    ] {
        std::fs::write(&ca_file, contents).assured("writable");
        let prepared = VaultAuthority::prepare(
            name("v"),
            name("k"),
            &declaration(ca_file.clone()),
            &outward,
        )
        .await;
        assert_eq!(
            setup_class(&prepared),
            Some(Unavailability::InvalidMaterial)
        );
    }
    let absent = directory.path().join("absent.pem");
    let prepared =
        VaultAuthority::prepare(name("v"), name("k"), &declaration(absent), &outward).await;
    assert_eq!(
        setup_class(&prepared),
        Some(Unavailability::SourceUnreachable)
    );
}

/// A CA file that lost its line breaks, or that is another file such as the private key, is refused by
/// the kind of its damage, and no rendering of the refusal shows what the file holds.
#[nervix_primitives::test]
async fn a_damaged_ca_file_is_refused_by_its_damage_and_never_shown() {
    const HELD: &str = "MadeUpKeyNobodyMayRead";
    let held_numbers = format!("{:?}", HELD.as_bytes());
    let held_numbers = held_numbers.trim_matches(['[', ']']);
    let directory = tempfile::tempdir().assured("a temporary directory");
    let ca_file = directory.path().join("ca.pem");
    let outward = Outward::new(DnsConfiguration::system());
    for (contents, damage) in [
        (
            format!("-----BEGIN PRIVATE KEY-----{HELD}-----END PRIVATE KEY-----"),
            "the file has a PEM section without an end",
        ),
        (
            format!("-----BEGIN PRIVATE KEY-----{HELD}-----END PRIVATE KEY----"),
            "the file has a PEM section with a malformed start",
        ),
        (HELD.to_string(), "the file holds no PEM certificate"),
    ] {
        std::fs::write(&ca_file, contents).assured("writable");
        let prepared = VaultAuthority::prepare(
            name("v"),
            name("k"),
            &declaration(ca_file.clone()),
            &outward,
        )
        .await;
        let Err(report) = prepared else {
            panic!("a CA file that {damage} must fail the setup");
        };
        let chain = format!("{report:#}");
        assert!(
            chain.ends_with(damage),
            "{chain} does not end with {damage}"
        );
        for shown in [chain, format!("{report}"), format!("{report:?}")] {
            assert!(!shown.contains(HELD), "{shown}");
            assert!(!shown.contains(held_numbers), "{shown}");
        }
    }
}

#[test]
fn every_transit_refusal_has_the_class_the_authority_contract_reports() {
    let status = StatusCode::BAD_REQUEST;
    for (error, class) in [
        (
            TransitError::Token {
                class: Unavailability::AccessDenied,
            },
            Unavailability::AccessDenied,
        ),
        (TransitError::Unreachable, Unavailability::SourceUnreachable),
        (
            TransitError::Unavailable {
                status: StatusCode::SERVICE_UNAVAILABLE,
            },
            Unavailability::SourceUnreachable,
        ),
        (
            TransitError::Unexpected {
                status: StatusCode::TEMPORARY_REDIRECT,
            },
            Unavailability::SourceUnreachable,
        ),
        (TransitError::Denied, Unavailability::AccessDenied),
        (TransitError::NotFound, Unavailability::NotConfigured),
        (
            TransitError::Refused { status },
            Unavailability::NotConfigured,
        ),
        (TransitError::Malformed, Unavailability::InvalidMaterial),
        (TransitError::TooLarge, Unavailability::InvalidMaterial),
        (TransitError::Plaintext, Unavailability::InvalidMaterial),
    ] {
        assert_eq!(
            *writing(error_stack::Report::new(error)).current_context(),
            AuthorityError::Unavailable { class },
            "{error:?}"
        );
    }
    for error in [TransitError::Refused { status }, TransitError::Plaintext] {
        assert_eq!(
            *opening(error_stack::Report::new(error)).current_context(),
            AuthorityError::DidNotOpen,
            "{error:?}"
        );
    }
    assert_eq!(
        *opening(error_stack::Report::new(TransitError::Denied)).current_context(),
        AuthorityError::Unavailable {
            class: Unavailability::AccessDenied
        }
    );
}

#[nervix_primitives::test]
async fn a_wrapped_secret_that_is_not_text_does_not_reach_vault() {
    let directory = tempfile::tempdir().assured("a temporary directory");
    let ca_file = directory.path().join("ca.pem");
    std::fs::write(&ca_file, certificate_pem()).assured("writable");
    let outward = Outward::new(DnsConfiguration::system());
    let authority = VaultAuthority::prepare(
        name("internal-vault"),
        name("ledger-a7"),
        &declaration(ca_file),
        &outward,
    )
    .await
    .assured("a Vault key with a valid CA file is prepared");
    let association = Association::new(name("acme-prod"), authority.record());
    let wrapped = WrappedSecret::new(vec![0xff, 0xfe, 0x00]).assured("within the bound");
    let refused = authority
        .unwrap(&wrapped, &association)
        .await
        .expect_err("bytes that are not UTF-8 are not a Transit ciphertext");
    assert_eq!(
        *refused.current_context(),
        AuthorityError::MalformedWrappedSecret { length: 3 }
    );
}
