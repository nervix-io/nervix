//! Outside the layer order: which settings open a client, and what a refused one says.

use super::*;
use crate::test_account::{Settings, TOKEN, TestAccount};

fn opened(
    account: &TestAccount,
    settings: &Settings,
) -> error_stack::Result<SnowflakeClient, ClientError> {
    SnowflakeClient::open(
        &settings.0,
        &account.dns(),
        &OutwardTlsPolicy::default(),
        Executor::default(),
    )
}

#[nervix_primitives::test]
async fn a_client_runs_its_statements_where_its_settings_say() {
    let account = TestAccount::answering(Vec::new()).await;
    let settings = account
        .settings()
        .with("database", "Lab one")
        .with("role", "a\"role");
    let client = opened(&account, &settings).expect("the settings describe a client");
    assert_eq!(
        *client.context,
        StatementContext {
            database: "Lab one".to_owned(),
            schema: "PUBLIC".to_owned(),
            warehouse: "COMPUTE_WH".to_owned(),
            role: "a\"role".to_owned(),
        }
    );
    // The trust root and the windows of HTTP/2 are the settings a client may leave out.
    opened(&account, &settings.without("tls_ca_file")).expect("the rest describes a client");
}

#[nervix_primitives::test]
async fn an_unusable_setting_is_named_without_its_value() {
    let account = TestAccount::answering(Vec::new()).await;
    for key in [
        "endpoint",
        "database",
        "schema",
        "warehouse",
        "role",
        "token_file",
        "timeout_ms",
        "status_interval_ms",
    ] {
        let refused = opened(&account, &account.settings().without(key))
            .err()
            .expect("the setting is required");
        assert_eq!(*refused.current_context(), ClientError::Setting { key });
        assert_eq!(
            format!("{refused:#}"),
            format!(
                "the client's {key} cannot be used: missing {} client config key '{key}'",
                SNOWFLAKE.keyword()
            )
        );
    }
    let absent = account.file("absent-credential");
    let absent = absent.to_string_lossy();
    let refused = opened(
        &account,
        &account.settings().with("token_file", absent.as_ref()),
    )
    .err()
    .expect("the file is absent");
    let shown = format!("{refused:?}\n{refused:#}");
    assert!(shown.contains("token_file"), "{shown}");
    assert!(!shown.contains("absent-credential"), "{shown}");
}

#[nervix_primitives::test]
async fn an_unusable_trust_root_is_described_by_its_setting() {
    let account = TestAccount::answering(Vec::new()).await;
    let missing = account.file("missing-root.pem");
    let settings = account
        .settings()
        .with("tls_ca_file", missing.to_string_lossy());
    let refused = opened(&account, &settings)
        .err()
        .expect("the file is absent");
    assert_eq!(*refused.current_context(), ClientError::Http);
    let described = ClientConfigError::unusable_tls_file(&refused)
        .expect("the report keeps which file is unusable");
    let expected = format!(
        "failed to read TLS CA certificate '{}': ",
        missing.display()
    );
    assert!(described.starts_with(&expected), "{described}");
}

#[nervix_primitives::test]
async fn a_trust_root_is_checked_before_a_client_is_stored() {
    let account = TestAccount::answering(Vec::new()).await;
    let root = account.file("ca.pem");
    let written = std::fs::read_to_string(&root).expect("the account wrote its root");
    validate_client_configuration(&account.settings().0).expect("the file holds a certificate");
    validate_client_configuration(&account.settings().without("tls_ca_file").0)
        .expect("a client may trust the default roots alone");
    // The token file is no certificate, and neither is an empty file.
    for content in ["", TOKEN] {
        std::fs::write(&root, content).expect("the file is writable");
        let refused = validate_client_configuration(&account.settings().0)
            .expect_err("the file holds no certificate");
        assert_eq!(
            refused.current_context().to_string(),
            "client config key 'tls_ca_file' holds no certificate"
        );
    }
    let (damaged, _) = written.split_at(written.len() / 2);
    std::fs::write(&root, damaged).expect("the file is writable");
    let refused =
        validate_client_configuration(&account.settings().0).expect_err("the file is damaged");
    assert_eq!(
        refused.current_context().to_string(),
        "invalid client config key 'tls_ca_file'"
    );
}

#[nervix_primitives::test]
async fn the_token_file_is_checked_before_a_client_is_stored() {
    let account = TestAccount::answering(Vec::new()).await;
    let settings = account.settings();
    validate_client_configuration(&settings.0).expect("the file holds one token");
    for content in ["", "\n", "one line\nanother line\n"] {
        std::fs::write(account.file("pat"), content).expect("the file is writable");
        let refused = validate_client_configuration(&settings.0)
            .expect_err("the file does not hold one token");
        assert_eq!(
            refused.current_context().to_string(),
            "client config key 'token_file' names a file that does not hold one access token: a \
             single line of visible ASCII characters, in at most 8192 bytes"
        );
        assert!(!format!("{refused:?}").contains(TOKEN));
    }
    std::fs::remove_file(account.file("pat")).expect("the file is there");
    let refused = validate_client_configuration(&settings.0).expect_err("the file is gone");
    assert!(
        matches!(
            refused.current_context(),
            OfflineClientConfigError::InvalidKey { key } if *key == "token_file"
        ),
        "{refused:?}"
    );
}

#[nervix_primitives::test]
async fn a_key_pair_client_validates_pkcs8_rsa_key_and_rejects_bad_or_mixed_configs() {
    let account = TestAccount::answering(Vec::new()).await;
    let settings = account.key_pair_settings();
    validate_client_configuration(&settings.0).expect("valid synthetic RSA-2048 key validates");
    opened(&account, &settings).expect("valid key-pair client opens");

    // Mixing token_file with key-pair keys is refused by both validation and open.
    let mixed = settings
        .clone()
        .with("token_file", account.file("pat").to_string_lossy());
    assert!(validate_client_configuration(&mixed.0).is_err());
    assert!(opened(&account, &mixed).is_err());

    // Malformed, encrypted, and PKCS#1 PEMs are refused with NoRsaPrivateKey without leaking bytes.
    for (label, content) in [
        ("empty", &b""[..]),
        (
            "encrypted",
            b"-----BEGIN ENCRYPTED PRIVATE KEY-----\nSECRET_ENC_PAYLOAD\n-----END ENCRYPTED PRIVATE KEY-----\n",
        ),
        (
            "pkcs1",
            b"-----BEGIN RSA PRIVATE KEY-----\nSECRET_PKCS1_PAYLOAD\n-----END RSA PRIVATE KEY-----\n",
        ),
        (
            "corrupt",
            b"-----BEGIN PRIVATE KEY-----\nSECRET_CORRUPT_PAYLOAD\n-----END PRIVATE KEY-----\n",
        ),
    ] {
        std::fs::write(account.file("writer.p8"), content).expect("writable");
        let refused = validate_client_configuration(&settings.0)
            .expect_err("invalid private key must be rejected");
        assert!(
            matches!(
                refused.current_context(),
                OfflineClientConfigError::NoRsaPrivateKey { key, .. } if key == "private_key_file"
            ),
            "{label}: {refused:#}"
        );
        let rendered = format!("{refused:#}\n{refused:?}");
        assert!(!rendered.contains("SECRET_"), "{label}: {rendered}");
    }

    // Missing private key file is refused without leaking path.
    std::fs::remove_file(account.file("writer.p8")).expect("present");
    let refused = validate_client_configuration(&settings.0).expect_err("missing key file");
    assert!(
        matches!(
            refused.current_context(),
            OfflineClientConfigError::InvalidKey { key } if *key == "private_key_file"
        ),
        "{refused:?}"
    );
    let rendered = format!("{refused:#}\n{refused:?}");
    assert!(!rendered.contains("writer.p8"), "{rendered}");
}
