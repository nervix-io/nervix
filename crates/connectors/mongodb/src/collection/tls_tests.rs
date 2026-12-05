//! Checks of the TLS options a MongoDB client's driver receives and of the private identity file
//! it reads, through the production configuration and client owners.
//!
//! Layer: test harness.
//! - **Owns.** The driver's TLS options a client's files leave in place or replace, the refusals of
//!   files beside `tls=false` and of an incomplete identity, the identity file's lifetime across
//!   the shared client's handles, the causes a failed preparation or a refused CA file keep, and
//!   the executor the client's construction and file cleanup run on.
//! - **Depends on.** The production MongoDB configuration and client owners, the connector
//!   contract's pooled-client host, the node's executor, vocabulary values, the `mongodb` driver's
//!   TLS options, `meticulous`, `rcgen` for a self-signed identity and `tempfile`'s directories.
//! - **Must not know.** Cluster state, resources, a reachable server or graph execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests MongoDB client TLS ownership")
)]

use std::{fs, pin::pin};

use meticulous::ResultExt as _;
use mongodb::options::{ClientOptions, Tls, TlsOptions};
use nervix_connector::{PooledClient, PooledClientHost};
use nervix_execution::{ExecutionConfig, Executor, MemoryClass};
use nervix_models::{ClientConfigEntry, ClientPoolBounds};

use super::MongoDbClient;
use crate::tls_identity::{MongoDbClientOptions, MongoDbTlsError, PreparedMongoDbClient};

fn entry(key: &str, value: impl Into<String>) -> ClientConfigEntry {
    ClientConfigEntry {
        key: key.to_owned(),
        value: value.into(),
    }
}

fn executor() -> Executor {
    Executor::new(ExecutionConfig::default()).assured("default execution configuration is valid")
}

#[nervix_primitives::test]
async fn explicit_ca_preserves_all_other_native_tls_options() {
    let mut tls = TlsOptions::default();
    tls.ca_file_path = Some("url-ca.pem".into());
    tls.cert_key_file_path = Some("url-identity.pem".into());
    tls.allow_invalid_certificates = Some(true);
    let mut options = ClientOptions::default();
    options.tls = Some(Tls::Enabled(tls.clone()));
    options.app_name = Some("Nervix".to_owned());
    let prepared = MongoDbClientOptions::new(options, &[entry("tls_ca_file", "explicit-ca.pem")])
        .assured("a CA override is valid")
        .prepare(&executor())
        .await
        .assured("a CA override needs no identity file");
    tls.ca_file_path = Some("explicit-ca.pem".into());
    assert_eq!(prepared.options.tls, Some(Tls::Enabled(tls)));
    assert_eq!(prepared.options.app_name.as_deref(), Some("Nervix"));
    assert!(prepared.identity.is_none());
}

#[nervix_primitives::test]
async fn native_tls_state_is_preserved_without_explicit_files() {
    for tls in [
        None,
        Some(Tls::Disabled),
        Some(Tls::Enabled(TlsOptions::default())),
    ] {
        let mut options = ClientOptions::default();
        options.tls = tls.clone();
        let prepared = MongoDbClientOptions::new(options, &[])
            .assured("native TLS options are valid")
            .prepare(&executor())
            .await
            .assured("native TLS options need no preparation");
        assert_eq!(prepared.options.tls, tls);
        assert!(prepared.identity.is_none());
    }
}

#[test]
fn explicit_files_require_enabled_tls_and_a_complete_identity() {
    for config in [
        vec![entry("tls_ca_file", "ca.pem")],
        vec![
            entry("tls_cert_file", "cert.pem"),
            entry("tls_key_file", "key.pem"),
        ],
    ] {
        let mut options = ClientOptions::default();
        options.tls = Some(Tls::Disabled);
        let report = match MongoDbClientOptions::new(options, &config) {
            Ok(_) => panic!("explicit files cannot override tls=false"),
            Err(report) => report,
        };
        assert!(matches!(
            report.current_context(),
            MongoDbTlsError::Disabled
        ));
    }
    for config in [
        vec![entry("tls_cert_file", "cert.pem")],
        vec![entry("tls_key_file", "key.pem")],
    ] {
        let report = match MongoDbClientOptions::new(ClientOptions::default(), &config) {
            Ok(_) => panic!("both identity files are required"),
            Err(report) => report,
        };
        assert!(
            report
                .downcast_ref::<nervix_connector::ClientConfigError>()
                .is_some()
        );
    }
}

#[nervix_primitives::test]
async fn combined_identity_lives_until_the_last_shared_client_is_dropped() {
    let executor = executor();
    let directory = tempfile::tempdir().assured("test directory is available");
    let identity = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()])
        .assured("test identity can be generated");
    let certificate = identity.cert.pem();
    let private_key = identity.key_pair.serialize_pem();
    let cert_path = directory.path().join("cert.pem");
    let key_path = directory.path().join("key.pem");
    fs::write(&cert_path, certificate.trim_end()).assured("certificate can be written");
    fs::write(&key_path, &private_key).assured("private key can be written");
    let config = [
        entry("tls_cert_file", cert_path.to_string_lossy()),
        entry("tls_key_file", key_path.to_string_lossy()),
    ];
    let mut native = ClientOptions::default();
    let mut tls = TlsOptions::default();
    tls.allow_invalid_certificates = Some(true);
    native.tls = Some(Tls::Enabled(tls.clone()));
    let prepared = MongoDbClientOptions::new(native, &config)
        .assured("split identity is valid")
        .prepare(&executor)
        .await
        .assured("split identity can be prepared");
    let path = prepared
        .identity
        .as_ref()
        .expect("split identity owns a file")
        .path()
        .to_path_buf();
    tls.cert_key_file_path = Some(path.clone());
    assert_eq!(prepared.options.tls, Some(Tls::Enabled(tls)));
    assert_eq!(
        fs::read_to_string(&path).assured("identity is readable"),
        format!("{}\n{}\n", certificate.trim_end(), private_key)
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        assert_eq!(
            fs::metadata(&path)
                .assured("identity metadata is readable")
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
    }
    let before = executor.ordinary_blocking().submitted;
    let client = MongoDbClient::from_prepared(prepared, &executor)
        .await
        .assured("driver accepts the prepared identity");
    assert_eq!(
        executor.ordinary_blocking().submitted,
        before + 1,
        "the native constructor reads and parses TLS files in one ordinary blocking call"
    );
    let retained = client.clone();
    drop(client);
    assert!(
        path.exists(),
        "a retained client still owns its prepared identity"
    );
    let capacity = executor.memory(MemoryClass::Management).capacity_bytes;
    let held = executor
        .reserve(MemoryClass::Management, capacity)
        .await
        .assured("the test can hold the whole cleanup budget");
    drop(retained);
    assert!(
        path.exists(),
        "the final drop leaves the file for the executor when cleanup cannot start yet"
    );
    let mut cleanup = pin!(executor.wait_for_blocking_cleanups());
    assert!(
        futures_util::poll!(cleanup.as_mut()).is_pending(),
        "node teardown waits while cleanup has no room"
    );
    drop(held);
    cleanup.await;
    assert_eq!(
        executor.ordinary_blocking().submitted,
        before + 2,
        "the final client drop submits one ordinary blocking call to remove the identity"
    );
    assert!(
        !path.exists(),
        "the final client drop removes the private identity"
    );
}

async fn prepare_unusable_identity(executor: &Executor) -> PreparedMongoDbClient {
    let directory = tempfile::tempdir().assured("test directory is available");
    let cert_path = directory.path().join("cert.pem");
    let key_path = directory.path().join("key.pem");
    fs::write(&cert_path, "not a certificate").assured("certificate file can be written");
    fs::write(&key_path, "not a key").assured("key file can be written");
    let config = [
        entry("tls_cert_file", cert_path.to_string_lossy()),
        entry("tls_key_file", key_path.to_string_lossy()),
    ];
    MongoDbClientOptions::new(ClientOptions::default(), &config)
        .assured("both identity paths are set")
        .prepare(executor)
        .await
        .assured("preparing the file copies both parts without parsing")
}

#[nervix_primitives::test]
async fn abandoning_client_preparation_still_removes_its_identity_on_the_executor() {
    let executor = executor();
    let prepared = prepare_unusable_identity(&executor).await;
    let path = prepared
        .identity
        .as_ref()
        .expect("identity file")
        .path()
        .to_path_buf();
    let before = executor.ordinary_blocking().submitted;

    drop(prepared);
    executor.wait_for_blocking_cleanups().await;

    assert_eq!(executor.ordinary_blocking().submitted, before + 1);
    assert!(!path.exists());
}

#[nervix_primitives::test]
async fn refusing_native_tls_still_removes_the_prepared_identity_on_the_executor() {
    let executor = executor();
    let prepared = prepare_unusable_identity(&executor).await;
    let path = prepared
        .identity
        .as_ref()
        .expect("identity file")
        .path()
        .to_path_buf();
    let before = executor.ordinary_blocking().submitted;

    let report = match MongoDbClient::from_prepared(prepared, &executor).await {
        Ok(_) => panic!("the driver should refuse an invalid identity"),
        Err(report) => report,
    };
    assert!(report.downcast_ref::<mongodb::error::Error>().is_some());
    executor.wait_for_blocking_cleanups().await;

    assert_eq!(executor.ordinary_blocking().submitted, before + 2);
    assert!(!path.exists());
}

#[nervix_primitives::test]
async fn identity_preparation_preserves_the_filesystem_cause() {
    let directory = tempfile::tempdir().assured("test directory is available");
    let missing = directory.path().join("missing.pem");
    let config = [
        entry("addr", "mongodb://unresolvable.invalid/events?tls=true"),
        entry("tls_cert_file", missing.to_string_lossy()),
        entry("tls_key_file", missing.to_string_lossy()),
    ];
    let bounds = ClientPoolBounds::new(0, std::num::NonZeroU32::MIN)
        .assured("the minimum does not exceed the maximum");
    let result = MongoDbClient::open(&config, bounds, &executor()).await;
    let report = match result {
        Ok(_) => panic!("a missing certificate cannot be prepared"),
        Err(report) => report,
    };
    assert!(matches!(
        report.current_context(),
        nervix_connector::EmitterOpenError::Initialize { .. }
    ));
    let cause = report
        .downcast_ref::<std::io::Error>()
        .expect("the typed I/O cause is retained");
    assert_eq!(cause.kind(), std::io::ErrorKind::NotFound);
}

#[nervix_primitives::test]
async fn an_explicit_ca_enables_tls_when_the_url_does_not_select_a_mode() {
    let prepared = MongoDbClientOptions::new(
        ClientOptions::default(),
        &[entry("tls_ca_file", "explicit-ca.pem")],
    )
    .assured("an explicit CA enables TLS")
    .prepare(&executor())
    .await
    .assured("a CA-only configuration needs no identity preparation");
    let tls = TlsOptions::builder()
        .ca_file_path(std::path::PathBuf::from("explicit-ca.pem"))
        .build();
    assert_eq!(prepared.options.tls, Some(Tls::Enabled(tls)));
    assert!(prepared.identity.is_none());
}

#[nervix_primitives::test]
async fn native_tls_file_refusal_retains_its_driver_cause_from_its_blocking_call() {
    let executor = executor();
    let directory = tempfile::tempdir().assured("test directory is available");
    let missing = directory.path().join("missing-ca.pem");
    let config = [
        entry("addr", "mongodb://unresolvable.invalid/events?tls=true"),
        entry("tls_ca_file", missing.to_string_lossy()),
    ];
    let bounds = ClientPoolBounds::new(0, std::num::NonZeroU32::MIN)
        .assured("the minimum does not exceed the maximum");
    let result = MongoDbClient::open(&config, bounds, &executor).await;
    let report = match result {
        Ok(_) => panic!("a missing CA cannot initialize native TLS"),
        Err(report) => report,
    };
    assert!(report.downcast_ref::<mongodb::error::Error>().is_some());
    assert!(matches!(
        report.current_context(),
        nervix_connector::EmitterOpenError::InvalidConfiguration { .. }
    ));
    assert_eq!(
        executor.ordinary_blocking().submitted,
        1,
        "CA-only native construction also runs as one ordinary blocking call"
    );
}

#[nervix_primitives::test]
async fn the_client_a_host_opens_runs_its_construction_on_the_executor_the_host_hands_over() {
    let executor = executor();
    let directory = tempfile::tempdir().assured("test directory is available");
    let missing = directory.path().join("missing-ca.pem");
    let config = [
        entry("addr", "mongodb://unresolvable.invalid/events?tls=true"),
        entry("tls_ca_file", missing.to_string_lossy()),
    ];
    let bounds = ClientPoolBounds::new(0, std::num::NonZeroU32::MIN)
        .assured("the minimum does not exceed the maximum");
    let host = PooledClientHost::new(
        None,
        executor.clone(),
        nervix_connector::OutwardTlsPolicy::default(),
    );
    let result = <MongoDbClient as PooledClient>::open(&config, bounds, &host).await;
    let report = match result {
        Ok(_) => panic!("a missing CA cannot initialize native TLS"),
        Err(report) => report,
    };
    assert!(report.downcast_ref::<mongodb::error::Error>().is_some());
    assert!(matches!(
        report.current_context(),
        nervix_connector::EmitterOpenError::InvalidConfiguration { .. }
    ));
    assert_eq!(
        executor.ordinary_blocking().submitted,
        1,
        "the pooled client takes the node's bounded executor from the handle it is opened with"
    );
}
