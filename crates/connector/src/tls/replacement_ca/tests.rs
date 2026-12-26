//! Checks of the TLS client whose CA file replaces its host's trust store.
//!
//! Layer: test harness.
//! - **Owns.** What such a client trusts and when it reads that, which connections share a
//!   configuration, what refuses it, and where its file work runs.
//! - **Depends on.** The TLS fixture of the shared builder's tests, the bounded executor, and a
//!   child process whose environment names its trust store.
//! - **Must not know.** Any connector, or how a connection is dialled.

use std::path::Path;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::ClientConfigEntry;

use super::{
    super::tests::{TlsFixture, entry, tls_reader},
    *,
};

const BOTH_READINGS: [HostTrustReading; 2] =
    [HostTrustReading::AtOpen, HostTrustReading::EachConnection];

/// A client of `entries` under the default policy, whose file work `executor` runs.
async fn open(
    entries: &[ClientConfigEntry],
    reading: HostTrustReading,
    executor: &Executor,
) -> Result<ReplacementCaTls, Report<TlsClientConfigError>> {
    ReplacementCaTls::open(
        tls_reader(entries),
        reading,
        &OutwardTlsPolicy::default(),
        executor,
    )
    .await
}

async fn connection(client: &ReplacementCaTls) -> StdArc<RustlsClientConfig> {
    client
        .connection()
        .await
        .assured("the fixture's trust store yields a configuration")
}

/// The ordinary blocking store jobs submitted to `executor`.
fn file_work(executor: &Executor) -> u64 {
    executor.ordinary_blocking().submitted
}

#[nervix_primitives::test]
async fn a_client_with_a_ca_file_trusts_only_it_in_one_configuration_read_once() {
    let other = TlsFixture::generate();
    for reading in BOTH_READINGS {
        let trusted = TlsFixture::generate();
        let executor = Executor::default();
        let client = open(&[trusted.authority()], reading, &executor)
            .await
            .assured("the fixture's authority file is readable");
        assert_eq!(file_work(&executor), 1, "opening reads the client's files");

        let first = connection(&client).await;
        // The file is read when the client opens, so withdrawing it changes no later connection.
        std::fs::remove_file(trusted.authority_file())
            .assured("the fixture owns its authority file");
        let second = connection(&client).await;

        assert!(StdArc::ptr_eq(&first, &second), "{reading:?}");
        assert_eq!(
            file_work(&executor),
            1,
            "{reading:?}: a connection reads no file"
        );
        trusted
            .dial(first, TlsFixture::NAME)
            .assured("the server's certificate chains to the trusted authority");
        other
            .dial(second, TlsFixture::NAME)
            .expect_err("another authority's certificate is not trusted");
    }
}

#[nervix_primitives::test]
async fn files_that_cannot_be_read_or_used_refuse_the_client_with_their_typed_cause() {
    let directory = tempfile::tempdir().assured("a temporary directory can be created");
    let executor = Executor::default();
    let missing = directory.path().join("missing.pem");
    let certificate = directory.path().join("certificate.pem");
    let key = directory.path().join("key.pem");
    std::fs::write(
        &certificate,
        TlsFixture::generate().server_certificate_pem(),
    )
    .assured("the certificate fixture is writable");
    std::fs::write(&key, TlsFixture::generate().server_key_pem())
        .assured("the key fixture is writable");
    for reading in BOTH_READINGS {
        let error = open(&[entry("tls_ca_file", &missing)], reading, &executor)
            .await
            .expect_err("a missing authority file refuses the client");
        assert!(
            matches!(
                error.current_context(),
                TlsClientConfigError::ReadCaCertificate { path } if *path == missing
            ),
            "{reading:?}: {error:?}"
        );

        // Without a CA file the client trusts its host, and its identity is still read when it
        // opens.
        let error = open(&[entry("tls_cert_file", &missing)], reading, &executor)
            .await
            .expect_err("a certificate without its key refuses the client");
        assert!(
            matches!(
                error.current_context(),
                TlsClientConfigError::ReadClientIdentity
            ),
            "{reading:?}: {error:?}"
        );
        let error = open(
            &[
                entry("tls_cert_file", &certificate),
                entry("tls_key_file", &key),
            ],
            reading,
            &executor,
        )
        .await
        .expect_err("a key of another certificate refuses the client");
        assert!(
            matches!(
                error.current_context(),
                TlsClientConfigError::ConfigureClientCertificate
            ),
            "{reading:?}: {error:?}"
        );
    }
}

#[nervix_primitives::test]
async fn a_client_that_reads_its_host_when_it_opens_connects_without_file_work() {
    let executor = Executor::default();
    let client = open(&[], HostTrustReading::AtOpen, &executor)
        .await
        .assured("a client without files opens");
    assert_eq!(file_work(&executor), 1, "opening reads the host's store");
    let first = connection(&client).await;
    let second = connection(&client).await;
    assert!(StdArc::ptr_eq(&first, &second));
    assert_eq!(file_work(&executor), 1, "a connection reads no file");
}

#[nervix_primitives::test]
async fn a_client_that_reads_its_host_for_each_connection_does_so_on_the_executor() {
    let executor = Executor::default();
    let client = open(&[], HostTrustReading::EachConnection, &executor)
        .await
        .assured("a client without files opens");
    assert_eq!(file_work(&executor), 1);
    connection(&client).await;
    assert_eq!(file_work(&executor), 2);
    connection(&client).await;
    assert_eq!(file_work(&executor), 3);
}

/// Names the check a child process runs, and the directory its trust store and fixtures live in.
const CHILD: &str = "NERVIX_TEST_REPLACEMENT_CA_HOST_TRUST";

/// The file name of the one certificate file the child's trust store names.
const STORE_FILE: &str = "store.pem";

#[nervix_primitives::test]
async fn a_client_without_a_ca_file_trusts_its_host_as_its_reading_finds_it() {
    if std::env::var_os(CHILD).is_some() {
        trust_the_host_as_a_reading_finds_it().await;
        return;
    }
    // The trust store is found through the process environment. Isolate those paths in this one
    // child, never in the test process that runs alongside the other connector tests.
    let directory = tempfile::tempdir().assured("a temporary directory can be created");
    let store = directory.path().join(STORE_FILE);
    let certificates = directory.path().join("certificates");
    std::fs::write(&store, b"").assured("the store fixture is writable");
    std::fs::create_dir(&certificates).assured("the store directory is writable");
    // One file of the store holds no certificate that can be read.
    std::fs::write(
        certificates.join("unreadable.pem"),
        b"-----BEGIN CERTIFICATE-----\n!!!\n-----END CERTIFICATE-----\n",
    )
    .assured("the unreadable fixture is writable");
    let executable = std::env::current_exe().assured("the running test has an executable");
    let mut child = tokio::process::Command::new(executable);
    child
        .args([
            "--exact",
            "tls::replacement_ca::tests::a_client_without_a_ca_file_trusts_its_host_as_its_reading_finds_it",
            "--nocapture",
        ])
        .env(CHILD, directory.path())
        .env("SSL_CERT_FILE", &store)
        .env("SSL_CERT_DIR", &certificates)
        .kill_on_drop(true);
    let output =
        nervix_primitives::time::timeout(std::time::Duration::from_secs(60), child.output())
            .await
            .assured("the isolated check finishes within its supervision bound")
            .assured("the child check starts");
    let reported = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && reported.contains("1 passed"),
        "{reported}{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// The check the child process runs, whose trust store is the file its environment names.
async fn trust_the_host_as_a_reading_finds_it() {
    let directory = std::env::var_os(CHILD).assured("the parent names the store's directory");
    let store = Path::new(&directory).join(STORE_FILE);
    let first = TlsFixture::generate();
    let second = TlsFixture::generate();
    let executor = Executor::default();
    let each_connection = open(&[], HostTrustReading::EachConnection, &executor)
        .await
        .assured("a client without files opens");
    std::fs::write(&store, first.authority_pem()).assured("the store fixture is writable");
    let at_open = open(&[], HostTrustReading::AtOpen, &executor)
        .await
        .assured("a client without files opens");

    let found = connection(&each_connection).await;
    let opened_with = connection(&at_open).await;
    for trusting in [&found, &opened_with] {
        first
            .dial(trusting.clone(), TlsFixture::NAME)
            .assured("what could be read of the store is trusted");
        second
            .dial(trusting.clone(), TlsFixture::NAME)
            .expect_err("an authority outside the store is not trusted");
    }
    let unchanged = connection(&each_connection).await;
    assert!(
        StdArc::ptr_eq(&found, &unchanged),
        "a connection that finds the store unchanged shares the configuration"
    );

    std::fs::write(&store, second.authority_pem()).assured("the store fixture is writable");
    let replaced = connection(&each_connection).await;
    second
        .dial(replaced.clone(), TlsFixture::NAME)
        .assured("an authority added to the store counts from the next connection on");
    first
        .dial(replaced, TlsFixture::NAME)
        .expect_err("an authority withdrawn from the store counts no more");
    let kept = connection(&at_open).await;
    assert!(
        StdArc::ptr_eq(&opened_with, &kept),
        "a client that read the store when it opened keeps what it found"
    );
}
