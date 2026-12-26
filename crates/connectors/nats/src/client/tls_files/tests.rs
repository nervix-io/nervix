//! What a NATS client reports once its driver refused the TLS files it reads itself.
//!
//! Layer: test harness.
//! - **Owns.** The failed connection of an emitter's and of an ingestor's client whose TLS file is
//!   damaged, cannot be read or is refused for another reason, and of a client whose host has a
//!   trust store that cannot be read whole.
//! - **Depends on.** Both owners of a NATS connection, the scripted server they connect to, private
//!   key files a copy mistake damaged and `async-nats`' connection failure.
//! - **Must not know.** How the driver or the connector contract reads a file.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "tests what a NATS client reports about its TLS files"
    )
)]

use std::{
    fs, io,
    path::{Path, PathBuf},
    time::Duration,
};

use async_nats::ConnectError;
use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    ClientReceiveStop, EmitterOpenError, IngestorConnector as _, ParsedRetryPolicy,
};
use nervix_connector_fake::DamagedKeyFile;
use nervix_execution::Executor;
use nervix_models::ClientConfigEntry;
use nervix_primitives::{sync::mpsc, time::timeout};
use tempfile::TempDir;

use crate::{
    answer::NatsRefusals,
    subject::{
        NatsSubjectEmitter, NatsSubjectIngestor, NatsSubjectIngestorError, NatsSubjectIngestorPlan,
        NatsSubscriptionCapacity, PENDING_LOSS_SIGNALS, scripted_server::ScriptedServer,
    },
};

/// How long a check waits for a refused client to end its connection.
const CHECK_BOUND: Duration = Duration::from_secs(30);

/// A file a client names.
#[derive(Clone, Copy)]
struct NamedFile {
    key: &'static str,
    /// What a report calls the file.
    label: &'static str,
    /// A content the driver takes. It asks no certificate of a CA file, and it reads the identity
    /// before it uses any of it.
    usable: &'static str,
}

const AUTHORITY: NamedFile = NamedFile {
    key: "tls_ca_file",
    label: "TLS CA certificate",
    usable: "no section is written here\n",
};
const CERTIFICATE: NamedFile = NamedFile {
    key: "tls_cert_file",
    label: "TLS certificate",
    usable: "-----BEGIN CERTIFICATE-----\nAQ==\n-----END CERTIFICATE-----\n",
};
const PRIVATE_KEY: NamedFile = NamedFile {
    key: "tls_key_file",
    label: "TLS private key",
    usable: "-----BEGIN PRIVATE KEY-----\nAw==\n-----END PRIVATE KEY-----\n",
};
const NAMED: [NamedFile; 3] = [AUTHORITY, CERTIFICATE, PRIVATE_KEY];

/// A server that asks for TLS, and the files of the clients that connect to it.
struct Fixture {
    server: ScriptedServer,
    files: TempDir,
}

impl Fixture {
    async fn start() -> Self {
        let files = tempfile::tempdir().assured("a temporary directory can be created");
        for named in NAMED {
            fs::write(files.path().join(named.key), named.usable)
                .assured("the usable fixture is writable");
        }
        Self {
            server: ScriptedServer::start().await,
            files,
        }
    }

    /// The path of a file beside the usable ones that holds `content`.
    fn beside(&self, content: &str) -> PathBuf {
        let file = self.files.path().join("beside.pem");
        fs::write(&file, content).assured("the fixture is writable");
        file
    }

    /// The entries of a client that connects to the server over TLS and names no file.
    fn client(&self) -> Vec<ClientConfigEntry> {
        let addr = self.server.addr().replace("nats://", "tls://");
        vec![entry("addr", &addr), entry("max_message_size", "1048576")]
    }

    /// The entries of a client whose files are the usable ones, except that `named` is `file`.
    fn client_with(&self, named: NamedFile, file: &Path) -> Vec<ClientConfigEntry> {
        let mut client = self.client();
        for usable in NAMED {
            let path = if usable.key == named.key {
                file.to_path_buf()
            } else {
                self.files.path().join(usable.key)
            };
            let path = path.to_str().assured("a temporary path is UTF-8");
            client.push(entry(usable.key, path));
        }
        client
    }

    /// How the client of an emitter with the entries `client` fails to connect.
    async fn emitter_failure(
        &self,
        client: &[ClientConfigEntry],
        executor: &Executor,
    ) -> Report<EmitterOpenError> {
        let retry_policy = ParsedRetryPolicy {
            backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(1),
        };
        let (refusals, _refused) = NatsRefusals::channel(
            nervix_models::EmitterEntityCapabilities::external_outcomes_of(
                NatsSubjectEmitter::KIND,
            ),
        );
        let prepared = NatsSubjectEmitter::prepare_client(
            executor,
            client,
            retry_policy,
            refusals,
            ClientReceiveStop::default(),
        )
        .await
        .assured("the client's entries are complete");
        let (_, connected) = timeout(CHECK_BOUND, async {
            futures_util::join!(
                self.server.announce(1024 * 1024),
                NatsSubjectEmitter::connect_client(&prepared)
            )
        })
        .await
        .assured("a refused client ends its connection within the check bound");
        match connected {
            Ok(_) => panic!("the driver refuses the client's TLS files"),
            Err(failure) => failure,
        }
    }

    /// How the client of an ingestor with the entries `client` fails to connect.
    async fn ingestor_failure(
        &self,
        client: &[ClientConfigEntry],
        executor: &Executor,
    ) -> Report<NatsSubjectIngestorError> {
        let (lost, _connection_lost) = mpsc::channel(PENDING_LOSS_SIGNALS);
        let (refusals, _refused) = NatsRefusals::channel(
            nervix_models::IngestorEntityCapabilities::external_outcomes_of(
                NatsSubjectIngestor::KIND,
            ),
        );
        let (_, connected) = timeout(CHECK_BOUND, async {
            futures_util::join!(
                self.server.announce(1024 * 1024),
                NatsSubjectIngestorPlan::client_from_config(
                    executor,
                    client,
                    lost,
                    refusals,
                    NatsSubscriptionCapacity::Driver,
                    ClientReceiveStop::default(),
                )
            )
        })
        .await
        .assured("a refused client ends its connection within the check bound");
        match connected {
            Ok(_) => panic!("the driver refuses the client's TLS files"),
            Err(failure) => failure,
        }
    }
}

fn entry(key: &str, value: &str) -> ClientConfigEntry {
    ClientConfigEntry {
        key: key.to_string(),
        value: value.to_string(),
    }
}

#[nervix_primitives::test]
async fn a_damaged_tls_file_is_named_with_its_damage_and_never_shown() {
    let executor = Executor::default();
    let fixture = Fixture::start().await;
    for damaged in DamagedKeyFile::ALL {
        let file = fixture.beside(&damaged.content());
        for named in NAMED {
            let client = fixture.client_with(named, &file);
            let refused = format!("{} '{}' {}", named.label, file.display(), damaged.damage());

            let emitter = fixture.emitter_failure(&client, &executor).await;
            damaged.assert_withheld_by(&emitter);
            assert_eq!(
                format!("{emitter:#}"),
                format!("failed to initialize NATS emitter: {refused}")
            );

            let ingestor = fixture.ingestor_failure(&client, &executor).await;
            damaged.assert_withheld_by(&ingestor);
            assert_eq!(
                format!("{ingestor:#}"),
                format!("failed to connect NATS client: {refused}")
            );
        }
    }
}

/// The driver passes on why a file could not be opened, and not which one.
#[nervix_primitives::test]
async fn a_tls_file_that_cannot_be_read_is_named_with_the_filesystems_reason() {
    let executor = Executor::default();
    let fixture = Fixture::start().await;
    let missing = fixture.files.path().join("missing.pem");
    for named in NAMED {
        let client = fixture.client_with(named, &missing);
        let unread = format!("failed to read {} '{}': ", named.label, missing.display());
        let emitter = fixture.emitter_failure(&client, &executor).await;
        let ingestor = fixture.ingestor_failure(&client, &executor).await;
        for (shown, cause) in [
            (format!("{emitter:#}"), emitter.downcast_ref::<io::Error>()),
            (
                format!("{ingestor:#}"),
                ingestor.downcast_ref::<io::Error>(),
            ),
        ] {
            assert!(shown.contains(&unread), "{shown} does not say {unread}");
            let cause = cause.assured("the filesystem's error stays typed beneath the file");
            assert_eq!(cause.kind(), io::ErrorKind::NotFound);
        }
    }
}

/// A certificate that is no trust anchor is refused by a reason that repeats none of it, so the
/// driver's own error stays, and the node looks at no file.
#[nervix_primitives::test]
async fn a_refusal_that_repeats_no_file_keeps_the_drivers_error() {
    let executor = Executor::default();
    let fixture = Fixture::start().await;
    let no_trust_anchor = fixture.beside(CERTIFICATE.usable);
    let client = fixture.client_with(AUTHORITY, &no_trust_anchor);
    let emitter = fixture.emitter_failure(&client, &executor).await;
    let ingestor = fixture.ingestor_failure(&client, &executor).await;
    for driver in [
        emitter.downcast_ref::<ConnectError>(),
        ingestor.downcast_ref::<ConnectError>(),
    ] {
        let driver = driver.assured("the driver's error stays the failure's cause");
        let shown = driver.to_string();
        assert!(
            shown.starts_with("TLS error: could not load certs: "),
            "{shown}"
        );
    }
    assert_eq!(executor.ordinary_blocking().submitted, 0);
}

/// Names the check a child process runs, and the missing file its trust store names.
const CHILD: &str = "NERVIX_TEST_NATS_HOST_TRUST";

/// A client that names no CA file trusts its host, and the driver takes no trust store it cannot
/// read whole. Its refusal repeats what a damaged file of the store holds.
#[nervix_primitives::test]
async fn a_host_trust_store_that_cannot_be_read_whole_is_described_and_never_shown() {
    if let Some(missing) = std::env::var_os(CHILD) {
        refuse_the_host_trust_store(Path::new(&missing)).await;
        return;
    }
    // The trust store is found through the process environment. Isolate those paths in this one
    // child, never in the test process that runs alongside the other connector tests.
    let directory = tempfile::tempdir().assured("a temporary directory can be created");
    let missing = directory.path().join("missing.pem");
    let certificates = directory.path().join("certificates");
    fs::create_dir(&certificates).assured("the store directory is writable");
    for damaged in DamagedKeyFile::ALL {
        fs::write(
            certificates.join(format!("{damaged:?}.pem")),
            damaged.content(),
        )
        .assured("the damaged fixture is writable");
    }
    let executable = std::env::current_exe().assured("the running test has an executable");
    let mut child = tokio::process::Command::new(executable);
    child
        .args([
            "--exact",
            "client::tls_files::tests::a_host_trust_store_that_cannot_be_read_whole_is_described_and_never_shown",
            "--nocapture",
        ])
        .env(CHILD, &missing)
        .env("SSL_CERT_FILE", &missing)
        .env("SSL_CERT_DIR", &certificates)
        .kill_on_drop(true);
    let output = timeout(Duration::from_secs(60), child.output())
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

/// The check the child process runs, whose trust store names the `missing` file and a directory of
/// damaged ones.
async fn refuse_the_host_trust_store(missing: &Path) {
    let executor = Executor::default();
    let fixture = Fixture::start().await;
    let client = fixture.client();
    let emitter = fixture.emitter_failure(&client, &executor).await;
    let ingestor = fixture.ingestor_failure(&client, &executor).await;
    let missing = missing.display().to_string();
    for damaged in DamagedKeyFile::ALL {
        damaged.assert_withheld_by(&emitter);
        damaged.assert_withheld_by(&ingestor);
        for shown in [format!("{emitter:#}"), format!("{ingestor:#}")] {
            for described in [
                "failed to read the host's TLS trust store: ",
                &missing,
                &format!("a file of it {}", damaged.damage()),
            ] {
                assert!(
                    shown.contains(described),
                    "{shown} does not say {described}"
                );
            }
        }
    }
}
