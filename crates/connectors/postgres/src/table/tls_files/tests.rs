//! What a Postgres pool reports once its driver refused the TLS files it reads itself.
//!
//! Layer: test harness.
//! - **Owns.** The failed opening of a pool, and the failed checkout of an open one, whose TLS file
//!   is damaged, what the driver itself logs of such a file, and which files its options name.
//! - **Depends on.** The pool and its connection options, a loopback server that agrees to TLS and
//!   goes no further, private key files a copy mistake damaged and the driver's errors.
//! - **Must not know.** How the driver or the connector contract reads a file.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "tests what a Postgres pool reports about its TLS files"
    )
)]

use std::{fs, io, net::SocketAddr, num::NonZeroU32, path::Path, time::Duration};

use nervix_connector::OutwardTlsPolicy;
use nervix_connector_fake::DamagedKeyFile;
use nervix_models::{ClientConfigEntry, ClientPoolBounds};
use nervix_primitives::{
    net::TcpListener,
    sync::mpsc,
    task::{AbortOnDropHandle, consume_budget, spawn},
    time::timeout,
};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

use super::{super::*, *};

/// How long a check waits for a refused pool to give its connection up.
const CHECK_BOUND: Duration = Duration::from_secs(30);

/// A file a client names.
#[derive(Clone, Copy)]
struct NamedFile {
    key: &'static str,
    /// The option of an address that names the same file.
    option: &'static str,
    /// What a report calls the file.
    label: &'static str,
    /// A content the driver reads without a complaint. It asks no certificate of a CA file, and it
    /// reads the identity before it uses any of it.
    usable: &'static str,
}

const AUTHORITY: NamedFile = NamedFile {
    key: "tls_ca_file",
    option: "sslrootcert",
    label: "TLS CA certificate",
    usable: "no section is written here\n",
};
const CERTIFICATE: NamedFile = NamedFile {
    key: "tls_cert_file",
    option: "sslcert",
    label: "TLS certificate",
    usable: "-----BEGIN CERTIFICATE-----\nAQ==\n-----END CERTIFICATE-----\n",
};
const PRIVATE_KEY: NamedFile = NamedFile {
    key: "tls_key_file",
    option: "sslkey",
    label: "TLS private key",
    usable: "-----BEGIN PRIVATE KEY-----\nAw==\n-----END PRIVATE KEY-----\n",
};
const NAMED: [NamedFile; 3] = [PRIVATE_KEY, CERTIFICATE, AUTHORITY];

/// A server that agrees to TLS, and the files of the pools that connect to it.
struct Fixture {
    address: SocketAddr,
    _server: AbortOnDropHandle<()>,
    files: TempDir,
}

impl Fixture {
    /// A server that agrees to TLS on every connection and ends it. The driver reads the files
    /// before it starts the handshake.
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .assured("loopback has a free port");
        let address = listener
            .local_addr()
            .assured("the listener is bound to its port");
        let server = spawn(async move {
            loop {
                consume_budget().await;
                let (mut client, _) = listener
                    .accept()
                    .await
                    .assured("the fixture's listener keeps accepting");
                let mut request = [0_u8; 8];
                client
                    .read_exact(&mut request)
                    .await
                    .assured("the driver asks for TLS before anything else");
                client
                    .write_all(b"S")
                    .await
                    .assured("the driver waits for the answer");
            }
        });
        let files = tempfile::tempdir().assured("a temporary directory can be created");
        for named in NAMED {
            fs::write(files.path().join(named.key), named.usable)
                .assured("the usable fixture is writable");
        }
        Self {
            address,
            _server: AbortOnDropHandle::new(server),
            files,
        }
    }

    /// The path of `named` among the usable files.
    fn usable(&self, named: NamedFile) -> PathBuf {
        self.files.path().join(named.key)
    }

    /// The path of a file beside the usable ones that holds `content`.
    fn beside(&self, content: &str) -> PathBuf {
        let file = self.files.path().join("beside.pem");
        fs::write(&file, content).assured("the fixture is writable");
        file
    }

    /// The address of the server with the options `more`.
    fn address(&self, more: &str) -> ClientConfigEntry {
        let address = self.address;
        entry(
            "addr",
            &format!("postgres://nervix:fixture-secret@{address}/nervix?sslmode=verify-full{more}"),
        )
    }

    /// The entries of a client whose files are the usable ones, except that `named` is `file`.
    fn client_with(&self, named: NamedFile, file: &Path) -> Vec<ClientConfigEntry> {
        let mut client = vec![self.address("")];
        for usable in NAMED {
            let path = if usable.key == named.key {
                file.to_path_buf()
            } else {
                self.usable(usable)
            };
            client.push(entry(usable.key, text(&path)));
        }
        client
    }
}

fn entry(key: &str, value: &str) -> ClientConfigEntry {
    ClientConfigEntry {
        key: key.to_string(),
        value: value.to_string(),
    }
}

fn text(path: &Path) -> &str {
    path.to_str().assured("a temporary path is UTF-8")
}

fn bounds() -> ClientPoolBounds {
    ClientPoolBounds::new(0, NonZeroU32::MIN).assured("one connection fits an empty minimum")
}

/// Why no pool opens for a client with the entries `client` on a node whose executor is
/// `executor`.
async fn open_failure(
    client: &[ClientConfigEntry],
    executor: &Executor,
) -> Report<EmitterOpenError> {
    let host = PooledClientHost::new(None, executor.clone(), OutwardTlsPolicy::default());
    let opened = timeout(
        CHECK_BOUND,
        <PostgresPool as PooledClient>::open(client, bounds(), &host),
    )
    .await
    .assured("a refused pool gives its connection up within the check bound");
    match opened {
        Ok(_) => panic!("the driver refuses the client's TLS files"),
        Err(failure) => failure,
    }
}

/// The options the driver connects with for a client with the entries `client`.
fn driver_options(client: &[ClientConfigEntry]) -> PgConnectOptions {
    let reader = ClientConfigReader::for_connector::<PostgresDeclarations>(client);
    let address = reader
        .optional(&postgres_decl::ADDR)
        .assured("every client of these checks has an address");
    match connect_options(address, reader) {
        Ok(options) => options.driver,
        Err(refusal) => panic!("the driver takes the client's options: {refusal:#}"),
    }
}

#[nervix_primitives::test]
async fn a_damaged_tls_file_is_named_with_its_damage_and_never_shown() {
    let executor = Executor::default();
    let fixture = Fixture::start().await;
    for damaged in DamagedKeyFile::ALL {
        let file = fixture.beside(&damaged.content());
        for named in NAMED {
            let refused = format!("{} '{}' {}", named.label, file.display(), damaged.damage());
            let named_by_entry = fixture.client_with(named, &file);
            let failure = open_failure(&named_by_entry, &executor).await;
            damaged.assert_withheld_by(&failure);
            assert_eq!(
                format!("{failure:#}"),
                format!("failed to initialize POSTGRES emitter: {refused}")
            );
        }
    }
}

/// An address can name the files itself, and then the driver reads those.
#[nervix_primitives::test]
async fn a_damaged_tls_file_of_an_address_is_named_with_its_damage_and_never_shown() {
    let executor = Executor::default();
    let fixture = Fixture::start().await;
    for damaged in DamagedKeyFile::ALL {
        let file = fixture.beside(&damaged.content());
        for named in NAMED {
            let mut options = String::new();
            for usable in NAMED {
                let path = if usable.key == named.key {
                    file.clone()
                } else {
                    fixture.usable(usable)
                };
                options.push_str(&format!("&{}={}", usable.option, path.display()));
            }
            let failure = open_failure(&[fixture.address(&options)], &executor).await;
            damaged.assert_withheld_by(&failure);
            assert_eq!(
                format!("{failure:#}"),
                format!(
                    "failed to initialize POSTGRES emitter: {} '{}' {}",
                    named.label,
                    file.display(),
                    damaged.damage()
                )
            );
        }
    }
}

/// Why an open pool, whose driver connects with `driver`, has no connection to give.
async fn checkout_failure_with(
    driver: PgConnectOptions,
    executor: &Executor,
) -> Report<EmitterWriteError> {
    let policy = PostgresPoolPolicy::read(
        ClientConfigReader::for_connector::<PostgresDeclarations>(&[]),
    )
    .assured("the client leaves every pool key at its default");
    let pool = PostgresPool {
        tls_files: PostgresTlsFiles::new(&driver, executor.clone()),
        connections: policy.pool_options(bounds()).connect_lazy_with(driver),
        places: ClientPlaces::new(bounds().maximum()),
        checkout: policy.checkout,
        statement: None,
    };
    let checkout = timeout(CHECK_BOUND, pool.connection())
        .await
        .assured("a refused checkout ends within the check bound");
    match checkout {
        Ok(_) => panic!("the driver refuses the client's private key"),
        Err(failure) => failure,
    }
}

/// The driver reads the files again for every connection, so a file that is damaged under an open
/// pool fails the next checkout.
#[nervix_primitives::test]
async fn a_checkout_names_a_damaged_tls_file_and_never_shows_it() {
    let executor = Executor::default();
    let fixture = Fixture::start().await;
    for damaged in DamagedKeyFile::ALL {
        let file = fixture.beside(&damaged.content());
        let driver = driver_options(&fixture.client_with(PRIVATE_KEY, &file));
        let failure = checkout_failure_with(driver, &executor).await;
        damaged.assert_withheld_by(&failure);
        assert!(matches!(
            failure.current_context(),
            EmitterWriteError::NotInitialized { .. }
        ));
        let shown = format!("{failure:#}");
        let refused = format!("TLS private key '{}' {}", file.display(), damaged.damage());
        assert!(shown.ends_with(&refused), "{shown} does not say {refused}");
    }
}

/// The node's environment can give the driver the text of a private key in the place of a file. The
/// node has no file to name then, and shows a damaged text as little as a damaged file.
#[nervix_primitives::test]
async fn a_damaged_private_key_given_as_text_is_never_shown() {
    let executor = Executor::default();
    let fixture = Fixture::start().await;
    for damaged in DamagedKeyFile::ALL {
        let client = fixture.client_with(PRIVATE_KEY, &fixture.usable(PRIVATE_KEY));
        let driver = driver_options(&client).ssl_client_key_from_pem(damaged.content());
        let failure = checkout_failure_with(driver, &executor).await;
        damaged.assert_withheld_by(&failure);
        assert!(matches!(
            failure.downcast_ref::<ClientConfigError>(),
            Some(ClientConfigError::RefusedTlsFiles)
        ));
    }
}

/// Hands every line a subscriber writes to the check that waits for one of them.
struct LoggedLines(mpsc::Sender<String>);

impl io::Write for LoggedLines {
    fn write(&mut self, line: &[u8]) -> io::Result<usize> {
        self.0
            .try_send(String::from_utf8_lossy(line).into_owned())
            .map_err(io::Error::other)?;
        Ok(line.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// What the driver logs once it could not open the one connection it keeps open with `driver`.
async fn logged_upkeep_failure(driver: PgConnectOptions) -> String {
    let (lines, mut logged) = mpsc::channel(64);
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || LoggedLines(lines.clone()))
        .with_max_level(tracing::Level::DEBUG)
        .with_ansi(false)
        .without_time()
        .finish();
    let _recording = tracing::subscriber::set_default(subscriber);
    // Without a lifetime the driver fills the pool as it creates it. With one, as every pool of a
    // node has, it does the same whenever it retires a connection.
    let _pool = PgPoolOptions::new()
        .min_connections(1)
        .idle_timeout(None)
        .max_lifetime(None)
        .connect_lazy_with(driver);
    let upkeep = async {
        loop {
            consume_budget().await;
            let line = logged
                .recv()
                .await
                .assured("the subscriber keeps the sender of its lines");
            if line.contains("min_connections") {
                return line;
            }
        }
    };
    timeout(CHECK_BOUND, upkeep)
        .await
        .assured("the driver gives the connection up within the check bound")
}

/// The driver logs a connection it could not open for its pool's minimum by itself, with the PEM
/// parser's error. The node's log withholds that line by the module that logs it and by how its
/// `error` starts (`WithheldText::POSTGRES_TLS_FILES` of the server's tracing setup), so a driver
/// that words either of them differently needs that rule changed with it.
#[nervix_primitives::test]
async fn the_driver_logs_a_damaged_tls_file_in_the_words_the_nodes_log_withholds() {
    let fixture = Fixture::start().await;
    let invalid_base64 = "-----BEGIN PRIVATE KEY-----\nMade!Up!Key!\n-----END PRIVATE KEY-----\n";
    for (content, damage) in [
        (
            DamagedKeyFile::OneLine.content(),
            "missing section end marker: ",
        ),
        (
            DamagedKeyFile::OneLineWithoutLastDash.content(),
            "illegal section start: ",
        ),
        (invalid_base64.to_string(), "base64 decode error: "),
    ] {
        let file = fixture.beside(&content);
        let tls = "error occurred while attempting to establish a TLS connection: ";
        for (named, error) in [
            (PRIVATE_KEY, format!("error with configuration: {damage}")),
            (CERTIFICATE, format!("{tls}{damage}")),
            (AUTHORITY, format!("{tls}Invalid certificate ")),
        ] {
            let driver = driver_options(&fixture.client_with(named, &file));
            let line = logged_upkeep_failure(driver).await;
            let withheld = format!(
                "DEBUG sqlx_core::pool::inner: error while maintaining min_connections \
                 error={error}"
            );
            assert!(
                line.starts_with(&withheld),
                "the driver logs {line} and not {withheld}"
            );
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
    let failure = open_failure(&client, &executor).await;
    assert!(matches!(
        failure.downcast_ref::<sqlx::Error>(),
        Some(sqlx::Error::Tls(_))
    ));
    assert_eq!(executor.ordinary_blocking().submitted, 0);
}

#[test]
fn failures_that_repeat_no_file_are_none_of_the_files() {
    for repeats_no_file in [
        sqlx::Error::Configuration("user auth key and certs must be given together".into()),
        sqlx::Error::Configuration("Failed to saslprep username: ProhibitedCharacter".into()),
        sqlx::Error::Configuration("Failed to saslprep password: ProhibitedCharacter".into()),
        sqlx::Error::Tls("server does not support TLS".into()),
        sqlx::Error::PoolTimedOut,
        sqlx::Error::PoolClosed,
    ] {
        assert!(
            !PostgresTlsFiles::refused_by(&repeats_no_file),
            "{repeats_no_file}"
        );
    }
    for may_repeat_one in [
        sqlx::Error::Configuration("no keys found pem file".into()),
        sqlx::Error::Configuration("anything the driver may add".into()),
        sqlx::Error::Tls(pem::Error::NoItemsFound.into()),
        sqlx::Error::Tls("Invalid certificate file: /etc/nervix/ca.pem".into()),
    ] {
        assert!(
            PostgresTlsFiles::refused_by(&may_repeat_one),
            "{may_repeat_one}"
        );
    }
}

/// The paths come back from the driver's options exactly as they were given, whatever they and the
/// rest of the address hold.
#[test]
fn the_drivers_options_name_the_files_it_reads() {
    let odd = "/etc/nervix keys/50%25&key=#1+ключ.pem";
    let named = PostgresTlsFiles::named_by(&driver_options(&[
        entry(
            "addr",
            // None of these parts makes a URL when the driver writes them into one.
            "postgres://localhost/events?sslmode=verify-full&host=no%20host&user=%5Bno%2Fuser&\
             sslrootcert=/address/ca.pem",
        ),
        entry("tls_cert_file", "certificates/client.pem"),
        entry("tls_key_file", odd),
    ]));
    assert_eq!(named.ca_file.as_deref(), Some(Path::new("/address/ca.pem")));
    assert_eq!(
        named.cert_file.as_deref(),
        Some(Path::new("certificates/client.pem"))
    );
    assert_eq!(named.key_file.as_deref(), Some(Path::new(odd)));
}

/// The driver takes everything an address gives for the path of a file, PEM text included. The node
/// names no such file, because it would show the text.
#[test]
fn pem_text_inside_an_address_names_no_file() {
    for damaged in DamagedKeyFile::ALL {
        let private_key = damaged.content();
        for given in [private_key.trim_end(), &format!("\n {private_key}")] {
            let options = PgConnectOptions::from_url(
                &Url::parse_with_params(
                    "postgres://localhost/events",
                    [("sslcert", given), ("sslkey", given)],
                )
                .assured("the address is a URL"),
            )
            .assured("the driver takes any text for a path");
            let named = PostgresTlsFiles::named_by(&options);
            assert_eq!(named.cert_file, None);
            assert_eq!(named.key_file, None);
        }
    }
}
