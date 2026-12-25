//! What a MySQL pool reports once its driver refused the TLS files it reads itself.
//!
//! Layer: test harness.
//! - **Owns.** The failed opening of a pool whose TLS file is damaged, and the failures that say
//!   nothing about a file.
//! - **Depends on.** The pool, a loopback server that greets its clients and goes no further,
//!   private key files a copy mistake damaged and the driver's errors.
//! - **Must not know.** How the driver or the connector contract reads a file.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "tests what a MySQL pool reports about its TLS files"
    )
)]

use std::{
    fs, io,
    net::SocketAddr,
    num::NonZeroU32,
    path::{Path, PathBuf},
    time::Duration,
};

use meticulous::{OptionExt as _, ResultExt as _};
use mysql_common::{
    constants::{CapabilityFlags, StatusFlags},
    packets::HandshakePacket,
    proto::MySerialize as _,
};
use nervix_connector::{EmitterOpenError, OutwardTlsPolicy, PooledClient, PooledClientHost};
use nervix_connector_fake::DamagedKeyFile;
use nervix_models::{ClientConfigEntry, ClientPoolBounds};
use nervix_primitives::{
    net::TcpListener,
    task::{AbortOnDropHandle, consume_budget, spawn},
    time::timeout,
};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

use super::{super::MySqlPool, *};

/// How long a check waits for a refused pool to give its connection up.
const CHECK_BOUND: Duration = Duration::from_secs(30);

/// A file a client names.
#[derive(Clone, Copy)]
struct NamedFile {
    key: &'static str,
    /// What a report calls the file.
    label: &'static str,
    /// A content the driver reads without a complaint: a CA file that is empty, and an identity it
    /// only uses once it read all of it.
    usable: &'static str,
}

const AUTHORITY: NamedFile = NamedFile {
    key: "tls_ca_file",
    label: "TLS CA certificate",
    usable: "",
};
const CERTIFICATE: NamedFile = NamedFile {
    key: "tls_cert_file",
    label: "TLS certificate",
    usable: "-----BEGIN CERTIFICATE-----\nAQ==\n-----END CERTIFICATE-----\n",
};
const PRIVATE_KEY: NamedFile = NamedFile {
    key: "tls_key_file",
    label: "TLS private key",
    usable: "-----BEGIN RSA PRIVATE KEY-----\nAw==\n-----END RSA PRIVATE KEY-----\n",
};
const NAMED: [NamedFile; 3] = [AUTHORITY, CERTIFICATE, PRIVATE_KEY];

/// The greeting of a server that offers TLS.
fn greeting() -> Vec<u8> {
    let capabilities = CapabilityFlags::CLIENT_PROTOCOL_41
        | CapabilityFlags::CLIENT_SSL
        | CapabilityFlags::CLIENT_SECURE_CONNECTION
        | CapabilityFlags::CLIENT_PLUGIN_AUTH;
    let utf8mb4_general_ci = 45;
    let mut greeting = Vec::new();
    HandshakePacket::new(
        10,
        &b"8.4.0"[..],
        1,
        [1; 8],
        Some(&[1_u8; 13][..]),
        capabilities,
        utf8mb4_general_ci,
        StatusFlags::empty(),
        Some(&b"caching_sha2_password"[..]),
    )
    .serialize(&mut greeting);
    greeting
}

/// A server that sends every client one greeting, and the files of the pools that connect to it.
struct Fixture {
    address: SocketAddr,
    _server: AbortOnDropHandle<()>,
    files: TempDir,
}

impl Fixture {
    /// A server that sends `greeting`, reads what the client answers and ends the connection. The
    /// driver reads the files between its answer and the handshake.
    async fn greeting_with(greeting: Vec<u8>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .assured("loopback has a free port");
        let address = listener
            .local_addr()
            .assured("the listener is bound to its port");
        let length = u8::try_from(greeting.len()).assured("the greeting is short");
        // The packet's length in three bytes, and its place in the conversation.
        let mut packet = vec![length, 0, 0, 0];
        packet.extend_from_slice(&greeting);
        let server = spawn(async move {
            loop {
                consume_budget().await;
                let (mut client, _) = listener
                    .accept()
                    .await
                    .assured("the fixture's listener keeps accepting");
                client
                    .write_all(&packet)
                    .await
                    .assured("the driver waits for the greeting");
                let mut answer = [0_u8; 4];
                match client.read(&mut answer).await {
                    // The driver asked for TLS, or it gave the greeting up.
                    Ok(_) | Err(_) => {}
                }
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

    /// The path of a file beside the usable ones that holds `content`.
    fn beside(&self, content: &str) -> PathBuf {
        let file = self.files.path().join("beside.pem");
        fs::write(&file, content).assured("the fixture is writable");
        file
    }

    /// Why no pool opens, on a node whose executor is `executor`, for a client whose files are the
    /// usable ones, except that `named` is the one at `file`.
    async fn open_failure(
        &self,
        named: NamedFile,
        file: &Path,
        executor: &Executor,
    ) -> Report<EmitterOpenError> {
        let address = self.address;
        let mut client = vec![ClientConfigEntry {
            key: "addr".to_string(),
            value: format!("mysql://{address}/nervix?require_ssl=true"),
        }];
        for usable in NAMED {
            let path = if usable.key == named.key {
                file.to_path_buf()
            } else {
                self.files.path().join(usable.key)
            };
            let path = path.to_str().assured("a temporary path is UTF-8");
            client.push(ClientConfigEntry {
                key: usable.key.to_string(),
                value: path.to_string(),
            });
        }
        let bounds = ClientPoolBounds::new(0, NonZeroU32::MIN)
            .assured("one connection fits an empty minimum");
        let host = PooledClientHost::new(None, executor.clone(), OutwardTlsPolicy::default());
        let opened = timeout(
            CHECK_BOUND,
            <MySqlPool as PooledClient>::open(&client, bounds, &host),
        )
        .await
        .assured("a refused pool gives its connection up within the check bound");
        match opened {
            Ok(_) => panic!("the driver cannot connect"),
            Err(failure) => failure,
        }
    }
}

#[nervix_primitives::test]
async fn a_damaged_tls_file_is_named_with_its_damage_and_never_shown() {
    let executor = Executor::default();
    let fixture = Fixture::greeting_with(greeting()).await;
    for damaged in DamagedKeyFile::ALL {
        let file = fixture.beside(&damaged.content());
        for named in NAMED {
            let failure = fixture.open_failure(named, &file, &executor).await;
            damaged.assert_withheld_by(&failure);
            let shown = format!("{failure:#}");
            let refused = format!("{} '{}' {}", named.label, file.display(), damaged.damage());
            assert!(shown.ends_with(&refused), "{shown} does not say {refused}");
            assert!(matches!(
                failure.current_context(),
                EmitterOpenError::Initialize { .. }
            ));
        }
    }
}

/// The reader names the character it could not decode, which is a part of the file as well.
#[nervix_primitives::test]
async fn invalid_base64_is_named_without_the_character_that_stands_there() {
    let executor = Executor::default();
    let fixture = Fixture::greeting_with(greeting()).await;
    for encoded in ["A%==", "A===", "AQ==AQ=="] {
        let content = PRIVATE_KEY.usable.replace("Aw==", encoded);
        let file = fixture.beside(&content);
        let failure = fixture.open_failure(PRIVATE_KEY, &file, &executor).await;
        assert!(!failure.contains::<mysql_async::Error>(), "{failure:#}");
        let shown = format!("{failure:#}");
        let refused = format!(
            "TLS private key '{}' has a PEM section with invalid base64",
            file.display()
        );
        assert!(shown.ends_with(&refused), "{shown} does not say {refused}");
    }
}

/// A certificate that is no trust anchor, a file that is not there and an answer the driver cannot
/// read repeat no file, so the driver's own error stays, and the node looks at no file.
#[nervix_primitives::test]
async fn a_failure_that_repeats_no_file_keeps_the_drivers_error() {
    let executor = Executor::default();
    let offers_tls = Fixture::greeting_with(greeting()).await;
    let no_trust_anchor = offers_tls.beside(CERTIFICATE.usable);
    let missing = offers_tls.files.path().join("missing.pem");
    // A protocol version, and a server version that never ends.
    let broken = Fixture::greeting_with(vec![10, b'8']).await;
    let usable = broken.beside(AUTHORITY.usable);
    let failures = [
        offers_tls
            .open_failure(AUTHORITY, &no_trust_anchor, &executor)
            .await,
        offers_tls
            .open_failure(PRIVATE_KEY, &missing, &executor)
            .await,
        broken.open_failure(AUTHORITY, &usable, &executor).await,
    ];
    let [no_trust_anchor, missing, broken] = &failures;
    assert!(matches!(
        no_trust_anchor.downcast_ref::<mysql_async::Error>(),
        Some(mysql_async::Error::Io(IoError::Tls(_)))
    ));
    for (failure, kind) in [
        (missing, io::ErrorKind::NotFound),
        (broken, io::ErrorKind::InvalidData),
    ] {
        assert!(
            matches!(
                failure.downcast_ref::<mysql_async::Error>(),
                Some(mysql_async::Error::Io(IoError::Io(cause))) if cause.kind() == kind
            ),
            "{failure:#}"
        );
    }
    assert_eq!(executor.ordinary_blocking().submitted, 0);
}
