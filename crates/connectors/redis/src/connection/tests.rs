//! Checks of how the connections of one Redis client reach its server.
//!
//! Outside the layer order: a test harness.
//!
//! - **Owns.** Loopback servers, plain, secure and silent, the authority and certificate a secure
//!   one presents, and the algorithms it offers.
//! - **Depends on.** The connector's DNS fixture, the outward policy's algorithm names, rcgen,
//!   rustls's server side, and the primitives boundary's sockets and tasks.
//! - **Must not know.** Subscriptions, the command pool, or a real Redis server.

use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
    time::Duration,
};

use meticulous::ResultExt as _;
use nervix_connector::{DeadlineElapsed, TlsClientConfigError};
use nervix_crypto_policy::{TlsCipherSuites, TlsKeyExchangeGroups};
use nervix_dns::DnsLookupError;
use nervix_models::DeadlineKey;
use nervix_primitives::{
    net::TcpListener,
    sync::StdArc,
    task::{AbortOnDropHandle, spawn},
    time::Instant,
};
use nervix_test_environment::dns_authority::DnsAnswer;
use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair};
use rustls::{CertificateError, ServerConfig};
use rustls_pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use tempfile::TempDir;
use tokio_rustls::TlsAcceptor;

use super::*;
use crate::pubsub::test_fixture::Fixture;

/// The host a secure fixture server's certificate names.
const SECURE_HOST: &str = "redis.nervix.test";

/// How long a check waits for something that must happen. Generous, because the wait ends as soon
/// as it does.
const WITHIN: Duration = Duration::from_secs(10);

const BOTH_DIALLINGS: [Dialling; 2] = [Dialling::InTurn, Dialling::AtOnce];

pub(crate) fn entry(key: &str, value: &str) -> ClientConfigEntry {
    ClientConfigEntry {
        key: key.to_string(),
        value: value.to_string(),
    }
}

/// The server `entries` name, for a client under `policy` whose connections wait for no file.
async fn opened(
    entries: &[ClientConfigEntry],
    policy: &OutwardTlsPolicy,
) -> Result<RedisServer, Report<RedisClientError>> {
    let trust = HostTrustReading::AtOpen;
    RedisServer::open(entries, trust, policy, &Executor::default()).await
}

/// The server at `addr`, for a client that declares nothing else.
async fn server(addr: &str) -> RedisServer {
    opened(&[entry("addr", addr)], &OutwardTlsPolicy::default())
        .await
        .assured("the fixture's address needs no TLS files")
}

/// One connection of `server`, whose lookup may take all of its deadline.
async fn connect(
    server: &RedisServer,
    dns: &DnsResolver,
    dialling: Dialling,
) -> Result<RedisStream, Report<RedisClientError>> {
    let budget = server.budget(LookupShare::Whole);
    server.connect(dns, dialling, &budget).await
}

/// Why one connection of `server` could not be opened.
async fn refusal(
    server: &RedisServer,
    dns: &DnsResolver,
    dialling: Dialling,
) -> Report<RedisClientError> {
    match connect(server, dns, dialling).await {
        Ok(_) => panic!("{dialling:?}: the fixture server accepts no connection"),
        Err(error) => error,
    }
}

/// A listener that accepts connections and never sends anything on them.
struct SilentServer {
    port: u16,
    _accepting: AbortOnDropHandle<()>,
}

impl SilentServer {
    async fn start(address: SocketAddr) -> Self {
        let listener = TcpListener::bind(address)
            .await
            .assured("a loopback address is available to tests");
        let port = listener
            .local_addr()
            .assured("a bound listener has an address")
            .port();
        let accepting = spawn(async move {
            let mut held = Vec::new();
            loop {
                consume_budget().await;
                let Ok((connection, _)) = listener.accept().await else {
                    return;
                };
                held.push(connection);
            }
        });
        Self {
            port,
            _accepting: AbortOnDropHandle::new(accepting),
        }
    }
}

/// A loopback TLS listener whose certificate names [`SECURE_HOST`], and the authority that signed
/// it.
struct SecureServer {
    port: u16,
    files: TempDir,
    _accepting: AbortOnDropHandle<()>,
}

impl SecureServer {
    /// A server that offers the algorithms of `offer`.
    async fn start(offer: &OutwardTlsPolicy) -> Self {
        let files = tempfile::tempdir().assured("temporary TLS files can be created");
        let authority_key = KeyPair::generate().assured("the fixture generates a key");
        let mut authority =
            CertificateParams::new(Vec::new()).assured("the authority names no host");
        authority.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let authority = authority
            .self_signed(&authority_key)
            .assured("the fixture's authority signs itself");
        std::fs::write(files.path().join("ca.pem"), authority.pem())
            .assured("the authority's certificate can be written");
        let key = KeyPair::generate().assured("the fixture generates a key");
        let certificate = CertificateParams::new(vec![SECURE_HOST.to_string()])
            .assured("the fixture's host is a DNS name")
            .signed_by(&key, &authority, &authority_key)
            .assured("the fixture's authority signs the server's certificate");
        let config = ServerConfig::builder_with_provider(offer.provider())
            .with_safe_default_protocol_versions()
            .assured("the offered algorithms support TLS")
            .with_no_client_auth()
            .with_single_cert(
                vec![certificate.der().clone()],
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der())),
            )
            .assured("the fixture's key matches its certificate");
        let acceptor = TlsAcceptor::from(StdArc::new(config));
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .assured("a loopback port is available to tests");
        let port = listener
            .local_addr()
            .assured("a bound listener has an address")
            .port();
        let accepting = spawn(async move {
            let mut held = Vec::new();
            loop {
                consume_budget().await;
                let Ok((connection, _)) = listener.accept().await else {
                    return;
                };
                if let Ok(secured) = acceptor.accept(connection).await {
                    held.push(secured);
                }
            }
        });
        Self {
            port,
            files,
            _accepting: AbortOnDropHandle::new(accepting),
        }
    }

    /// The entries of a client that reaches this server as `host` under `scheme` and trusts only
    /// its authority.
    fn client(&self, scheme: &str, host: &str) -> Vec<ClientConfigEntry> {
        let authority = self.files.path().join("ca.pem");
        vec![
            entry("addr", &format!("{scheme}://{host}:{}", self.port)),
            entry("tls_ca_file", &authority.to_string_lossy()),
        ]
    }
}

/// The policy of a peer that offers only ChaCha20-Poly1305 and X25519, which the default policy
/// excludes.
fn restricted() -> OutwardTlsPolicy {
    OutwardTlsPolicy::new(restricted_suites(), restricted_groups())
}

fn restricted_suites() -> TlsCipherSuites {
    TlsCipherSuites::resolve(["TLS13_CHACHA20_POLY1305_SHA256"])
        .assured("the catalog names the cipher suite")
}

fn restricted_groups() -> TlsKeyExchangeGroups {
    TlsKeyExchangeGroups::resolve(["X25519"]).assured("the catalog names the group")
}

/// The rustls failure the last address attempt of `error` ended with.
fn handshake_failure(error: &Report<RedisClientError>) -> &rustls::Error {
    let Some(RedisAttemptError::Address { failure, .. }) = error.downcast_ref() else {
        panic!("a failed handshake names the address it failed on: {error:?}");
    };
    let cause = failure.get_ref();
    let handshake = cause.and_then(|cause| cause.downcast_ref::<rustls::Error>());
    let Some(handshake) = handshake else {
        panic!("the attempt keeps the handshake's typed failure: {failure:?}");
    };
    handshake
}

#[nervix_primitives::test]
async fn the_next_answer_is_dialled_when_the_first_refuses() {
    let fixture = Fixture::start().await;
    for dialling in BOTH_DIALLINGS {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .assured("a loopback listener can bind");
        let port = listener
            .local_addr()
            .assured("a bound listener has an address")
            .port();
        let name = "redis.nervix.test";
        fixture.answer(
            name,
            vec![
                IpAddr::V4(Ipv4Addr::new(127, 0, 7, 1)),
                IpAddr::V4(Ipv4Addr::LOCALHOST),
            ],
        );
        let server = server(&format!("redis://{name}:{port}")).await;
        let stream = connect(&server, &fixture.dns, dialling)
            .await
            .assured("the second address accepts the connection");
        timeout(WITHIN, listener.accept())
            .await
            .assured("the accepted connection arrives")
            .assured("the listener accepts it");
        drop(stream);
        assert!(fixture.authority.questions_for(name) > 0);
    }
}

#[nervix_primitives::test]
async fn a_command_connection_dials_every_answer_at_once_with_its_handshake() {
    let fixture = Fixture::start().await;
    let secure = SecureServer::start(&OutwardTlsPolicy::default()).await;
    // Another address of the same name, whose listener accepts and never answers a handshake.
    let silent = IpAddr::V4(Ipv4Addr::new(127, 0, 7, 2));
    let silent_server = SilentServer::start(SocketAddr::new(silent, secure.port)).await;
    assert_eq!(silent_server.port, secure.port);
    fixture.answer(SECURE_HOST, vec![silent, IpAddr::V4(Ipv4Addr::LOCALHOST)]);
    let server = opened(
        &secure.client("rediss", SECURE_HOST),
        &OutwardTlsPolicy::default(),
    )
    .await
    .assured("the fixture's authority file is readable");
    let started = Instant::now();
    let connected = connect(&server, &fixture.dns, Dialling::AtOnce).await;
    let elapsed = started.elapsed();
    assert!(connected.is_ok(), "{:?}", connected.err());
    // Dialled in turn, the silent address would take its whole share first: half of the deadline.
    let share = server.connect_timeout().bound() / 2;
    assert!(
        elapsed < share,
        "the answering address waited {elapsed:?} for the silent one's share of {share:?}"
    );
}

#[nervix_primitives::test]
async fn a_refused_connection_names_its_address_and_the_refusal() {
    let fixture = Fixture::start().await;
    let server = server("redis://127.0.0.1:1").await;
    for dialling in BOTH_DIALLINGS {
        let error = refusal(&server, &fixture.dns, dialling).await;
        assert!(matches!(error.current_context(), RedisClientError::Connect));
        let Some(RedisAttemptError::Address { address, failure }) = error.downcast_ref() else {
            panic!("{dialling:?}: {error:?}");
        };
        assert_eq!(*address, SocketAddr::from(([127, 0, 0, 1], 1)));
        assert_eq!(failure.kind(), io::ErrorKind::ConnectionRefused);
        assert!(
            error.downcast_ref::<DeadlineElapsed>().is_none(),
            "a refused connection did not run out of its deadline: {error:?}"
        );
    }
}

#[nervix_primitives::test]
async fn a_lookup_that_fails_keeps_its_typed_cause() {
    let fixture = Fixture::start().await;
    for (name, answer, expected) in [
        (
            "missing.nervix.test",
            DnsAnswer::NameNotFound {
                negative_ttl: Duration::from_secs(1),
            },
            DnsLookupFailure::NameNotFound,
        ),
        (
            "empty.nervix.test",
            DnsAnswer::NoAddresses {
                negative_ttl: Duration::from_secs(1),
            },
            DnsLookupFailure::NoAddresses,
        ),
        (
            "silent.nervix.test",
            DnsAnswer::Silent,
            DnsLookupFailure::Timeout,
        ),
    ] {
        fixture.authority.set(name, answer);
        let server = server(&format!("redis://{name}:6379")).await;
        for dialling in BOTH_DIALLINGS {
            let refused = timeout(WITHIN, refusal(&server, &fixture.dns, dialling))
                .await
                .assured("the resolver bounds a lookup no name server answers");
            let RedisClientError::Resolve { host, failure } = refused.current_context() else {
                panic!("{name} {dialling:?}: {refused:?}");
            };
            assert_eq!((host.as_str(), *failure), (name, expected));
            let lookup = refused.downcast_ref::<DnsLookupError>();
            assert!(
                matches!(lookup, Some(lookup) if lookup.name() == name && lookup.failure() == expected),
                "{name} {dialling:?}: {refused:?}"
            );
        }
    }
}

#[nervix_primitives::test]
async fn cancelling_a_lookup_leaves_the_next_connection_a_new_answer() {
    let fixture = Fixture::start().await;
    for dialling in BOTH_DIALLINGS {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .assured("a loopback listener can bind");
        let port = listener
            .local_addr()
            .assured("a bound listener has an address")
            .port();
        let name = format!("changing-{dialling:?}.nervix.test").to_lowercase();
        fixture.authority.set(&name, DnsAnswer::Silent);
        let server = server(&format!("redis://{name}:{port}")).await;
        let attempting = spawn({
            let server = server.clone();
            let dns = fixture.dns.clone();
            async move { connect(&server, &dns, dialling).await.is_ok() }
        });
        timeout(WITHIN, async {
            while fixture.authority.questions_for(&name) == 0 {
                consume_budget().await;
                nervix_primitives::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .assured("the first lookup asks the authority");
        attempting.abort();
        assert_eq!(
            attempting.await.err(),
            Some(nervix_primitives::task::Cancelled),
            "the cancelled lookup stops"
        );
        fixture.answer(&name, vec![IpAddr::V4(Ipv4Addr::LOCALHOST)]);
        let stream = timeout(WITHIN, connect(&server, &fixture.dns, dialling))
            .await
            .assured("the cancelled lookup does not hold the next connection")
            .assured("the new answer accepts a connection");
        listener
            .accept()
            .await
            .assured("the listener accepts the connection");
        drop(stream);
    }
}

#[nervix_primitives::test]
async fn a_literal_ipv6_address_skips_dns() {
    let fixture = Fixture::start().await;
    let listener = TcpListener::bind((Ipv6Addr::LOCALHOST, 0))
        .await
        .assured("the IPv6 loopback listener can bind");
    let port = listener
        .local_addr()
        .assured("a bound listener has an address")
        .port();
    let server = server(&format!("redis://[::1]:{port}")).await;
    for dialling in BOTH_DIALLINGS {
        let stream = connect(&server, &fixture.dns, dialling)
            .await
            .assured("the literal IPv6 address connects");
        listener
            .accept()
            .await
            .assured("the IPv6 listener accepts the connection");
        drop(stream);
    }
    assert_eq!(fixture.authority.total_questions(), 0);
}

#[cfg(unix)]
#[nervix_primitives::test]
async fn a_unix_socket_skips_dns_and_names_itself_when_it_refuses() {
    let fixture = Fixture::start().await;
    let directory = tempfile::tempdir().assured("a temporary socket directory can be created");
    let path = directory.path().join("redis.sock");
    let listener =
        nervix_primitives::net::UnixListener::bind(&path).assured("the Unix listener can bind");
    let present = server(&format!("redis+unix://{}", path.display())).await;
    let absent_path = directory.path().join("absent.sock");
    let absent = server(&format!("redis+unix://{}", absent_path.display())).await;
    for dialling in BOTH_DIALLINGS {
        let stream = connect(&present, &fixture.dns, dialling)
            .await
            .assured("the Unix socket connects");
        listener
            .accept()
            .await
            .assured("the Unix listener accepts the connection");
        drop(stream);
        let error = refusal(&absent, &fixture.dns, dialling).await;
        assert!(matches!(error.current_context(), RedisClientError::Connect));
        assert!(
            matches!(
                error.downcast_ref(),
                Some(RedisAttemptError::Socket { path, failure })
                    if *path == absent_path && failure.kind() == io::ErrorKind::NotFound
            ),
            "{error:?}"
        );
    }
    assert_eq!(fixture.authority.total_questions(), 0);
}

#[nervix_primitives::test]
async fn a_server_keeps_its_clients_auth_database_and_protocol_settings() {
    let server = server("redis://alice:secret@redis.nervix.test:6379/4?protocol=3").await;
    let settings = server.settings();
    assert_eq!(settings.username(), Some("alice"));
    assert_eq!(settings.password(), Some("secret"));
    assert_eq!(settings.db(), 4);
    assert_eq!(settings.protocol(), redis::ProtocolVersion::RESP3);
}

#[nervix_primitives::test]
async fn an_address_or_deadline_the_client_cannot_use_refuses_it() {
    let policy = OutwardTlsPolicy::default();
    let missing = opened(&[], &policy)
        .await
        .expect_err("a client names its server");
    assert!(matches!(
        missing.current_context(),
        RedisClientError::MissingConfig { key: "addr" }
    ));
    let unread = opened(&[entry("addr", "http://127.0.0.1:6379")], &policy)
        .await
        .expect_err("the driver reads no HTTP address");
    assert!(matches!(
        unread.current_context(),
        RedisClientError::InvalidAddress
    ));
    assert!(unread.downcast_ref::<redis::RedisError>().is_some());
    for value in ["0", "1.5", "soon", "-5"] {
        let entries = [
            entry("addr", "redis://127.0.0.1:6379"),
            entry("connect_timeout_ms", value),
        ];
        let invalid = opened(&entries, &policy)
            .await
            .expect_err("the deadline breaks its rule");
        assert!(
            matches!(
                invalid.current_context(),
                RedisClientError::InvalidConnectTimeout
            ),
            "{value}: {invalid:?}"
        );
    }
}

#[nervix_primitives::test]
async fn a_tls_file_that_cannot_be_read_refuses_a_secure_client_and_no_other() {
    let policy = OutwardTlsPolicy::default();
    let directory = tempfile::tempdir().assured("a temporary directory can be created");
    let missing = directory.path().join("missing.pem");
    for scheme in ["rediss", "valkeys"] {
        let entries = [
            entry("addr", &format!("{scheme}://redis.nervix.test:6380")),
            entry("tls_ca_file", &missing.to_string_lossy()),
        ];
        let error = opened(&entries, &policy)
            .await
            .expect_err("the client's authority file is missing");
        assert!(matches!(error.current_context(), RedisClientError::Tls));
        assert!(
            matches!(
                error.downcast_ref::<TlsClientConfigError>(),
                Some(TlsClientConfigError::ReadCaCertificate { path }) if *path == missing
            ),
            "{scheme}: {error:?}"
        );
    }
    for scheme in ["redis", "valkey"] {
        let entries = [
            entry("addr", &format!("{scheme}://redis.nervix.test:6379")),
            entry("tls_ca_file", &missing.to_string_lossy()),
        ];
        opened(&entries, &policy)
            .await
            .assured("a plaintext address reads no TLS file");
    }
}

#[nervix_primitives::test]
async fn a_secure_connection_trusts_the_clients_authority_under_every_secure_scheme() {
    let fixture = Fixture::start().await;
    let secure = SecureServer::start(&OutwardTlsPolicy::default()).await;
    fixture.answer(SECURE_HOST, vec![IpAddr::V4(Ipv4Addr::LOCALHOST)]);
    for scheme in ["rediss", "valkeys"] {
        let server = opened(
            &secure.client(scheme, SECURE_HOST),
            &OutwardTlsPolicy::default(),
        )
        .await
        .assured("the fixture's authority file is readable");
        for dialling in BOTH_DIALLINGS {
            let connected = connect(&server, &fixture.dns, dialling).await;
            assert!(
                connected.is_ok(),
                "{scheme} {dialling:?}: {:?}",
                connected.err()
            );
        }
    }
}

#[nervix_primitives::test]
async fn a_certificate_for_another_host_is_refused_with_its_typed_cause() {
    let fixture = Fixture::start().await;
    let secure = SecureServer::start(&OutwardTlsPolicy::default()).await;
    let unlisted = "unlisted.nervix.test";
    fixture.answer(unlisted, vec![IpAddr::V4(Ipv4Addr::LOCALHOST)]);
    let server = opened(
        &secure.client("rediss", unlisted),
        &OutwardTlsPolicy::default(),
    )
    .await
    .assured("the fixture's authority file is readable");
    for dialling in BOTH_DIALLINGS {
        let error = refusal(&server, &fixture.dns, dialling).await;
        assert!(
            matches!(
                handshake_failure(&error),
                rustls::Error::InvalidCertificate(
                    CertificateError::NotValidForName
                        | CertificateError::NotValidForNameContext { .. }
                )
            ),
            "{dialling:?}: {error:?}"
        );
        assert!(
            format!("{error:#}").contains(&format!("127.0.0.1:{}", secure.port)),
            "{error:#}"
        );
    }
}

#[nervix_primitives::test]
async fn every_connection_negotiates_under_the_policy_as_it_is_when_it_opens() {
    let fixture = Fixture::start().await;
    let secure = SecureServer::start(&restricted()).await;
    fixture.answer(SECURE_HOST, vec![IpAddr::V4(Ipv4Addr::LOCALHOST)]);
    let policy = OutwardTlsPolicy::default();
    let server = opened(&secure.client("rediss", SECURE_HOST), &policy)
        .await
        .assured("the fixture's authority file is readable");
    for dialling in BOTH_DIALLINGS {
        let error = refusal(&server, &fixture.dns, dialling).await;
        assert!(
            matches!(
                handshake_failure(&error),
                rustls::Error::AlertReceived(_) | rustls::Error::PeerIncompatible(_)
            ),
            "{dialling:?}: {error:?}"
        );
    }
    policy.install(restricted_suites(), restricted_groups());
    for dialling in BOTH_DIALLINGS {
        let connected = connect(&server, &fixture.dns, dialling).await;
        assert!(connected.is_ok(), "{dialling:?}: {:?}", connected.err());
    }
}

#[nervix_primitives::test]
async fn an_address_that_asks_for_no_verification_is_refused_when_it_connects() {
    let fixture = Fixture::start().await;
    let server = server("rediss://127.0.0.1:1/#insecure").await;
    for dialling in BOTH_DIALLINGS {
        let error = refusal(&server, &fixture.dns, dialling).await;
        assert!(
            matches!(error.current_context(), RedisClientError::UnverifiedTls),
            "{dialling:?}: {error:?}"
        );
    }
}

#[nervix_primitives::test]
async fn a_handshake_no_server_answers_ends_at_connect_timeout() {
    let fixture = Fixture::start().await;
    let silent = SilentServer::start(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).await;
    let server = opened(
        &[
            entry("addr", &format!("rediss://127.0.0.1:{}", silent.port)),
            entry("connect_timeout_ms", "300"),
        ],
        &OutwardTlsPolicy::default(),
    )
    .await
    .assured("a client without an authority file trusts its host");
    for dialling in BOTH_DIALLINGS {
        let refused = timeout(WITHIN, refusal(&server, &fixture.dns, dialling))
            .await
            .assured("connect_timeout_ms bounds the connection");
        assert!(
            matches!(refused.current_context(), RedisClientError::NotEstablished),
            "{dialling:?}: {refused:?}"
        );
        let elapsed = refused
            .downcast_ref::<DeadlineElapsed>()
            .unwrap_or_else(|| panic!("the elapsed deadline is the cause: {refused:?}"));
        assert_eq!(elapsed.key, DeadlineKey::ConnectTimeout);
        assert_eq!(elapsed.bound, Duration::from_millis(300));
        assert_eq!(elapsed.operation, "connecting to the Redis server");
    }
}
